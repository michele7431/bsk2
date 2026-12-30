import WordsNinja from "wordsninja";
const displayNameSplitter = new WordsNinja();
const CORS={"Access-Control-Allow-Origin":"*","Access-Control-Allow-Methods":"GET,POST,PUT,DELETE,OPTIONS","Access-Control-Allow-Headers":"Content-Type,Authorization,X-API-Key"};
const PREFIX="db:v1:table:";
const META_KEY="db:v1:meta";
const DIRTY_PREFIX="db:v1:dirty:";
const FALLBACK_PREFIX="db:v1:fallback:";
const dirtyKeyFor=n=>DIRTY_PREFIX+encodeURIComponent(String(n));
const fallbackKeyFor=n=>FALLBACK_PREFIX+encodeURIComponent(String(n));
const json=(d,s=200)=>new Response(JSON.stringify(d),{status:s,headers:{...CORS,"Content-Type":"application/json; charset=utf-8","Cache-Control":"no-store"}});
const err=(m,s=400)=>json({error:m},s);
const SESSION_COOKIE="bsky_poster_session";
const toB64Url=bytes=>btoa(String.fromCharCode(...bytes)).replace(/\+/g,"-").replace(/\//g,"_").replace(/=+$/g,"");
const fromB64Url=value=>Uint8Array.from(atob(value.replace(/-/g,"+").replace(/_/g,"/")+"=".repeat((4-value.length%4)%4)),c=>c.charCodeAt(0));
async function sessionKey(env){return crypto.subtle.importKey("raw",new TextEncoder().encode(env.POSTER_API_KEY),{name:"HMAC",hash:"SHA-256"},false,["sign","verify"]);}
async function makeSession(env,expiresAt){const payload=toB64Url(new TextEncoder().encode(JSON.stringify({exp:expiresAt||0}))),key=await sessionKey(env),sig=new Uint8Array(await crypto.subtle.sign("HMAC",key,new TextEncoder().encode(payload)));return payload+"."+toB64Url(sig);}
async function validSession(req,env){try{const raw=(req.headers.get("Cookie")||"").split(";").map(x=>x.trim()).find(x=>x.startsWith(SESSION_COOKIE+"="));if(!raw)return false;const token=decodeURIComponent(raw.slice(SESSION_COOKIE.length+1)),parts=token.split(".");if(parts.length!==2)return false;const key=await sessionKey(env),ok=await crypto.subtle.verify("HMAC",key,fromB64Url(parts[1]),new TextEncoder().encode(parts[0]));if(!ok)return false;const data=JSON.parse(new TextDecoder().decode(fromB64Url(parts[0])));return !data.exp||data.exp>Date.now();}catch{return false;}}
async function authorized(req,env){const got=req.headers.get("X-API-Key")||(req.headers.get("Authorization")||"").replace(/^Bearer\s+/i,"");if(env.POSTER_API_KEY&&got===env.POSTER_API_KEY)return true;return !!env.POSTER_API_KEY&&validSession(req,env);}
function parseRange(range){
 const m=String(range||"").match(/^\s*(?:'((?:[^']|'')+)'|([^!]+))!([^!]+)\s*$/);if(!m)throw Error("Unsupported A1 range: "+range);
 const table=(m[1]||m[2]).replace(/''/g,"'").trim(),parts=m[3].replace(/\$/g,"").split(":");
 const cn=s=>{let n=0;for(const c of s.toUpperCase())n=n*26+c.charCodeAt(0)-64;return n;};
 const co=s=>{const z=s.match(/^([A-Za-z]*)(\d*)$/);if(!z)throw Error("Bad A1 coordinate");return {c:z[1]?cn(z[1]):null,r:z[2]?Number(z[2]):null};};
 const a=co(parts[0]),b=co(parts[1]||parts[0]);return {table,c1:a.c||1,r1:a.r||1,c2:b.c,r2:b.r};
}
const keyFor=n=>PREFIX+encodeURIComponent(String(n));

// One SQLite-backed Durable Object per table keeps writes isolated and strongly consistent.
function encodeBase64(bytes){
 let binary="";
 for(let i=0;i<bytes.length;i+=32768)binary+=String.fromCharCode(...bytes.subarray(i,i+32768));
 return btoa(binary);
}
function decodeBase64(value){
 const binary=atob(value),bytes=new Uint8Array(binary.length);
 for(let i=0;i<binary.length;i++)bytes[i]=binary.charCodeAt(i);
 return bytes;
}
export class TableStore {
 constructor(ctx,env){
  this.ctx=ctx;this.env=env;
  ctx.blockConcurrencyWhile(async()=>{
   ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS state (key TEXT PRIMARY KEY, value TEXT NOT NULL)");
   ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS chunks (part INTEGER PRIMARY KEY, data TEXT NOT NULL)");
  });
 }
 readState(){
  return Object.fromEntries(this.ctx.storage.sql.exec("SELECT key,value FROM state").toArray().map(x=>[x.key,x.value]));
 }
 readSnapshot(){
  const state=this.readState(),count=Number(state.chunkCount||0);
  if(!count)return {exists:false,headers:[],rows:[],dirtyVersion:state.dirtyVersion||null,updatedAt:state.updatedAt||null};
  const chunks=this.ctx.storage.sql.exec("SELECT data FROM chunks ORDER BY part").toArray();
  if(chunks.length!==count)throw Error("Durable Object table snapshot is incomplete; refusing to return partial data");
  const parts=chunks.map(x=>decodeBase64(x.data)),size=parts.reduce((n,x)=>n+x.length,0),all=new Uint8Array(size);
  let offset=0;for(const part of parts){all.set(part,offset);offset+=part.length;}
  const value=JSON.parse(new TextDecoder().decode(all));
  if(!Array.isArray(value.headers)||!Array.isArray(value.rows))throw Error("Durable Object table snapshot has an invalid schema");
  return {...value,exists:true,dirtyVersion:state.dirtyVersion||null,updatedAt:state.updatedAt||null};
 }
 writeSnapshot(body){
  const value={headers:Array.isArray(body.headers)?body.headers:[],rows:Array.isArray(body.rows)?body.rows:[]};
  const serialized=JSON.stringify(value),bytes=new TextEncoder().encode(serialized),old=this.readSnapshot();
  const same=old.exists&&JSON.stringify({headers:old.headers,rows:old.rows})===serialized;
  const dirtyVersion=body.markDirty===false?"":(body.dirtyVersion||crypto.randomUUID());
  if(same&&String(old.dirtyVersion||"")===dirtyVersion)return {ok:true,unchanged:true,dirtyVersion:old.dirtyVersion||null};
  const parts=[];
  for(let i=0;i<bytes.length;i+=256*1024)parts.push(encodeBase64(bytes.subarray(i,i+256*1024)));
  this.ctx.storage.transactionSync(()=>{
   this.ctx.storage.sql.exec("DELETE FROM chunks");
   for(let i=0;i<parts.length;i++)this.ctx.storage.sql.exec("INSERT INTO chunks(part,data) VALUES(?,?)",i,parts[i]);
   const put=(key,val)=>this.ctx.storage.sql.exec("INSERT INTO state(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",key,String(val));
   put("chunkCount",parts.length);put("dirtyVersion",dirtyVersion);put("updatedAt",new Date().toISOString());
  });
  return {ok:true,unchanged:false,dirtyVersion:dirtyVersion||null,chunks:parts.length,bytes:bytes.length};
 }
 clearDirty(version){
  const state=this.readState(),current=state.dirtyVersion||"";
  if(!current||current!==String(version||""))return {ok:true,cleared:false};
  this.ctx.storage.transactionSync(()=>{
   this.ctx.storage.sql.exec("INSERT INTO state(key,value) VALUES('dirtyVersion','') ON CONFLICT(key) DO UPDATE SET value=''");
   this.ctx.storage.sql.exec("INSERT INTO state(key,value) VALUES('updatedAt',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",new Date().toISOString());
  });
  return {ok:true,cleared:true};
 }
 async fetch(request){
  try{
   const url=new URL(request.url);
   if(url.pathname==="/table"&&request.method==="GET")return json(this.readSnapshot());
   if(url.pathname==="/table"&&request.method==="PUT")return json(this.writeSnapshot(await request.json()));
   if(url.pathname==="/status"&&request.method==="GET"){const s=this.readState();return json({dirtyVersion:s.dirtyVersion||null,updatedAt:s.updatedAt||null,chunkCount:Number(s.chunkCount||0)});}
   if(url.pathname==="/mark-synced"&&request.method==="POST")return json(this.clearDirty((await request.json()).version));
   return err("Not found",404);
  }catch(e){return err(e?.message||"Durable Object storage error",500);}
 }
}
async function doTableRequest(env,name,path,method="GET",body){
 const stub=env.TABLES.getByName(String(name));
 const response=await stub.fetch(new Request("https://table-store"+path,{method,headers:{"Content-Type":"application/json"},body:body===undefined?undefined:JSON.stringify(body)}));
 const result=await response.json();
 if(!response.ok)throw Error(result.error||"Durable Object table request failed");
 return result;
}
async function getDoTable(env,name){
 return doTableRequest(env,name,"/table","GET");
}
async function putDoTable(env,name,table,dirtyVersion=null){
 return doTableRequest(env,name,"/table","PUT",{headers:table.headers,rows:table.rows,dirtyVersion,markDirty:!!dirtyVersion});
}
async function updateDoRegistry(env,names,counts={}){
 const current=await getDoTable(env,"__registry");
 const rows=(current.rows||[]).filter(r=>names.some(n=>String(n).toLowerCase()===String(r[0]||"").toLowerCase()));
 for(const name of names){
  const hit=rows.find(r=>String(r[0]).toLowerCase()===String(name).toLowerCase());
  const count=Number(counts[name]??hit?.[1]??0);
  if(hit)hit[1]=count;else rows.push([name,count]);
 }
 await putDoTable(env,"__registry",{headers:["TABLE_NAME","ROW_COUNT"],rows},null);
}
async function getDirty(env){
 const names=await getNames(env);
 if(env.TABLES){
  // Lazy-migrate legacy KV tables and their dirty markers before any MEGA snapshot can overwrite them.
  const pairs=await Promise.all(names.map(async n=>{const table=await getTable(env,n);return [n,table._dirtyVersion||null];}));
  return Object.fromEntries(pairs.filter(([,v])=>v));
 }
 const pairs=await Promise.all(names.map(async n=>[n,await env.SETTINGS.get(dirtyKeyFor(n))]));
 return Object.fromEntries(pairs.filter(([,v])=>v));
}
async function markDirty(env,n){
 const v=crypto.randomUUID();
 if(env.TABLES){await doTableRequest(env,n,"/table","PUT",{headers:(await getTable(env,n)).headers,rows:(await getTable(env,n)).rows,dirtyVersion:v,markDirty:true});return v;}
 await env.SETTINGS.put(dirtyKeyFor(n),v);return v;
}
async function getNames(env){
 if(env.TABLES){
  let names=[];
  try{const registry=await getDoTable(env,"__registry");if(registry.exists)names=(registry.rows||[]).map(r=>String(r[0]||"")).filter(Boolean);}catch{}
  if(env.SETTINGS){
   try{
    const meta=await env.SETTINGS.get(META_KEY,"json");
    if(Array.isArray(meta?.tables)){
     const merged=[...new Set([...names,...meta.tables])];
     if(merged.length!==names.length)try{await updateDoRegistry(env,merged,{});}catch{}
     return merged;
    }
   }catch{/* KV may be over its Free read quota; MEGA sync can still seed Durable Objects. */}
  }
  return names;
 }
 const meta=await env.SETTINGS.get(META_KEY,"json");
 if(Array.isArray(meta?.tables))return meta.tables;
 return [];
}
async function getTable(env,n){
 if(env.TABLES){
  let fallback=null;
  if(env.SETTINGS){try{fallback=await env.SETTINGS.get(fallbackKeyFor(n),"json");}catch{}}
  let stored;
  try{stored=await getDoTable(env,n);}catch(e){
   if(fallback&&fallback.source==="kv-overflow")return {...fallback,_dirtyVersion:fallback.dirtyVersion||null,_fallback:true};
   throw e;
  }
  if(fallback&&fallback.source==="kv-overflow"&&(!stored.exists||Date.parse(fallback.updatedAt||0)>Date.parse(stored.updatedAt||0)))
   return {headers:fallback.headers||[],rows:fallback.rows||[],_dirtyVersion:fallback.dirtyVersion||null,_fallback:true};
  if(stored.exists)return {headers:stored.headers,rows:stored.rows,_dirtyVersion:stored.dirtyVersion||null};
  if(env.SETTINGS){
   let legacy=null,legacyDirty=null;
   try{legacy=await env.SETTINGS.get(keyFor(n),"json");if(legacy&&Array.isArray(legacy.headers)&&Array.isArray(legacy.rows))legacyDirty=await env.SETTINGS.get(dirtyKeyFor(n));}catch{/* KV read quota may be exhausted; the MEGA snapshot can repopulate this table. */}
   if(legacy&&Array.isArray(legacy.headers)&&Array.isArray(legacy.rows)){
    try{await putDoTable(env,n,legacy,legacyDirty||null);const names=await getNames(env);await updateDoRegistry(env,names,{[n]:legacy.rows.length});}catch{/* Keep serving the legacy copy and its dirty marker through the KV fallback path. */}
    return {...legacy,_dirtyVersion:legacyDirty||null};
   }
  }
  return {headers:[],rows:[]};
 }
 const raw=await env.SETTINGS.get(keyFor(n),"json");
 if(raw&&Array.isArray(raw.headers)&&Array.isArray(raw.rows))return raw;
 return {headers:[],rows:[]};
}
function toRows(table){return (table.rows||[]).map((data,i)=>({row_num:i+2,data:Array.isArray(data)?data:[]}));}
async function saveTable(env,n,table){
 if(!env.SETTINGS&&!env.TABLES)throw Error("No storage binding is configured");
 const value={headers:Array.isArray(table.headers)?table.headers:[],rows:Array.isArray(table.rows)?table.rows:[]};
 if(env.TABLES){
  const version=crypto.randomUUID();
  let names=[],isNew=true;
  try{
   const previous=await getDoTable(env,n);
   if(previous.exists&&JSON.stringify({headers:previous.headers,rows:previous.rows})===JSON.stringify(value))return {unchanged:true,storage:"durable-objects-sqlite"};
   names=await getNames(env);isNew=!names.some(x=>String(x).toLowerCase()===String(n).toLowerCase());
   if(isNew)names.push(n);
   await updateDoRegistry(env,names,{[n]:value.rows.length});
   const saved=await putDoTable(env,n,value,version);
   if(env.SETTINGS)try{await env.SETTINGS.delete(fallbackKeyFor(n));}catch{}
   return {...saved,unchanged:false,dirtyVersion:version,storage:"durable-objects-sqlite"};
  }catch(doError){
   if(!env.SETTINGS)throw doError;
   if(isNew){
    const meta=await env.SETTINGS.get(META_KEY,"json").catch(()=>({tables:[]}));
    const names=[...new Set([...(Array.isArray(meta?.tables)?meta.tables:[]),n])];
    await env.SETTINGS.put(META_KEY,JSON.stringify({version:1,tables:names,updatedAt:new Date().toISOString(),source:"MEGA JSON overflow registry"}));
   }
   const fallback={headers:value.headers,rows:value.rows,dirtyVersion:version,updatedAt:new Date().toISOString(),source:"kv-overflow"};
   const fallbackBytes=new TextEncoder().encode(JSON.stringify(fallback)).byteLength;
   if(fallbackBytes>25*1024*1024)throw Error("Durable Object write failed and the KV overflow copy exceeds 25 MiB: "+doError.message);
   await env.SETTINGS.put(fallbackKeyFor(n),JSON.stringify(fallback));
   return {unchanged:false,dirtyVersion:version,storage:"kv-overflow",fallback:true,reason:doError.message};
  }
 }
 const serialized=JSON.stringify(value),bytes=new TextEncoder().encode(serialized).byteLength;
 if(bytes>25*1024*1024)throw Error("Table "+n+" exceeds Cloudflare KV's 25 MiB value limit");
 // Avoid spending two KV writes when a caller saves an unchanged table (common in profile sync).
 // The read is intentional: on Free, writes are the tighter daily quota.
 const previous=await env.SETTINGS.get(keyFor(n));
 if(previous===serialized)return {unchanged:true};
 const names=await getNames(env),isNew=!names.some(x=>x.toLowerCase()===String(n).toLowerCase());
 // Register new table names first. If a later write is rejected, the dashboard sees an
 // empty table rather than silently hiding a value that was successfully written.
 if(isNew){names.push(n);await env.SETTINGS.put(META_KEY,JSON.stringify({version:1,tables:names,updatedAt:new Date().toISOString(),source:"MEGA JSON"}));}
 // Mark dirty before publishing the table so a concurrent MEGA->KV snapshot cannot overwrite it.
 await markDirty(env,n);
 try{
  await env.SETTINGS.put(keyFor(n),serialized);
 }catch(writeError){
  // Do not leave a stale dirty marker behind when the table value itself was rejected.
  try{await env.SETTINGS.delete(dirtyKeyFor(n));}catch{}
  throw writeError;
 }
 return {unchanged:false};
}
async function ensureTable(env,n){const t=await getTable(env,n);if(!t.headers.length&&!t.rows.length)await saveTable(env,n,{headers:[],rows:[]});}
async function allTables(env,namesOverride){
 const names=namesOverride||await getNames(env),out={};
 for(const n of names){const t=await getTable(env,n);out[n]={headers:t.headers,rows:t.rows};}
 return out;
}
async function dispatchMegaSync(env){
 if(!env.GITHUB_TOKEN)return {queued:false,reason:"GITHUB_TOKEN is not configured; the change is saved in the primary database but not yet copied to MEGA."};
 const r=await fetch("https://api.github.com/repos/michele7431/bsk2/actions/workflows/dashboard-settings.yml/dispatches",{method:"POST",headers:{"Accept":"application/vnd.github+json","Authorization":"Bearer "+env.GITHUB_TOKEN,"X-GitHub-Api-Version":"2022-11-28","Content-Type":"application/json","User-Agent":"bluesky-poster-dashboard"},body:JSON.stringify({ref:"main",inputs:{sync_snapshot:"true"}})});
 if(!r.ok)return {queued:false,reason:"Database saved, but MEGA sync dispatch failed ("+r.status+"): "+(await r.text()).slice(0,250)};
 return {queued:true};
}
async function writeRange(env,range,values,append=false){
 const p=parseRange(range);await ensureTable(env,p.table);const t=await getTable(env,p.table),rows=toRows(t);
 if(append){for(const row of values||[])rows.push({row_num:rows.length+2,data:Array.isArray(row)?row:[]});}
 else for(let ri=0;ri<(values||[]).length;ri++){
  const rn=p.r1+ri,input=values[ri]||[];
  if(rn===1){for(let ci=0;ci<input.length;ci++)t.headers[p.c1-1+ci]=input[ci];}
  else {let row=rows.find(x=>x.row_num===rn);if(!row){row={row_num:rn,data:[]};rows.push(row);rows.sort((a,b)=>a.row_num-b.row_num);}for(let ci=0;ci<input.length;ci++)row.data[p.c1-1+ci]=input[ci];}
 }
 const max=rows.reduce((m,x)=>Math.max(m,x.row_num),1),packed=[];for(let rn=2;rn<=max;rn++){const hit=rows.find(x=>x.row_num===rn);packed.push(hit?hit.data:[]);}
 const saved=await saveTable(env,p.table,{headers:t.headers,rows:packed});
 return {updatedRows:(values||[]).length,storage:saved?.storage||(env.TABLES?"durable-objects-sqlite":"cloudflare-kv"),fallback:!!saved?.fallback};
}
async function readRange(env,range){
 const p=parseRange(range),t=await getTable(env,p.table),out=[];
 if(p.r1<=1){const h=t.headers.slice(p.c1-1,p.c2||t.headers.length);while(h.length&&(h[h.length-1]===""||h[h.length-1]==null))h.pop();if(h.length)out.push(h);}
 const rows=toRows(t);
 for(const x of rows){if(x.row_num<Math.max(2,p.r1)||(p.r2&&x.row_num>p.r2))continue;const v=x.data.slice(p.c1-1,p.c2||x.data.length);while(v.length&&(v[v.length-1]===""||v[v.length-1]==null))v.pop();if(v.length)out.push(v);}
 return out;
}
export default {async fetch(req,env){
 if(req.method==="OPTIONS")return new Response(null,{headers:CORS});
 const u=new URL(req.url),p=u.pathname;
 if(p==="/api/health"){
  if(env.TABLES){const names=await getNames(env);return json({ok:true,service:"bluesky-poster-api",database:"durable-objects-sqlite",snapshotReady:names.length>0,tables:names.length,source:"MEGA JSON",legacyKvAvailable:!!env.SETTINGS});}
  const meta=await env.SETTINGS.get(META_KEY,"json");return json({ok:true,service:"bluesky-poster-api",database:"cloudflare-kv",snapshotReady:Array.isArray(meta?.tables),tables:meta?.tables?.length||0,source:"MEGA JSON"});
 }
 if(p==="/"||p==="/dashboard"){
   if(!env.ASSETS)return new Response("Dashboard assets not configured",{status:503});
   const asset=await env.ASSETS.fetch(new Request(new URL("/index.html",req.url)));
   const headers=new Headers(asset.headers);headers.set("Cache-Control","no-store, max-age=0, must-revalidate");headers.set("Pragma","no-cache");
   return new Response(asset.body,{status:asset.status,statusText:asset.statusText,headers});
  }
 if(!p.startsWith("/api/"))return err("Not found",404);
 if(p==="/api/auth/login"&&req.method==="POST"){
  const body=await req.json(),provided=String(body?.key||"");
  if(!env.POSTER_API_KEY||provided!==env.POSTER_API_KEY)return err("Invalid API key",401);
  const remember=body?.remember!==false,expires=remember?Date.now()+30*24*60*60*1000:0,token=await makeSession(env,expires);
  const age=remember?"; Max-Age=2592000":"";
  return new Response(JSON.stringify({ok:true,remembered:remember}),{headers:{...CORS,"Content-Type":"application/json; charset=utf-8","Cache-Control":"no-store","Set-Cookie":SESSION_COOKIE+"="+encodeURIComponent(token)+"; Path=/; HttpOnly; Secure; SameSite=Strict"+age}});
 }
 if(p==="/api/auth/logout"&&req.method==="POST")return new Response(JSON.stringify({ok:true}),{headers:{...CORS,"Content-Type":"application/json; charset=utf-8","Cache-Control":"no-store","Set-Cookie":SESSION_COOKIE+"=; Path=/; HttpOnly; Secure; SameSite=Strict; Max-Age=0"}});
 if(!await authorized(req,env))return err("Unauthorized",401);
 if(p==="/api/admin/delete-posted-media"&&req.method==="POST"){
  if(!env.GITHUB_TOKEN)return err("GITHUB_TOKEN is not configured; cannot queue posted-media cleanup.",503);
  const response=await fetch("https://api.github.com/repos/michele7431/bsk2/actions/workflows/dashboard-settings.yml/dispatches",{method:"POST",headers:{"Accept":"application/vnd.github+json","Authorization":"Bearer "+env.GITHUB_TOKEN,"X-GitHub-Api-Version":"2022-11-28","Content-Type":"application/json","User-Agent":"bluesky-poster-dashboard"},body:JSON.stringify({ref:"main",inputs:{sync_snapshot:"true",delete_posted_media:"true"}})});
  if(!response.ok)return err("Could not queue posted-media cleanup ("+response.status+"): "+(await response.text()).slice(0,250),502);
  return json({ok:true,queued:true,message:"Posted-media cleanup queued. It will delete only uniquely identified MEGA files referenced by posted PostPlan rows and not referenced by any non-posted row."},202);
 }
 if(p==="/api/admin/reconcile-missing-media"&&req.method==="POST"){
  if(!env.GITHUB_TOKEN)return err("GITHUB_TOKEN is not configured; cannot queue MEGA reconciliation.",503);
  const response=await fetch("https://api.github.com/repos/michele7431/bsk2/actions/workflows/dashboard-settings.yml/dispatches",{method:"POST",headers:{"Accept":"application/vnd.github+json","Authorization":"Bearer "+env.GITHUB_TOKEN,"X-GitHub-Api-Version":"2022-11-28","Content-Type":"application/json","User-Agent":"bluesky-poster-dashboard"},body:JSON.stringify({ref:"main",inputs:{sync_snapshot:"true",reconcile_missing_media:"true"}})});
  if(!response.ok)return err("Could not queue MEGA reconciliation ("+response.status+"): "+(await response.text()).slice(0,250),502);
  return json({ok:true,queued:true,message:"All configured MEGA remotes will be scanned. Only confirmed-missing pending PostPlan rows can be removed."},202);
 }
 try{
  if(!env.SETTINGS&&!env.TABLES)return err("No database storage binding is configured",503);
  if(p==="/api/sheets/values:batchGet"&&req.method==="POST"){const b=await req.json(),a=[];for(const r of b.ranges||[])a.push({range:r,values:await readRange(env,r)});return json({valueRanges:a});}
  if(p==="/api/sheets/values:get"&&req.method==="GET"){const r=u.searchParams.get("range");return json({range:r,values:await readRange(env,r)});}
  if(p==="/api/sheets/values:update"&&req.method==="POST"){const b=await req.json(),v=await writeRange(env,b.range,b.values);const sync=await dispatchMegaSync(env);return json({...v,megaSync:sync});}
  if(p==="/api/sheets/values:batchUpdate"&&req.method==="POST"){const b=await req.json();let n=0,fallback=false;for(const x of b.data||[]){const saved=await writeRange(env,x.range,x.values);n+=saved.updatedRows;fallback=fallback||!!saved.fallback;}const sync=await dispatchMegaSync(env);return json({totalUpdatedRows:n,fallback,storage:fallback?"kv-overflow":env.TABLES?"durable-objects-sqlite":"cloudflare-kv",megaSync:sync});}
  if(p==="/api/sheets/values:append"&&req.method==="POST"){const b=await req.json(),v=await writeRange(env,b.range,b.values,true);const sync=await dispatchMegaSync(env);return json({...v,megaSync:sync});}
  if(p==="/api/sheets/spreadsheets:get"&&req.method==="GET"){const names=await getNames(env);return json({sheets:names.map((title,i)=>({properties:{sheetId:i+1,title,gridProperties:{rowCount:100000,columnCount:100}}}))});}
  if(p==="/api/sheets/spreadsheets:batchUpdate"&&req.method==="POST"){const b=await req.json();for(const x of b.requests||[])if(x.addSheet?.properties?.title)await ensureTable(env,x.addSheet.properties.title);return json({replies:[]});}
  if(p==="/api/admin/workflows"&&req.method==="GET"){const r=await fetch("https://api.github.com/repos/michele7431/bsk2/actions/runs?per_page=20",{headers:{"Accept":"application/vnd.github+json","User-Agent":"bluesky-poster-dashboard"}});if(!r.ok)return err("GitHub Actions API returned "+r.status,502);const x=await r.json();return json({workflow_runs:(x.workflow_runs||[]).map(w=>({id:w.id,name:w.name,path:w.path,head_branch:w.head_branch,created_at:w.created_at,status:w.status,conclusion:w.conclusion,html_url:w.html_url}))});}
  if(p==="/api/admin/summary"&&req.method==="GET"){
   // Read the registry once and reuse it for all table loads in the overview.
   const names=await getNames(env),all=await allTables(env,names);
   const rows=Object.values(all).reduce((sum,t)=>sum+t.rows.length,0);
   const wanted=names.filter(n=>["credentials","postplan"].includes(String(n).toLowerCase()));
   const tables=Object.fromEntries(wanted.filter(n=>all[n]).map(n=>[n,all[n]]));
   const find=(n)=>Object.keys(tables).find(x=>x.toLowerCase()===n.toLowerCase());
   const count=(n,h)=>{const k=find(n);if(!k)return 0;const t=tables[k],i=t.headers.findIndex(x=>String(x).trim().toLowerCase()===h.toLowerCase());return t.rows.filter(x=>i>=0&&x[i]).length;};
   return json({tables:names.length,tableNames:names,rows,accounts:count("Credentials","BSKY_HANDLE"),posts:count("PostPlan","File Name"),storage:env.TABLES?"Cloudflare Durable Objects SQLite":"Cloudflare KV"});
  }
  if(p==="/api/admin/table"&&req.method==="GET"){const n=u.searchParams.get("name");if(!n)return err("Missing table name");let t=await getTable(env,n);if(String(n).trim().toLowerCase()==="hashtag"&&!t.headers.length){t={headers:["hashtags","count","likes","seed","status"],rows:t.rows||[]};await saveTable(env,"HashTag",t);}if(String(n).trim().toLowerCase()==="profiledata"){if(!t.headers.length)t={headers:[],rows:t.rows||[]};const required=["BSKY_HANDLE","IMAGE_FILENAME","BIO","FULLNAME","LINK_URL","CAPTION","ASSIGNED_TO","PIN_PREVIEW_STATUS","PIN_PREVIEW_POST_URI"];let changed=false;for(const h of required)if(!t.headers.some(x=>String(x).trim().toLowerCase()===h.toLowerCase())){t.headers.push(h);changed=true;}if(changed)await saveTable(env,"Profiledata",t);}return json({headers:t.headers,rows:toRows(t)});}
  if(p==="/api/admin/setting"&&req.method==="POST"){
   const b=await req.json(),rowNum=Number(b.row_num),value=String(b.value??""),key=String(b.key??"").trim(),t=await getTable(env,"Settings"),rows=toRows(t),row=rows.find(x=>x.row_num===rowNum);
   const ki=t.headers.findIndex(x=>String(x).trim().toLowerCase()==="key"),vi=t.headers.findIndex(x=>String(x).trim().toLowerCase()==="value");
   if(!Number.isInteger(rowNum)||rowNum<2||!key||ki<0||vi<0)return err("Invalid setting row, key, or Settings schema");
   if(!row||String(row.data[ki]??"").trim()!==key)return err("Setting row changed; refresh the dashboard and try again",409);
   while(row.data.length<=vi)row.data.push("");row.data[vi]=value;
   const packed=rows.map(x=>x.data);await saveTable(env,"Settings",{headers:t.headers,rows:packed});
   const sync=await dispatchMegaSync(env);return json({ok:true,saved:true,queued:sync.queued,row_num:rowNum,value,megaSync:sync});
  }
  if(p==="/api/admin/bulk"&&req.method==="POST"){
   const b=await req.json(),name=String(b.table||""),incoming=Array.isArray(b.rows)?b.rows:[],mode=["skip","update","add"].includes(b.duplicateMode)?b.duplicateMode:"skip";
   if(!name||!incoming.length)return err("Choose a table and provide at least one row");
   const t=await getTable(env,name),isCredentials=name.trim().toLowerCase()==="credentials",isProfiledata=name.trim().toLowerCase()==="profiledata",isImages=name.trim().toLowerCase()==="images";
   const ensureHeader=(table,label)=>{let i=table.headers.findIndex(h=>String(h).trim().toLowerCase()===label.toLowerCase());if(i<0){table.headers.push(label);i=table.headers.length-1;}return i;};
   const norm=v=>String(v??"").trim().replace(/^@/,"").replace(/^https?:\/\/(?:www\.)?bsky\.app\/profile\//i,"").replace(/\/$/,"").replace(/\.bsky\.social$/i,"").toLowerCase();
   let autoHashtagsIndex=-1,hashtagsIndex=-1,linkUrlIndex=-1,linkTextIndex=-1;
   if(isCredentials){
    autoHashtagsIndex=ensureHeader(t,"AUTO_HASHTAGS");hashtagsIndex=ensureHeader(t,"HASHTAGS");
    linkUrlIndex=ensureHeader(t,"LINK_URL");linkTextIndex=ensureHeader(t,"LINK_DISPLAY_TEXT");
   }
   const findCol=(table,names)=>table.headers.findIndex(h=>names.includes(String(h).trim().toLowerCase()));
   const rows=toRows(t),keyName=String(b.key||""),ki=t.headers.findIndex(h=>String(h).trim().toLowerCase()===keyName.toLowerCase());
   if(ki<0)return err("Duplicate-check column not found: "+keyName);
   const folderIndex=isImages?findCol(t,["folder"]):-1;
   if(isImages&&folderIndex<0)return err("Images import requires a Folder column");
   const identity=row=>isImages?(norm(row[folderIndex])+"|"+norm(row[ki])):norm(row[ki]);
   const existing=new Map();for(const r of rows){const k=identity(r.data);if(k&&!existing.has(k))existing.set(k,r);}
   const newHandles=new Set((Array.isArray(b.newHandles)?b.newHandles:[]).map(norm));
   let linkTable=null,hashTable=null,linkAssigned=0,hashtagAssigned=0,linkCursor=0,hashCursor=0;
   if(isCredentials&&b.importLinks){linkTable=await getTable(env,"LinkPlan");const ui=findCol(linkTable,["url","link_url"]),si=ensureHeader(linkTable,"Status"),ai=ensureHeader(linkTable,"Assigned To"),di=findCol(linkTable,["link_display_text","display text","link display text","display_text"]);linkTable.__cols={url:ui,status:si,assigned:ai,display:di};}
   if(isCredentials&&b.importHashtags){hashTable=await getTable(env,"HashTag");const ti=findCol(hashTable,["hashtags","hashtag","tags"]),si=ensureHeader(hashTable,"status"),ai=ensureHeader(hashTable,"Assigned To");hashTable.__cols={tags:ti,status:si,assigned:ai};}
   const findAvailable=(table,kind,handle,cursor)=>{
    const c=table.__cols;
    for(let i=cursor;i<table.rows.length;i++){
     const row=table.rows[i];const value=row[c[kind]];
     const status=String(row[c.status]??"").trim().toLowerCase(),assigned=String(row[c.assigned]??"").trim();
     if(!value||assigned||status==="posted"||status==="used"||status==="uncertain"||status==="assigned"||status.startsWith("claimed_"))continue;
     return i;
    }
    return -1;
   };
   let added=0,updated=0,skipped=0;
   let credentialMap=new Map(),profileHandleIndex=-1,profileLinkIndex=-1;
   if(isProfiledata){const ct=await getTable(env,"Credentials"),chi=ct.headers.findIndex(h=>String(h).trim().toLowerCase()==="bsky_handle"),cli=ct.headers.findIndex(h=>String(h).trim().toLowerCase()==="link_url");profileHandleIndex=ensureHeader(t,"BSKY_HANDLE");ensureHeader(t,"IMAGE_FILENAME");ensureHeader(t,"BIO");ensureHeader(t,"FULLNAME");profileLinkIndex=ensureHeader(t,"LINK_URL");ensureHeader(t,"CAPTION");ensureHeader(t,"ASSIGNED_TO");ensureHeader(t,"PIN_PREVIEW_STATUS");ensureHeader(t,"PIN_PREVIEW_POST_URI");if(chi>=0&&cli>=0)for(const cr of ct.rows){const ch=norm(cr[chi]);if(ch)credentialMap.set(ch,String(cr[cli]??"").trim());}}
   for(const raw of incoming){
    const row=Array.from({length:t.headers.length},(_,i)=>raw[i]??"");
    if(isImages&&(!norm(row[folderIndex])||!norm(row[ki]))){skipped++;continue;}
    if(isProfiledata){const handle=norm(row[profileHandleIndex]),credentialLink=credentialMap.get(handle)||"",bioIndex=t.headers.findIndex(h=>String(h).trim().toLowerCase()==="bio"),captionIndex=t.headers.findIndex(h=>String(h).trim().toLowerCase()==="caption");if(credentialLink)row[profileLinkIndex]=credentialLink;if(bioIndex>=0&&captionIndex>=0&&!String(row[captionIndex]??"").trim())row[captionIndex]=row[bioIndex]??"";}
    const k=identity(row);if(!k||k.endsWith("|")){if(isProfiledata&&row.some(v=>String(v??'').trim())){rows.push({row_num:rows.length+2,data:row});added++;continue;}skipped++;continue;}const hit=existing.get(k);
    if(hit&&isImages&&mode==="add"){skipped++;continue;}
    if(hit&&mode==="skip"){skipped++;continue;}
    if(hit&&mode==="update"){for(let i=0;i<row.length;i++)if(i!==ki&&row[i]!==""&&row[i]!==null&&row[i]!==undefined)hit.data[i]=row[i];updated++;continue;}
    const isNew=!hit&&(!newHandles.size||newHandles.has(k));
    if(isCredentials&&isNew){
     if(b.importHashtags){
      row[autoHashtagsIndex]="TRUE";
      const idx=findAvailable(hashTable,"tags",k,hashCursor);
      if(idx>=0){const c=hashTable.__cols,src=hashTable.rows[idx];row[hashtagsIndex]=String(src[c.tags]??"");src[c.status]="assigned";src[c.assigned]=String(row[ki]??"");hashCursor=idx+1;hashtagAssigned++;}
     }else if(!String(row[autoHashtagsIndex]??"").trim())row[autoHashtagsIndex]="FALSE";
     if(b.importLinks){
      const idx=findAvailable(linkTable,"url",k,linkCursor);
      if(idx>=0){const c=linkTable.__cols,src=linkTable.rows[idx],url=String(src[c.url]??"").trim();let display=c.display>=0?String(src[c.display]??"").trim():"";if(!display||display===url){display=url.replace(/^https?:\/\//i,"");}else if(/^https?:\/\//i.test(display)){display=display.replace(/^https?:\/\//i,"");}row[linkUrlIndex]=url;row[linkTextIndex]=display;src[c.status]="assigned";src[c.assigned]=String(row[ki]??"");linkCursor=idx+1;linkAssigned++;}
     }
    }
    rows.push({row_num:rows.length+2,data:row});added++;if(!hit)existing.set(k,rows[rows.length-1]);
   }
   await saveTable(env,name,{headers:t.headers,rows:rows.map(x=>x.data)});
   if(linkTable)await saveTable(env,"LinkPlan",{headers:linkTable.headers,rows:linkTable.rows});
   if(hashTable)await saveTable(env,"HashTag",{headers:hashTable.headers,rows:hashTable.rows});
   const sync=await dispatchMegaSync(env);return json({added,updated,skipped,total:incoming.length,linkAssigned,hashtagAssigned,megaSync:sync});
  }
  if(p==="/api/admin/bulk-delete-accounts"&&req.method==="POST"){
   const b=await req.json(),requested=Array.isArray(b.row_nums)?b.row_nums.map(Number).filter(Number.isFinite):[];
   if(!requested.length)return err("Select at least one account");
   if(requested.length>500)return err("Bulk removal is limited to 500 accounts per request");
   const t=await getTable(env,"Credentials"),rows=toRows(t),selected=new Set(requested);
   const hi=t.headers.findIndex(x=>String(x).trim().toLowerCase()==="bsky_handle");
   if(hi<0)return err("Credentials table has no BSKY_HANDLE column",400);
   const removed=rows.filter(x=>selected.has(Number(x.row_num)));
   if(!removed.length)return err("No selected account rows were found",404);
   const handles=new Set(removed.map(x=>String(x.data[hi]||"").trim().replace(/^@/,"").toLowerCase()).filter(Boolean));
   const kept=rows.filter(x=>!selected.has(Number(x.row_num)));
   await saveTable(env,"Credentials",{headers:t.headers,rows:kept.map(x=>x.data)});
   const cleaned={Report:0,PostAnalytics:0};
   for(const tableName of ["Report","PostAnalytics"]){
    const rt=await getTable(env,tableName),ri=rt.headers.findIndex(x=>String(x).trim().toLowerCase()==="handle");
    if(ri<0)continue;
    const next=rt.rows.filter(row=>!handles.has(String(row[ri]||"").trim().replace(/^@/,"").toLowerCase()));
    cleaned[tableName]=rt.rows.length-next.length;
    if(cleaned[tableName])await saveTable(env,tableName,{headers:rt.headers,rows:next});
   }
   const sync=await dispatchMegaSync(env);
   return json({ok:true,deletedAccounts:removed.length,deletedReports:cleaned.Report,deletedPostAnalytics:cleaned.PostAnalytics,megaSync:sync});
  }
  if(p==="/api/admin/row"&&req.method==="POST"){const b=await req.json(),name=String(b.table||"");if(!name)return err("Missing table name");const t=await getTable(env,name),rows=toRows(t);rows.push({row_num:rows.length+2,data:Array.isArray(b.data)?b.data:[]});await saveTable(env,name,{headers:t.headers,rows:rows.map(x=>x.data)});const sync=await dispatchMegaSync(env);return json({row_num:rows[rows.length-1].row_num,megaSync:sync},201);}
  if(p==="/api/admin/row"&&req.method==="PUT"){const b=await req.json(),t=await getTable(env,b.table),rows=toRows(t),hit=rows.find(x=>x.row_num===Number(b.row_num));if(!hit)return err("Row not found",404);hit.data=Array.isArray(b.data)?b.data:[];await saveTable(env,b.table,{headers:t.headers,rows:rows.map(x=>x.data)});const sync=await dispatchMegaSync(env);return json({ok:true,megaSync:sync});}
  if(p==="/api/admin/row"&&req.method==="DELETE"){
   const b=await req.json(),name=String(b.table||""),t=await getTable(env,name),rows=toRows(t),index=rows.findIndex(x=>x.row_num===Number(b.row_num));
   if(index<0)return err("Row not found",404);
   let removedHandle="";
   if(name.toLowerCase()==="credentials"){
    const hi=t.headers.findIndex(x=>String(x).trim().toLowerCase()==="bsky_handle");
    removedHandle=String(hi>=0?rows[index].data[hi]||"":"").trim().replace(/^@/,"").toLowerCase();
   }
   rows.splice(index,1);
   await saveTable(env,name,{headers:t.headers,rows:rows.map(x=>x.data)});
   const cleaned={Report:0,PostAnalytics:0};
   if(removedHandle){
    for(const tableName of ["Report","PostAnalytics"]){
     const rt=await getTable(env,tableName),ri=rt.headers.findIndex(x=>String(x).trim().toLowerCase()==="handle");
     if(ri<0)continue;
     const kept=rt.rows.filter(row=>String(row[ri]||"").trim().replace(/^@/,"").toLowerCase()!==removedHandle);
     cleaned[tableName]=rt.rows.length-kept.length;
     if(cleaned[tableName])await saveTable(env,tableName,{headers:rt.headers,rows:kept});
    }
   }
   const sync=await dispatchMegaSync(env);
   return json({ok:true,deletedAccount:removedHandle||null,deletedReports:cleaned.Report,deletedPostAnalytics:cleaned.PostAnalytics,megaSync:sync});
  }
  if(p==="/api/admin/profiledata-set-fullname"&&req.method==="POST"){
   const body=await req.json(),target=String(body.handle||"").trim().replace(/^@/,"").toLowerCase(),fullname=String(body.fullname||"").trim();
   if(!target||!fullname)return err("Both handle and fullname are required");
   const norm=v=>String(v??"").trim().replace(/^@/,"").replace(/^https?:\/\/(?:www\.)?bsky\.app\/profile\//i,"").replace(/\/$/,"").toLowerCase().replace(/\.(?:bsky\.social|bsky\.app)$/i,"");
   const ct=await getTable(env,"Credentials"),pt=await getTable(env,"Profiledata");
   const ci=ct.headers.findIndex(h=>String(h).trim().toLowerCase()==="bsky_handle");
   if(ci<0)return err("Credentials must contain BSKY_HANDLE");
   let cfi=ct.headers.findIndex(h=>String(h).trim().toLowerCase()==="fullname");
   if(cfi<0){cfi=ct.headers.length;ct.headers.push("FULLNAME");}
   const accountRows=ct.rows.filter(r=>norm(r[ci])===target);
   if(!accountRows.length)return err("No Credentials row found for "+target,404);
   const pi=pt.headers.findIndex(h=>String(h).trim().toLowerCase()==="bsky_handle");
   let ai=pt.headers.findIndex(h=>String(h).trim().toLowerCase()==="assigned_to");
   let pfi=pt.headers.findIndex(h=>String(h).trim().toLowerCase()==="fullname");
   if(pi<0){pt.headers.push("BSKY_HANDLE");}
   if(ai<0){pt.headers.push("ASSIGNED_TO");}
   if(pfi<0){pfi=pt.headers.length;pt.headers.push("FULLNAME");}
   const handleIndex=pt.headers.findIndex(h=>String(h).trim().toLowerCase()==="bsky_handle");
   ai=pt.headers.findIndex(h=>String(h).trim().toLowerCase()==="assigned_to");
   let matchedProfiles=0;
   for(const row of accountRows)row[cfi]=fullname;
   for(const row of pt.rows)if(norm(row[handleIndex])===target||norm(row[ai])===target){row[pfi]=fullname;matchedProfiles++;}
   if(!matchedProfiles){const row=Array(pt.headers.length).fill("");row[handleIndex]=accountRows[0][ci];row[ai]=accountRows[0][ci];row[pfi]=fullname;pt.rows.push(row);matchedProfiles=1;}
   await saveTable(env,"Credentials",{headers:ct.headers,rows:ct.rows});
   await saveTable(env,"Profiledata",{headers:pt.headers,rows:pt.rows});
   const megaSync=await dispatchMegaSync(env);
   return json({ok:true,handle:accountRows[0][ci],fullname,credentialRowsUpdated:accountRows.length,profileRowsUpdated:matchedProfiles,megaSync});
  }
  // Per-account one-time provisioning is tracked in Credentials.PROFILE_SETUP_STATUS / PROFILE_SETUP_AT.
  if(p==="/api/admin/profiledata-sync"&&req.method==="POST"){
   const pt=await getTable(env,"Profiledata"),ct=await getTable(env,"Credentials");
   const ensure=(name)=>{let i=pt.headers.findIndex(x=>String(x).trim().toLowerCase()===name.toLowerCase());if(i<0){pt.headers.push(name);i=pt.headers.length-1;}return i;};
   const pidx={handle:ensure("BSKY_HANDLE"),image:ensure("IMAGE_FILENAME"),bio:ensure("BIO"),fullname:ensure("FULLNAME"),caption:ensure("CAPTION"),link:ensure("LINK_URL"),assigned:ensure("ASSIGNED_TO"),status:ensure("STATUS")};
   let credentialFullnameIndex=ct.headers.findIndex(x=>String(x).trim().toLowerCase()==="fullname");
   if(credentialFullnameIndex<0){credentialFullnameIndex=ct.headers.length;ct.headers.push("FULLNAME");}
   let credentialSetupStatusIndex=ct.headers.findIndex(x=>String(x).trim().toLowerCase()==="profile_setup_status");
   if(credentialSetupStatusIndex<0){credentialSetupStatusIndex=ct.headers.length;ct.headers.push("PROFILE_SETUP_STATUS");}
   let credentialSetupAtIndex=ct.headers.findIndex(x=>String(x).trim().toLowerCase()==="profile_setup_at");
   if(credentialSetupAtIndex<0){credentialSetupAtIndex=ct.headers.length;ct.headers.push("PROFILE_SETUP_AT");}
   const ch=ct.headers.map(x=>String(x).trim().toLowerCase()),cidx={handle:ch.indexOf("bsky_handle"),link:ch.indexOf("link_url"),fullname:credentialFullnameIndex,setupStatus:credentialSetupStatusIndex,setupAt:credentialSetupAtIndex};
   if(cidx.handle<0)return err("Credentials must contain BSKY_HANDLE");
   const norm=v=>String(v??"").trim().replace(/^@/,"").replace(/^https?:\/\/(?:www\.)?bsky\.app\/profile\//i,"").replace(/\/$/,"").toLowerCase();
   const accounts=new Map();for(const r of ct.rows){const raw=String(r[cidx.handle]??"").trim().replace(/^@/,"");const h=norm(raw);if(h)accounts.set(h,{handle:raw,link:"https://bsky.app/profile/"+raw,credentialRow:r});}
   // Match only by explicit BSKY_HANDLE, then ASSIGNED_TO. Never use image filenames for identity.
   const profileFor=new Map(),claimedRows=new Set();
   for(const r of pt.rows){const handle=norm(r[pidx.handle]);if(handle&&accounts.has(handle)&&!profileFor.has(handle)){profileFor.set(handle,r);claimedRows.add(r);}}
   for(const r of pt.rows){if(claimedRows.has(r))continue;const assigned=norm(r[pidx.assigned]);if(assigned&&accounts.has(assigned)&&!profileFor.has(assigned)){profileFor.set(assigned,r);claimedRows.add(r);}}
   // FULLNAME is always generated from BSKY_HANDLE; public display names and saved labels are never identity sources.
   let matched=0,existingRowsMatched=0,unmatchedAccounts=0,templatesAssigned=0,created=0,replaced=0,linkUpdated=0,rowsUpdated=0,credentialsNamesUpdated=0,namesResolved=0,namesFallback=0,alreadyComplete=0,legacyMarkedComplete=0;
   const setupNow=new Date().toISOString();
   for(const [h,a] of [...accounts].sort((left,right)=>Number(profileFor.has(left[0]))-Number(profileFor.has(right[0])))){
    let row=profileFor.get(h),rowChanged=false;
    if(row)existingRowsMatched++;else unmatchedAccounts++;
    const setupState=String(a.credentialRow?.[cidx.setupStatus]??"").trim().toLowerCase();
    // Completed accounts are immutable during routine sync. If their profile row was removed,
    // allow the account to be provisioned again rather than leaving it stranded.
    if(row&&["complete","completed","done"].includes(setupState)){alreadyComplete++;continue;}
    // One-time migration: rows created by the previous setup flow already have a generated
    // FULLNAME and assigned status. Mark them complete without rewriting their profile.
    const legacyProfileStatus=String(row?.[pidx.status]??"").trim().toLowerCase();
    const legacyCredentialName=String(a.credentialRow?.[cidx.fullname]??"").trim();
    if(row&&!setupState&&String(row[pidx.fullname]??"").trim()&&
       (legacyCredentialName||["assigned","complete","completed","template_used"].includes(legacyProfileStatus))){
     if(a.credentialRow){a.credentialRow[cidx.setupStatus]="complete";a.credentialRow[cidx.setupAt]=setupNow;}
     legacyMarkedComplete++;continue;
    }
    const hasData=r=>[r[pidx.image],r[pidx.bio],r[pidx.fullname],r[pidx.caption]].some(v=>String(v??"").trim());
    const takeTemplate=()=>{const template=pt.rows.find(r=>!norm(r[pidx.handle])&&!String(r[pidx.assigned]??"").trim()&&hasData(r));if(!template)return null;template[pidx.handle]=a.handle;template[pidx.assigned]=a.handle;template[pidx.status]="assigned";templatesAssigned++;return template;};
    if(row&&!hasData(row)){
     const template=takeTemplate();
     if(template&&template!==row){for(const col of [pidx.image,pidx.bio,pidx.fullname,pidx.caption])if(String(template[col]??"").trim())row[col]=template[col];template[pidx.handle]="";template[pidx.assigned]=a.handle;template[pidx.status]="template_used";rowChanged=true;}
    }
    if(!row){row=takeTemplate();if(!row){row=Array(pt.headers.length).fill("");pt.rows.push(row);created++;}row[pidx.handle]=a.handle;profileFor.set(h,row);rowChanged=true;}
    matched++;
    if(norm(row[pidx.handle])!==h){row[pidx.handle]=a.handle;rowChanged=true;}
    if(String(row[pidx.assigned]??"").trim()!==a.handle){row[pidx.assigned]=a.handle;rowChanged=true;}
    const hasProfileData=hasData(row);
    if(!String(row[pidx.status]??"").trim()||String(row[pidx.status]).toLowerCase()==="pending"){row[pidx.status]=hasProfileData?"assigned":"pending";rowChanged=true;}
    const canonicalLink=a.link;
    if(String(row[pidx.link]??"").trim()!==canonicalLink){row[pidx.link]=canonicalLink;linkUpdated++;rowChanged=true;}
    // Make a readable display label from the handle. This is generated, not a verified legal name.
    // Handle is the only identity source. Remove numeric suffixes before dictionary splitting.
    // Reuse the already bundled WordsNinja dictionary to avoid a second large runtime dependency.
    const rawHandle=String(a.handle||"").replace(/^@/,"").replace(/\.bsky\.social$/i,"").split(".")[0].replace(/[0-9]+/g,"").replace(/[^a-zA-Z' -]/g," ").trim();
    const splitHandleWords=input=>{
     const s=String(input??"").replace(/([a-z])([A-Z])/g,"$1 $2").replace(/[._-]+/g," ").trim();
     return s.split(/\s+/).flatMap(token=>{
      const w=token.toLowerCase();if(!/^[a-z]{7,}$/.test(w))return [token];
      const memo={};
      const segment=pos=>{if(pos===w.length)return [];if(Object.prototype.hasOwnProperty.call(memo,pos))return memo[pos];let best=null;for(const word of commonWords){if(w.startsWith(word,pos)){const tail=segment(pos+word.length);if(tail&&(!best||tail.length+1>best.length))best=[word,...tail];}}memo[pos]=best;return best;};
      const parts=segment(0);return parts&&parts.join("")===w?parts:[token];
     });
    };
    const splitName=displayNameSplitter.splitSentence(rawHandle,{camelCaseSplitter:true,capitalizeFirstLetter:true,joinWords:true}).trim();
    const cleanNameParts=value=>String(value||"").split(/\s+/).map(word=>word.replace(/^[^a-z]+|[^a-z]+$/gi,"")).filter(word=>/^[a-z]+$/i.test(word)).slice(0,2);
    let nameParts=cleanNameParts(splitName);
    if(nameParts.length<2)nameParts=splitHandleWords(rawHandle).flatMap(word=>cleanNameParts(word)).slice(0,2);
    const handleName=nameParts.map(word=>word.charAt(0).toUpperCase()+word.slice(1).toLowerCase()).join(" ")||rawHandle;
    namesFallback++;
    const savedCredentialName=String(a.credentialRow?.[cidx.fullname]??"").trim();
    if(a.credentialRow&&savedCredentialName!==handleName){a.credentialRow[cidx.fullname]=handleName;credentialsNamesUpdated++;}
    const oldFullName=String(row[pidx.fullname]??"").trim();
    // Extract a first name from common bio introductions, even if FULLNAME is blank.
    const sourceBio=String(row[pidx.bio]??"");
    const greetingMatch=sourceBio.match(/(?:hi|hello)\s*[,!]?\s*(?:i am|i['’]m)\s+([a-z][a-z'-]{1,30})/i)
      ||sourceBio.match(/(?:i am|i['’]m|my name is)\s+([a-z][a-z'-]{1,30})/i);
    const bioFirstName=greetingMatch?greetingMatch[1]:"";
    const replaceName=(source,name)=>{
     if(!name||name.toLowerCase()===handleName.toLowerCase())return source;
     let out=source,needle=name.toLowerCase(),at=out.toLowerCase().indexOf(needle);
     while(at>=0){
      const before=at?out[at-1]:"",after=out[at+name.length]||"";
      const leftOk=!/[a-z0-9]/i.test(before),rightOk=!/[a-z0-9]/i.test(after);
      if(leftOk&&rightOk){out=out.slice(0,at)+handleName+out.slice(at+name.length);at=out.toLowerCase().indexOf(needle,at+handleName.length);}
      else at=out.toLowerCase().indexOf(needle,at+name.length);
     }
     return out;
    };
    const replaceText=value=>{let s=String(value??""),before=s;
     s=replaceName(s,oldFullName);s=replaceName(s,bioFirstName);
     s=s.replace(/@[a-z0-9][a-z0-9._-]*/gi,"@"+a.handle)
      .replace(/\{\{?(?:username|bsky_username|bsky_handle|handle|name|full_name|fullname|display_name)\}\}?/gi,handleName);
     s=s.replace(/(?:https?:\/\/|www\.)[^\s<>"']+|(?<![@a-z0-9.-])(?:[a-z0-9](?:[a-z0-9-]*[a-z0-9])?\.)+[a-z]{2,}(?:\/[^\s<>"']*)?/gi,canonicalLink);
     s=s.replace(/\{\{?(?:link|url|link_url)\}\}?|\[(?:link|url|link_url)\]|\bLINK_URL\b/gi,canonicalLink);
     if(s!==before){replaced++;rowChanged=true;}return s;};
    row[pidx.bio]=replaceText(row[pidx.bio]);row[pidx.caption]=replaceText(row[pidx.caption]);
     if(String(row[pidx.fullname]??"").trim()!==handleName){row[pidx.fullname]=handleName;rowChanged=true;}
    if(!String(row[pidx.caption]??"").trim()&&String(row[pidx.bio]??"").trim()){row[pidx.caption]=row[pidx.bio];rowChanged=true;}
    if(rowChanged)rowsUpdated++;
    if(a.credentialRow){a.credentialRow[cidx.setupStatus]="complete";if(!String(a.credentialRow[cidx.setupAt]??"").trim())a.credentialRow[cidx.setupAt]=setupNow;}
   }
   const unusedTemplates=pt.rows.filter(r=>!norm(r[pidx.handle])&&!String(r[pidx.assigned]??"").trim()&&[r[pidx.image],r[pidx.bio],r[pidx.fullname],r[pidx.caption]].some(v=>String(v??"").trim())).length;
   await saveTable(env,"Profiledata",{headers:pt.headers,rows:pt.rows});
   await saveTable(env,"Credentials",{headers:ct.headers,rows:ct.rows});
   const sync=await dispatchMegaSync(env);
   return json({ok:true,matched,existingRowsMatched,unmatchedAccounts,alreadyComplete,legacyMarkedComplete,templatesAssigned,createdProfiles:created,placeholderFieldsUpdated:replaced,linksUpdated:linkUpdated,rowsUpdated,credentialsNamesUpdated,namesResolved,namesFallback,unusedTemplates,megaSync:sync});
  }
  if(p==="/api/admin/bulk-delete-profiledata"&&req.method==="POST"){
   const b=await req.json(),requested=Array.isArray(b.row_nums)?b.row_nums.map(Number).filter(Number.isFinite):[];
   if(!requested.length)return err("Select at least one profile row");if(requested.length>1000)return err("Bulk removal is limited to 1,000 profile rows per request");
   const t=await getTable(env,"Profiledata"),rows=toRows(t),selected=new Set(requested),kept=rows.filter(x=>!selected.has(Number(x.row_num))),deleted=rows.length-kept.length;
   if(!deleted)return err("No selected profile rows were found",404);
   await saveTable(env,"Profiledata",{headers:t.headers,rows:kept.map(x=>x.data)});const sync=await dispatchMegaSync(env);
   return json({ok:true,deletedProfiles:deleted,megaSync:sync});
  }
  if(p==="/api/admin/replace-table"&&req.method==="POST"){const b=await req.json();if(!b.table||!Array.isArray(b.rows))return err("Invalid replacement table");const t=await getTable(env,b.table);await saveTable(env,b.table,{headers:t.headers,rows:b.rows});const sync=await dispatchMegaSync(env);return json({rows:b.rows.length,megaSync:sync});}
  if(p==="/api/admin/export"&&req.method==="GET"){const tables=await allTables(env),tableVersions=await getDirty(env);return json({schemaVersion:1,tables,tableVersions,exportedAt:new Date().toISOString(),storage:env.TABLES?"durable-objects-sqlite":"cloudflare-kv"});}
  if(p==="/api/admin/mark-synced"&&req.method==="POST"){
   const b=await req.json(),versions=b?.tableVersions&&typeof b.tableVersions==="object"?b.tableVersions:{};
   let cleared=0;const notCleared=[];
   // Acknowledge only the exact table versions supplied by the runner.
   // Do not call getDirty() here: it reads every table snapshot and can fail
   // on an unrelated large/temporarily unavailable Durable Object.
   for(const [n,v] of Object.entries(versions)){
    if(!n||!v)continue;
    if(env.TABLES){
     let fallback=null;
     if(env.SETTINGS)try{fallback=await env.SETTINGS.get(fallbackKeyFor(n),"json");}catch{}
     if(fallback?.source==="kv-overflow"&&fallback?.dirtyVersion===v&&env.SETTINGS){
      let promoted=false;
      try{await putDoTable(env,n,fallback,null);promoted=true;}catch{}
      if(promoted){
       try{await env.SETTINGS.delete(fallbackKeyFor(n));}catch{}
       cleared++;
      }else{
       const clean={...fallback,dirtyVersion:null,updatedAt:new Date().toISOString()};
       try{await env.SETTINGS.put(fallbackKeyFor(n),JSON.stringify(clean));cleared++;}
       catch(e){notCleared.push({table:n,reason:String(e?.message||e)});}
      }
     }else{
      try{
       const result=await doTableRequest(env,n,"/mark-synced","POST",{version:v});
       if(result.cleared)cleared++;else notCleared.push({table:n,reason:"Version changed or was already acknowledged"});
      }catch(e){notCleared.push({table:n,reason:String(e?.message||e)});}
     }
    }else if(env.SETTINGS){
     try{
      const current=await env.SETTINGS.get(dirtyKeyFor(n));
      if(current===v){await env.SETTINGS.delete(dirtyKeyFor(n));cleared++;}
      else notCleared.push({table:n,reason:"Version changed or was already acknowledged"});
     }catch(e){notCleared.push({table:n,reason:String(e?.message||e)});}
    }else notCleared.push({table:n,reason:"No storage binding is configured"});
   }
   // Keep the legacy response field for existing GitHub Actions clients/tests.
   // Since this handler only checks submitted versions, remaining is the count
   // of submitted dirty versions that could not be acknowledged.
   return json({ok:true,cleared,remaining:notCleared.length,notCleared});
  }
  if((p==="/api/admin/sync"||p==="/api/admin/import")&&req.method==="POST"){
   const b=await req.json();if(!b?.tables||typeof b.tables!=="object")return err("Invalid database export");
   const entries=Object.entries(b.tables);for(const [n,t] of entries){if(!Array.isArray(t.headers)||!Array.isArray(t.rows))return err("Invalid table "+n);const bytes=new TextEncoder().encode(JSON.stringify(t)).byteLength;if(bytes>100*1024*1024)return err("Table "+n+" exceeds the 100 MiB Durable Object request limit",413);}
   const dirty=await getDirty(env),skipped=[];const writable=entries.filter(([n])=>{if(dirty[n]){skipped.push(n);return false;}return true;});
   const previous=await getNames(env),names=[...new Set([...entries.map(([n])=>n),...previous.filter(n=>dirty[n])])];
   if(env.TABLES){
    const counts=Object.fromEntries(writable.map(([n,t])=>[n,t.rows.length]));
    const newNames=entries.map(([n])=>n).filter(n=>!previous.some(x=>String(x).toLowerCase()===String(n).toLowerCase()));
    try{await updateDoRegistry(env,names,counts);}
    catch(registryError){
     if(newNames.length){
      if(!env.SETTINGS)throw registryError;
      const meta=await env.SETTINGS.get(META_KEY,"json").catch(()=>({tables:[]}));
      const merged=[...new Set([...(Array.isArray(meta?.tables)?meta.tables:[]),...newNames])];
      await env.SETTINGS.put(META_KEY,JSON.stringify({version:1,tables:merged,updatedAt:new Date().toISOString(),source:"MEGA JSON overflow registry"}));
     }
    }
    const fallbackTables=[];
    for(const [n,t] of writable){
     try{
      await putDoTable(env,n,t,null);
      if(env.SETTINGS)try{await env.SETTINGS.delete(fallbackKeyFor(n));}catch{}
     }catch(doError){
      if(!env.SETTINGS)throw doError;
      const fallback={headers:t.headers,rows:t.rows,dirtyVersion:null,updatedAt:new Date().toISOString(),source:"kv-overflow"};
      const fallbackBytes=new TextEncoder().encode(JSON.stringify(fallback)).byteLength;
      if(fallbackBytes>25*1024*1024)throw Error("Durable Object sync failed and KV overflow copy exceeds 25 MiB for "+n+": "+doError.message);
      await env.SETTINGS.put(fallbackKeyFor(n),JSON.stringify(fallback));
      fallbackTables.push(n);
     }
    }
    return json({ok:true,mode:"sqlite-snapshot",tables:names.length,rows:entries.reduce((s,[,t])=>s+t.rows.length,0),skippedDirtyTables:skipped,fallbackTables,storage:fallbackTables.length?"durable-objects-sqlite+kv-overflow":"durable-objects-sqlite"});
   }
   await Promise.all(writable.map(([n,t])=>env.SETTINGS.put(keyFor(n),JSON.stringify({headers:t.headers,rows:t.rows}))));
   await env.SETTINGS.put(META_KEY,JSON.stringify({version:1,tables:names,updatedAt:new Date().toISOString(),source:"MEGA JSON"}));
   return json({ok:true,mode:"kv-snapshot",tables:names.length,rows:entries.reduce((s,[,t])=>s+t.rows.length,0),skippedDirtyTables:skipped,storage:"cloudflare-kv"});
  }
  return err("Not found",404);
 }catch(e){
  const message=String(e?.message||"Internal error");
  const quota=/quota|limit exceeded|daily limit|too many requests|SQLITE_FULL|maximum.*(?:limit|quota)|exceeded.*(?:limit|quota)|\b429\b/i.test(message);
  return err(quota?"Cloudflare primary storage has rejected this operation because a Free-plan usage or storage limit was reached. The change was not confirmed as saved; the canonical MEGA database was not modified by this request. Try again after the UTC daily reset or free storage space.":message,quota?429:500);
 }
}};
