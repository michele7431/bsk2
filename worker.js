const CORS={"Access-Control-Allow-Origin":"*","Access-Control-Allow-Methods":"GET,POST,PUT,DELETE,OPTIONS","Access-Control-Allow-Headers":"Content-Type,Authorization,X-API-Key"};
const json=(d,s=200)=>new Response(JSON.stringify(d),{status:s,headers:{...CORS,"Content-Type":"application/json; charset=utf-8"}});
const err=(m,s=400)=>json({error:m},s);
function authorized(req,env){const got=req.headers.get("X-API-Key")||(req.headers.get("Authorization")||"").replace(/^Bearer\s+/i,"");return !!env.POSTER_API_KEY&&got===env.POSTER_API_KEY;}
function parseRange(range){
 const m=String(range||"").match(/^\s*(?:'((?:[^']|'')+)'|([^!]+))!([^!]+)\s*$/);if(!m)throw Error("Unsupported A1 range: "+range);
 const table=(m[1]||m[2]).replace(/''/g,"'").trim(),parts=m[3].replace(/\$/g,"").split(":");
 const cn=s=>{let n=0;for(const c of s.toUpperCase())n=n*26+c.charCodeAt(0)-64;return n;};
 const co=s=>{const z=s.match(/^([A-Za-z]*)(\d*)$/);if(!z)throw Error("Bad A1 coordinate");return {c:z[1]?cn(z[1]):null,r:z[2]?Number(z[2]):null};};
 const a=co(parts[0]),b=co(parts[1]||parts[0]);return {table,c1:a.c||1,r1:a.r||1,c2:b.c,r2:b.r};
}
async function ensureTable(db,n){await db.prepare("INSERT OR IGNORE INTO poster_tables(table_name,headers,updated_at) VALUES(?,?,datetime('now'))").bind(n,"[]").run();}
async function getTable(db,n){
 const m=await db.prepare("SELECT headers FROM poster_tables WHERE table_name=?").bind(n).first();if(!m)return {headers:[],rows:[]};
 const r=await db.prepare("SELECT row_num,row_json FROM poster_rows WHERE table_name=? ORDER BY row_num").bind(n).all();
 return {headers:JSON.parse(m.headers||"[]"),rows:(r.results||[]).map(x=>({row_num:x.row_num,data:JSON.parse(x.row_json||"[]")}))};
}
async function overlaySettingValues(table,env){
 if(!env.SETTINGS||String(table?.headers?.[0]||"").toLowerCase()!=="key")return table;
 const valueIndex=table.headers.findIndex(x=>String(x).trim().toLowerCase()==="value");
 if(valueIndex<0)return table;
 await Promise.all((table.rows||[]).map(async row=>{const value=await env.SETTINGS.get("row:"+row.row_num);if(value!==null){while(row.data.length<=valueIndex)row.data.push("");row.data[valueIndex]=value;}}));
 return table;
}
async function writeRange(db,range,values,append=false){
 const p=parseRange(range);await ensureTable(db,p.table);const t=await getTable(db,p.table),stmts=[];
 if(append){let next=t.rows.reduce((m,x)=>Math.max(m,x.row_num),1)+1;for(const row of values||[])stmts.push(db.prepare("INSERT INTO poster_rows(table_name,row_num,row_json) VALUES(?,?,?) ON CONFLICT(table_name,row_num) DO UPDATE SET row_json=excluded.row_json").bind(p.table,next++,JSON.stringify(row)));}
 else for(let ri=0;ri<(values||[]).length;ri++){const rn=p.r1+ri,input=values[ri]||[];if(rn===1){const h=[...t.headers];for(let ci=0;ci<input.length;ci++)h[p.c1-1+ci]=input[ci];if(JSON.stringify(h)!==JSON.stringify(t.headers))stmts.push(db.prepare("UPDATE poster_tables SET headers=?,updated_at=datetime('now') WHERE table_name=?").bind(JSON.stringify(h),p.table));}else{const old=t.rows.find(x=>x.row_num===rn),row=old?[...old.data]:[];for(let ci=0;ci<input.length;ci++)row[p.c1-1+ci]=input[ci];if(!old||JSON.stringify(row)!==JSON.stringify(old.data))stmts.push(db.prepare("INSERT INTO poster_rows(table_name,row_num,row_json) VALUES(?,?,?) ON CONFLICT(table_name,row_num) DO UPDATE SET row_json=excluded.row_json").bind(p.table,rn,JSON.stringify(row)));}}
 for(let i=0;i<stmts.length;i+=90)await db.batch(stmts.slice(i,i+90));return {updatedRows:(values||[]).length};
}
async function readRange(db,range){
 const p=parseRange(range),t=await getTable(db,p.table),out=[];
 if(p.r1<=1){const h=t.headers.slice(p.c1-1,p.c2||t.headers.length);while(h.length&&(h[h.length-1]===""||h[h.length-1]==null))h.pop();if(h.length)out.push(h);}
 for(const x of t.rows){if(x.row_num<Math.max(2,p.r1)||(p.r2&&x.row_num>p.r2))continue;const v=x.data.slice(p.c1-1,p.c2||x.data.length);while(v.length&&(v[v.length-1]===""||v[v.length-1]==null))v.pop();if(v.length)out.push(v);}
 return out;
}
export default {async fetch(req,env){
 if(req.method==="OPTIONS")return new Response(null,{headers:CORS});
 const u=new URL(req.url),p=u.pathname;
 if(p==="/api/health")return json({ok:true,service:"bluesky-poster-api",database:"d1"});
 if(p==="/"||p==="/dashboard"){return env.ASSETS?env.ASSETS.fetch(new Request(new URL("/index.html",req.url))):new Response("Dashboard assets not configured",{status:503});}
 if(!p.startsWith("/api/"))return err("Not found",404);
 if(!authorized(req,env))return err("Unauthorized",401);
 const db=env.DB;
 try{
  if(p==="/api/sheets/values:batchGet"&&req.method==="POST"){const b=await req.json(),a=[];for(const r of b.ranges||[])a.push({range:r,values:await readRange(db,r)});return json({valueRanges:a});}
  if(p==="/api/sheets/values:get"&&req.method==="GET"){const r=u.searchParams.get("range");return json({range:r,values:await readRange(db,r)});}
  if(p==="/api/sheets/values:update"&&req.method==="POST"){const b=await req.json();return json(await writeRange(db,b.range,b.values));}
  if(p==="/api/sheets/values:batchUpdate"&&req.method==="POST"){const b=await req.json();let n=0;for(const x of b.data||[])n+=(await writeRange(db,x.range,x.values)).updatedRows;return json({totalUpdatedRows:n});}
  if(p==="/api/sheets/values:append"&&req.method==="POST"){const b=await req.json();return json(await writeRange(db,b.range,b.values,true));}
  if(p==="/api/sheets/spreadsheets:get"&&req.method==="GET"){const x=await db.prepare("SELECT table_name FROM poster_tables ORDER BY table_name").all();return json({sheets:(x.results||[]).map((t,i)=>({properties:{sheetId:i+1,title:t.table_name,gridProperties:{rowCount:100000,columnCount:100}}}))});}
  if(p==="/api/sheets/spreadsheets:batchUpdate"&&req.method==="POST"){const b=await req.json();for(const x of b.requests||[])if(x.addSheet?.properties?.title)await ensureTable(db,x.addSheet.properties.title);return json({replies:[]});}
  if(p==="/api/admin/workflows"&&req.method==="GET"){const r=await fetch("https://api.github.com/repos/michele7431/bsk2/actions/runs?per_page=20",{headers:{"Accept":"application/vnd.github+json","User-Agent":"bluesky-poster-dashboard"}});if(!r.ok)return err("GitHub Actions API returned "+r.status,502);const x=await r.json();return json({workflow_runs:(x.workflow_runs||[]).map(w=>({id:w.id,name:w.name,path:w.path,head_branch:w.head_branch,created_at:w.created_at,status:w.status,conclusion:w.conclusion,html_url:w.html_url}))});}
  if(p==="/api/admin/summary"&&req.method==="GET"){const q=await db.prepare("SELECT table_name,(SELECT COUNT(*) FROM poster_rows r WHERE r.table_name=t.table_name) n FROM poster_tables t").all(),a=q.results||[],names=a.map(x=>x.table_name),rows=a.reduce((s,x)=>s+x.n,0);async function count(n,h){const name=names.find(x=>x.toLowerCase()===n);if(!name)return 0;const t=await getTable(db,name),i=t.headers.findIndex(x=>String(x).toLowerCase()===h);return t.rows.filter(x=>i>=0&&x.data[i]).length;}return json({tables:names.length,tableNames:names,rows,accounts:await count("credentials","bsky_handle"),posts:await count("postplan","file name")});}
  if(p==="/api/admin/table"&&req.method==="GET"){const n=u.searchParams.get("name");if(!n)return err("Missing table name");const t=await getTable(db,n);if(n.toLowerCase()==="settings")await overlaySettingValues(t,env);return json({headers:t.headers,rows:t.rows});}
  if(p==="/api/admin/setting"&&req.method==="POST"){
   if(!env.SETTINGS)return err("Settings KV binding is not configured",503);
   if(!env.GITHUB_TOKEN)return err("GitHub token is not configured on the Worker",503);
   const b=await req.json(),rowNum=Number(b.row_num),value=String(b.value??""),key=String(b.key??"").trim();
   if(!Number.isInteger(rowNum)||rowNum<2||!key)return err("Invalid setting row or key");
   const settings=await getTable(db,"Settings"),row=settings.rows.find(x=>x.row_num===rowNum);
   if(!row||String(row.data?.[0]??"").trim()!==key)return err("Setting row changed; refresh the dashboard and try again",409);
   const kvKey="row:"+rowNum,previous=await env.SETTINGS.get(kvKey);
   await env.SETTINGS.put(kvKey,value);
   try{
    const response=await fetch("https://api.github.com/repos/michele7431/bsk2/actions/workflows/dashboard-settings.yml/dispatches",{method:"POST",headers:{"Accept":"application/vnd.github+json","Authorization":"Bearer "+env.GITHUB_TOKEN,"X-GitHub-Api-Version":"2022-11-28","Content-Type":"application/json","User-Agent":"bluesky-poster-dashboard"},body:JSON.stringify({ref:"main",inputs:{row_num:String(rowNum),setting_key:key,value}})});
    if(!response.ok)throw Error("GitHub Actions dispatch failed ("+response.status+"): "+(await response.text()).slice(0,300));
   }catch(e){if(previous===null)await env.SETTINGS.delete(kvKey);else await env.SETTINGS.put(kvKey,previous);throw e;}
   return json({ok:true,queued:true,row_num:rowNum,value});
  }
  if(p==="/api/admin/bulk"&&req.method==="POST"){
   const b=await req.json(),name=String(b.table||""),incoming=Array.isArray(b.rows)?b.rows:[],mode=["skip","update","add"].includes(b.duplicateMode)?b.duplicateMode:"skip";
   if(!name||!incoming.length)return err("Choose a table and provide at least one row");
   const t=await getTable(db,name),keyName=String(b.key||""),ki=t.headers.findIndex(h=>String(h).trim().toLowerCase()===keyName.toLowerCase());
   if(ki<0)return err("Duplicate-check column not found: "+keyName);
   const norm=v=>String(v??"").trim().replace(/^@/,"").toLowerCase(),existing=new Map();
   for(const r of t.rows){const k=norm(r.data[ki]);if(k&&!existing.has(k))existing.set(k,r);}
   let next=t.rows.reduce((m,x)=>Math.max(m,x.row_num),1)+1,added=0,updated=0,skipped=0,stmts=[];
   for(const raw of incoming){const row=Array.from({length:t.headers.length},(_,i)=>raw[i]??""),k=norm(row[ki]);if(!k){skipped++;continue;}
    const hit=existing.get(k);
    if(hit&&mode==="skip"){skipped++;continue;}
    if(hit&&mode==="update"){const merged=[...hit.data];for(let i=0;i<row.length;i++)if(i!==ki&&row[i]!==""&&row[i]!==null&&row[i]!==undefined)merged[i]=row[i];stmts.push(db.prepare("UPDATE poster_rows SET row_json=? WHERE table_name=? AND row_num=?").bind(JSON.stringify(merged),name,hit.row_num));hit.data=merged;updated++;continue;}
    stmts.push(db.prepare("INSERT INTO poster_rows(table_name,row_num,row_json) VALUES(?,?,?)").bind(name,next++,JSON.stringify(row)));added++;if(!hit)existing.set(k,{data:row,row_num:next-1});
   }
   for(let i=0;i<stmts.length;i+=90)await db.batch(stmts.slice(i,i+90));
   return json({added,updated,skipped,total:incoming.length});
  }
  if(p==="/api/admin/row"&&req.method==="POST"){const b=await req.json();await ensureTable(db,b.table);const t=await getTable(db,b.table),n=t.rows.reduce((m,x)=>Math.max(m,x.row_num),1)+1;await db.prepare("INSERT INTO poster_rows(table_name,row_num,row_json) VALUES(?,?,?)").bind(b.table,n,JSON.stringify(b.data||[])).run();return json({row_num:n},201);}
  if(p==="/api/admin/row"&&req.method==="PUT"){const b=await req.json();await db.prepare("UPDATE poster_rows SET row_json=? WHERE table_name=? AND row_num=?").bind(JSON.stringify(b.data||[]),b.table,b.row_num).run();return json({ok:true});}
  if(p==="/api/admin/row"&&req.method==="DELETE"){const b=await req.json();await db.prepare("DELETE FROM poster_rows WHERE table_name=? AND row_num=?").bind(b.table,b.row_num).run();return json({ok:true});}
  if(p==="/api/admin/replace-table"&&req.method==="POST"){const b=await req.json();await ensureTable(db,b.table);await db.prepare("DELETE FROM poster_rows WHERE table_name=?").bind(b.table).run();const a=(b.rows||[]).map((x,i)=>db.prepare("INSERT INTO poster_rows(table_name,row_num,row_json) VALUES(?,?,?)").bind(b.table,i+2,JSON.stringify(x)));for(let i=0;i<a.length;i+=90)await db.batch(a.slice(i,i+90));return json({rows:a.length});}
  if(p==="/api/admin/export"&&req.method==="GET"){const q=await db.prepare("SELECT table_name FROM poster_tables ORDER BY table_name").all(),tables={};for(const x of q.results||[]){const t=await getTable(db,x.table_name);tables[x.table_name]={headers:t.headers,rows:t.rows.map(r=>r.data)};}return json({schemaVersion:1,tables,exportedAt:new Date().toISOString()});}
  if(p==="/api/admin/sync"&&req.method==="POST"){
   const b=await req.json();if(!b?.tables||typeof b.tables!=="object")return err("Invalid database export");
   let inserted=0,updated=0,deleted=0,unchanged=0,headerUpdates=0;
   for(const [n,t] of Object.entries(b.tables)){
    if(!Array.isArray(t.headers)||!Array.isArray(t.rows))return err("Invalid table "+n);
    await ensureTable(db,n);
    const meta=await db.prepare("SELECT headers FROM poster_tables WHERE table_name=?").bind(n).first();
    const incomingHeaders=JSON.stringify(t.headers);
    if((meta?.headers||"[]")!==incomingHeaders){await db.prepare("UPDATE poster_tables SET headers=?,updated_at=datetime('now') WHERE table_name=?").bind(incomingHeaders,n).run();headerUpdates++;}
    const current=await db.prepare("SELECT row_num,row_json FROM poster_rows WHERE table_name=? ORDER BY row_num").bind(n).all();
    const byRow=new Map((current.results||[]).map(x=>[x.row_num,x.row_json]));
    const stmts=[];
    for(let i=0;i<t.rows.length;i++){
     const rowNum=i+2,rowJson=JSON.stringify(t.rows[i]),old=byRow.get(rowNum);
     if(old===undefined){stmts.push(db.prepare("INSERT INTO poster_rows(table_name,row_num,row_json) VALUES(?,?,?)").bind(n,rowNum,rowJson));inserted++;}
     else {let same=false;try{same=JSON.stringify(JSON.parse(old))===rowJson;}catch{}if(same)unchanged++;else{stmts.push(db.prepare("UPDATE poster_rows SET row_json=? WHERE table_name=? AND row_num=?").bind(rowJson,n,rowNum));updated++;}}
    }
    const lastRow=t.rows.length+1;
    if((current.results||[]).some(x=>x.row_num>lastRow)){stmts.push(db.prepare("DELETE FROM poster_rows WHERE table_name=? AND row_num>?").bind(n,lastRow));deleted+=(current.results||[]).filter(x=>x.row_num>lastRow).length;}
    for(let i=0;i<stmts.length;i+=90)await db.batch(stmts.slice(i,i+90));
   }
   return json({ok:true,mode:"incremental",inserted,updated,deleted,unchanged,headerUpdates});
  }
  if(p==="/api/admin/import"&&req.method==="POST"){const b=await req.json();if(!b?.tables||typeof b.tables!=="object")return err("Invalid database export");for(const [n,t] of Object.entries(b.tables)){if(!Array.isArray(t.headers)||!Array.isArray(t.rows))return err("Invalid table "+n);await ensureTable(db,n);await db.prepare("UPDATE poster_tables SET headers=?,updated_at=datetime('now') WHERE table_name=?").bind(JSON.stringify(t.headers),n).run();await db.prepare("DELETE FROM poster_rows WHERE table_name=?").bind(n).run();const a=t.rows.map((x,i)=>db.prepare("INSERT INTO poster_rows(table_name,row_num,row_json) VALUES(?,?,?)").bind(n,i+2,JSON.stringify(x)));for(let i=0;i<a.length;i+=90)await db.batch(a.slice(i,i+90));}return json({ok:true,importedTables:Object.keys(b.tables).length});}
  return err("Not found",404);
 }catch(e){return err(e?.message||"Internal error",500);}
}};