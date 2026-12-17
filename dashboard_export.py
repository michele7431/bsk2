#!/usr/bin/env python3
"""Export Report and PostAnalytics from database.json to dashboard-data.json."""
import json, os
from datetime import datetime, timezone
from pathlib import Path
from mega_storage import DB_PATH

def table_rows(db, name):
    t=next((v for k,v in db.get('tables',{}).items() if k.strip().lower()==name.lower()), None)
    if not t: return []
    headers=t.get('headers',[]); out=[]
    for row in t.get('rows',[]):
        if not any(str(x).strip() for x in row): continue
        out.append({h:(row[i] if i<len(row) else '') for i,h in enumerate(headers) if h})
    return out

def num(v):
    try: return int(float(v or 0))
    except (ValueError,TypeError): return 0

def main():
    db=json.loads(DB_PATH.read_text(encoding='utf-8')) if DB_PATH.exists() else {'tables':{}}
    reports=table_rows(db,'Report'); raw=table_rows(db,'PostAnalytics')
    latest={}
    for r in raw:
        uri=str(r.get('Post URI','')).strip()
        if not uri: continue
        stamp=str(r.get('Snapshot UTC',''))
        if uri not in latest or stamp>=str(latest[uri].get('Snapshot UTC','')): latest[uri]=r
    credential_rows=[]
    for i, r in enumerate(table_rows(db,'Credentials'), start=1):
        handle=str(r.get('BSKY_HANDLE','')).strip().lstrip('@')
        if handle:
            credential_rows.append({'row':i,'handle':handle,'status':str(r.get('ACCOUNT_STATUS','')).strip() or 'Unmarked'})
    accounts={}
    for r in reports:
        h=str(r.get('Handle','')).lstrip('@')
        if not h: continue
        accounts[h.lower()]={'timestamp':r.get('Timestamp (UTC)',''),'handle':h,'followers':num(r.get('Followers')),'gained':num(r.get('Gained')),'topPost':r.get('Top Post',''),'engagement':num(r.get('Engagement')),'status':r.get('Status','')}
    posts=[]
    for r in latest.values():
        h=str(r.get('Handle','')).lstrip('@'); a=accounts.get(h.lower(),{})
        posts.append({'snapshotAt':r.get('Snapshot UTC',''),'handle':h,'followers':num(r.get('Followers at snapshot')),'uri':r.get('Post URI',''),'url':r.get('Post URL',''),'createdAt':r.get('Post created UTC',''),'caption':r.get('Full caption',''),'hashtags':r.get('Hashtags',''),'likes':num(r.get('Likes')),'replies':num(r.get('Replies')),'reposts':num(r.get('Reposts')),'quotes':num(r.get('Quotes')),'engagement':num(r.get('Engagement')),'saves':None,'followerGained':num(a.get('gained'))})
    previous_path=Path(os.environ.get('PREVIOUS_DASHBOARD_JSON','dashboard-data.previous.json'))
    try: previous=json.loads(previous_path.read_text(encoding='utf-8')) if previous_path.exists() else {}
    except Exception: previous={}
    batches=list(previous.get('batchHistory',[])); run_id=os.getenv('GITHUB_RUN_ID','')
    if run_id:
        batches=[b for b in batches if str(b.get('runId'))!=run_id]
        batches.append({'runId':run_id,'runNumber':os.getenv('GITHUB_RUN_NUMBER',''),'workflow':os.getenv('GITHUB_WORKFLOW','Bluesky Poster Mega JSON'),'repository':os.getenv('GITHUB_REPOSITORY',''),'sha':os.getenv('GITHUB_SHA',''),'updatedAt':datetime.now(timezone.utc).isoformat(),'status':'completed','url':f"https://github.com/{os.getenv('GITHUB_REPOSITORY','')}/actions/runs/{run_id}" if os.getenv('GITHUB_REPOSITORY') else ''})
    payload={'schemaVersion':1,'generatedAt':datetime.now(timezone.utc).isoformat(),'source':'Mega JSON database','limitations':{'saves':'Bluesky public author-feed metrics do not expose bookmark/save counts.'},'accounts':sorted(accounts.values(),key=lambda x:x['handle'].lower()),'credentialRows':credential_rows,'accountHistory':reports,'posts':sorted(posts,key=lambda x:x['engagement'],reverse=True),'postSnapshots':raw,'batchHistory':sorted(batches,key=lambda x:x.get('updatedAt',''),reverse=True)[:200]}
    out=Path(os.getenv('DASHBOARD_OUTPUT','dashboard-data.json')); out.write_text(json.dumps(payload,ensure_ascii=False,indent=2),encoding='utf-8')
    print(f"Dashboard data exported: {out} | accounts={len(payload['accounts'])} posts={len(posts)} snapshots={len(raw)}")
if __name__=='__main__': main()
