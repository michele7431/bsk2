#!/usr/bin/env python3
"""Single-runner MEGA posting coordinator with durable per-account checkpoints."""
from __future__ import annotations
import json, os, random, subprocess, sys, tempfile, time
from datetime import datetime, timezone
from pathlib import Path

DB=Path(os.getenv("MEGA_DB_PATH","database.json"))
EXPORT=Path(os.getenv("DASHBOARD_OUTPUT","dashboard-data.json"))
REMOTE=os.environ["STATE_REMOTE"]
FOLDER=os.getenv("MEGA_FOLDER","BlueskyPoster")
RCLONE=os.environ.get("RCLONE_CONFIG_PATH","")
RUN_ID=os.getenv("GITHUB_RUN_ID","local") + (("-" + os.getenv("BATCH_ID","")) if os.getenv("PARALLEL_BATCH_MODE") == "1" else "")
REPO=os.getenv("GITHUB_REPOSITORY","michele7431/bsk2")
BRANCH=os.getenv("GITHUB_REF_NAME","main")
POSTER=os.getenv("POSTER_SCRIPT","bsky_poster_mega.py")
SESSIONS=Path(os.getenv("MEGA_SESSION_DIR","sessions"))

def now():
    return datetime.now(timezone.utc).isoformat()

def load():
    value=json.loads(DB.read_text(encoding="utf-8"))
    if not isinstance(value,dict) or not isinstance(value.get("tables"),dict):
        raise RuntimeError("database.json is invalid or not normalized; refusing to overwrite MEGA.")
    return value

def table(db,name,create=False):
    key=next((k for k in db["tables"] if k.strip().casefold()==name.casefold()),None)
    if key is None and create:
        db["tables"][name]={"headers":[],"rows":[]}; key=name
    return db["tables"].get(key) if key else None

def save_db(db):
    fd, tmp = tempfile.mkstemp(prefix=DB.name+".", suffix=".tmp", dir=str(DB.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(db, stream, ensure_ascii=False, indent=2)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(tmp, DB)
    finally:
        try: os.unlink(tmp)
        except FileNotFoundError: pass

def append_event(rowno, handle, result, message):
    db=load()
    t=table(db,"PostingEvents",True)
    wanted=["Run ID","Timestamp UTC","Credentials Row","Handle","Result","Message"]
    if not t.get("headers"): t["headers"]=wanted
    else:
        for h in wanted:
            if h not in t["headers"]: t["headers"].append(h)
    ix={str(h).casefold():i for i,h in enumerate(t["headers"])}
    row=[""]*len(t["headers"])
    values={"run id":RUN_ID,"timestamp utc":now(),"credentials row":rowno,
            "handle":handle,"result":result,"message":message}
    for k,v in values.items(): row[ix[k]]=v
    t.setdefault("rows",[]).append(row)
    if len(t["rows"])>5000: t["rows"]=t["rows"][-5000:]
    save_db(db)

def put_progress(status, total, completed, attempted, successful, skipped, failed,
                 current_row="", handle="", message=""):
    db=load()
    t=table(db,"PostingProgress",True)
    wanted=["Run ID","Status","Started UTC","Updated UTC","Total","Completed",
            "Attempted","Successful","Skipped","Failed","Current Row",
            "Current Handle","Message"]
    if not t.get("headers"): t["headers"]=wanted
    else:
        for h in wanted:
            if h not in t["headers"]: t["headers"].append(h)
    ix={str(h).casefold():i for i,h in enumerate(t["headers"])}
    row=next((r for r in t["rows"] if len(r)>ix["run id"] and str(r[ix["run id"]])==RUN_ID),None)
    if row is None:
        row=[""]*len(t["headers"]); t["rows"].append(row)
    while len(row)<len(t["headers"]): row.append("")
    values={"run id":RUN_ID,"status":status,"started utc":STARTED,"updated utc":now(),
            "total":total,"completed":completed,"attempted":attempted,"successful":successful,
            "skipped":skipped,"failed":failed,"current row":current_row,
            "current handle":handle,"message":message}
    for k,v in values.items(): row[ix[k]]=v
    save_db(db)

def rclone(*args):
    cmd=["rclone"]
    if RCLONE: cmd += ["--config",RCLONE]
    cmd += list(args)
    subprocess.run(cmd,check=True)

def sync_checkpoint(status):
    if os.getenv("PARALLEL_BATCH_MODE") == "1":
        # Each matrix worker writes only its isolated artifact. The merge job is
        # the sole writer to canonical MEGA and the shared dashboard feed.
        return
    env=os.environ.copy()
    env["MEGA_DB_PATH"]=str(DB)
    env["DASHBOARD_OUTPUT"]=str(EXPORT)
    env["GITHUB_RUN_STATUS"]=status
    subprocess.run([sys.executable,"dashboard_export.py"],env=env,check=True)
    # MEGA is canonical. Persist the DB, public dashboard snapshot and sessions
    # before publishing the dashboard checkpoint to the public read-only feed.
    rclone("copyto",str(DB),f"{REMOTE}:{FOLDER}/database.json")
    rclone("copyto",str(EXPORT),f"{REMOTE}:{FOLDER}/dashboard-data.json")
    SESSIONS.mkdir(parents=True,exist_ok=True)
    rclone("copy",str(SESSIONS),f"{REMOTE}:{FOLDER}/sessions")
    publish_dashboard()

def checkpoint(status,total,completed,attempted,successful,skipped,failed,
               current_row="",handle="",message=""):
    put_progress(status,total,completed,attempted,successful,skipped,failed,
                 current_row,handle,message)
    sync_checkpoint(status)

def checkpoint_current(message):
    db=load()
    t=table(db,"PostingProgress")
    if not t or not t.get("rows"): return
    ix={str(h).casefold():i for i,h in enumerate(t.get("headers",[]))}
    run_i=ix.get("run id")
    row=next((r for r in reversed(t["rows"])
              if run_i is not None and len(r)>run_i and str(r[run_i])==RUN_ID),None)
    if row is None: return
    while len(row)<len(t["headers"]): row.append("")
    for key,value in (("updated utc",now()),("message",message)):
        if key in ix: row[ix[key]]=value
    row_i=ix.get("current row"); handle_i=ix.get("current handle")
    current_row=row[row_i] if row_i is not None and row_i<len(row) else ""
    current_handle=row[handle_i] if handle_i is not None and handle_i<len(row) else ""
    save_db(db)
    append_event(current_row,current_handle,"post",message)
    status_i=ix.get("status")
    status=str(row[status_i]) if status_i is not None and status_i<len(row) else "running"
    sync_checkpoint(status)

def publish_dashboard():
    # The Vercel dashboard polls this public, credential-free JSON file.
    # Never publish database.json or encrypted sessions to GitHub.
    subprocess.run(["git","add","dashboard-data.json"],check=True)
    changed=subprocess.run(["git","diff","--cached","--quiet"]).returncode != 0
    if not changed: return
    subprocess.run(["git","config","user.name","github-actions[bot]"],check=True)
    subprocess.run(["git","config","user.email","41898282+github-actions[bot]@users.noreply.github.com"],check=True)
    subprocess.run(["git","commit","-m",f"Update live posting dashboard ({RUN_ID}) [skip ci]"],check=True)
    subprocess.run(["git","push","origin",f"HEAD:{BRANCH}"],check=True)

STARTED=now()
def main():
    if BRANCH != "main":
        raise SystemExit("Run this workflow from the main branch so the live dashboard feed is updated.")
    db=load()
    creds=table(db,"Credentials")
    if not creds or not creds.get("headers") or not creds.get("rows"):
        raise SystemExit("MEGA database has no Credentials rows; refusing to start.")
    headers=[str(x).strip().casefold() for x in creds["headers"]]
    if "bsky_handle" not in headers:
        raise SystemExit("Credentials has no BSKY_HANDLE column.")
    hi=headers.index("bsky_handle")
    si=headers.index("account_status") if "account_status" in headers else None
    rows=creds["rows"]
    first=max(1,int(os.getenv("START_ROW","11")))
    batch_count=max(1,int(os.getenv("BATCH_COUNT","19")))
    batch_size=max(1,min(10,int(os.getenv("BATCH_SIZE","10"))))
    last=min(len(rows),int(os.getenv("END_ROW", str(first+batch_count*batch_size-1))))
    if first>len(rows): raise SystemExit(f"start_row {first} exceeds Credentials rows {len(rows)}.")
    total=last-first+1
    interval_min=max(0,int(os.getenv("POST_INTERVAL_MIN","7")))
    interval_max=max(interval_min,int(os.getenv("POST_INTERVAL_MAX","15")))
    attempted=successful=skipped=failed=completed=0
    mode = "parallel isolated batch" if os.getenv("PARALLEL_BATCH_MODE") == "1" else "single MEGA-backed runner"
    print(f"{mode}: Credentials rows {first}-{last} ({total} rows).")
    checkpoint("starting",total,0,0,0,0,0,message="Database restored from MEGA; posting run initialized.")
    for rowno in range(first,last+1):
        db=load(); creds=table(db,"Credentials"); row=creds["rows"][rowno-1]
        headers=[str(x).strip().casefold() for x in creds["headers"]]
        hi=headers.index("bsky_handle")
        si=headers.index("account_status") if "account_status" in headers else None
        handle=str(row[hi] if hi<len(row) else "").strip()
        status=str(row[si] if si is not None and si<len(row) else "").strip().casefold()
        if not handle or any(x in status for x in ("banned","suspended","taken down","auth failed","disabled","paused","duplicate handle row")):
            skipped+=1; completed+=1
            reason="missing handle" if not handle else f"account status: {status}"
            print(f"SKIP Credentials row {rowno}: {reason}")
            append_event(rowno,handle,"skipped",reason)
            checkpoint("running",total,completed,attempted,successful,skipped,failed,
                       rowno,handle,reason)
            continue
        if attempted and interval_max:
            delay=random.randint(interval_min,interval_max)
            print(f"Waiting {delay}s before @{handle}")
            time.sleep(delay)
        print(f"Processing Credentials row {rowno}: @{handle}")
        checkpoint("running",total,completed,attempted,successful,skipped,failed,
                   rowno,handle,f"Starting @{handle}")
        env=os.environ.copy(); env["ACCOUNT_ROW"]=str(rowno)
        result=subprocess.run([sys.executable,"-u",POSTER,"--once"],env=env)
        attempted+=1; completed+=1
        if result.returncode==0:
            successful+=1; message=f"Completed @{handle}"; event_result="completed"
        else:
            failed+=1; message=f"Poster returned exit code {result.returncode} for @{handle}; database checkpoint retained."
            event_result="failed"
            print("WARNING:",message)
        append_event(rowno,handle,event_result,message)
        # Re-read after child process: the poster has already atomically saved
        # all row-level status, post, report, and analytics changes.
        checkpoint("running",total,completed,attempted,successful,skipped,failed,
                   rowno,handle,message)
    final_status="completed" if failed==0 else "completed_with_errors"
    checkpoint(final_status,total,completed,attempted,successful,skipped,failed,
               message="All selected account rows processed.")
    print(json.dumps({"status":final_status,"total":total,"completed":completed,
                      "attempted":attempted,"successful":successful,
                      "skipped":skipped,"failed":failed},indent=2))
    if failed:
        raise SystemExit(f"{failed} account(s) failed; all results were checkpointed to MEGA.")

if __name__=="__main__":
    main()
