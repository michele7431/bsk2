#!/usr/bin/env python3
"""Delete MEGA media only when PostPlan marks it posted and no non-posted row references it.

Files are located across every discovered mega/megaN remote and every configured
Credentials upload/processed folder. Ambiguous basename matches are skipped.
"""
from __future__ import annotations
import json, os, re, subprocess
from collections import defaultdict
from pathlib import Path, PurePosixPath

DB_PATH = Path(os.getenv("MEGA_DB_PATH", "database.json"))
CONFIG = os.getenv("RCLONE_CONFIG_PATH", "")
BASE = os.getenv("MEGA_REMOTE_BASE", "mega").strip() or "mega"

def run(*args):
    return subprocess.run(["rclone"] + (["--config", CONFIG] if CONFIG else []) + list(args),
                          text=True, capture_output=True)

def key(tables, wanted):
    return next((k for k in tables if str(k).strip().casefold() == wanted.casefold()), None)

def col(headers, *names):
    wanted = {n.casefold() for n in names}
    return next((i for i,h in enumerate(headers) if str(h).strip().casefold() in wanted), -1)

def norm(value):
    return str(value or "").replace("\\","/").strip().strip("/").casefold()

def main():
    db=json.loads(DB_PATH.read_text(encoding="utf-8"))
    tables=db.get("tables") if isinstance(db,dict) else None
    if not isinstance(tables,dict): raise SystemExit("Invalid database; refusing deletion.")
    pk,ck=key(tables,"PostPlan"),key(tables,"Credentials")
    if not pk or not ck: raise SystemExit("PostPlan/Credentials missing; refusing deletion.")
    post,creds=tables[pk],tables[ck]
    ph,pr=post.get("headers",[]),post.get("rows",[])
    ch,cr=creds.get("headers",[]),creds.get("rows",[])
    fi=col(ph,"File Name","Filename","File")
    si=col(ph,"Status")
    ui,pi=col(ch,"MEGA_UPLOAD_FOLDER"),col(ch,"MEGA_PROCESSED_FOLDER")
    if fi<0 or si<0: raise SystemExit("PostPlan needs File Name and Status columns.")
    folders=sorted({str(r[i]).strip().strip("/") for r in cr for i in (ui,pi)
                    if i>=0 and i<len(r) and str(r[i] or "").strip()},key=str.casefold)
    if not folders: raise SystemExit("No configured MEGA folders; refusing deletion.")
    rr=run("listremotes")
    if rr.returncode: raise SystemExit("Cannot discover MEGA remotes: "+rr.stderr[-1000:])
    pattern=re.compile(r"^"+re.escape(BASE)+r"\d*$",re.I)
    remotes=[x.strip().rstrip(":") for x in rr.stdout.splitlines() if pattern.fullmatch(x.strip().rstrip(":"))]
    remotes.sort(key=lambda n:(n.casefold()!=BASE.casefold(),int(re.search(r"(\d+)$",n).group(1)) if re.search(r"(\d+)$",n) else 0))
    if not remotes: raise SystemExit("No MEGA remotes found.")
    inventory=defaultdict(list)
    checks=0
    for remote in remotes:
        for folder in folders:
            res=run("lsf",f"{remote}:{folder}","--recursive","--files-only")
            if res.returncode:
                msg=(res.stderr or res.stdout).casefold()
                if any(x in msg for x in ("directory not found","object not found","doesn't exist","not found:")):
                    checks+=1; continue
                raise SystemExit(f"Cannot safely inspect {remote}:{folder}: {(res.stderr or res.stdout)[-800:]}")
            checks+=1
            for rel in res.stdout.splitlines():
                rel=rel.strip().replace("\\","/")
                if rel: inventory[PurePosixPath(rel).name.casefold()].append((remote,folder,rel))
    # Any non-posted reference protects that filename from deletion.
    posted=set(); protected=set()
    for row in pr:
        name=str(row[fi] if fi<len(row) else "").strip()
        if not name: continue
        target=norm(name)
        status=str(row[si] if si<len(row) else "").strip().casefold()
        if status in {"posted","published","success","successful","complete","completed","done"}:
            posted.add(target)
        else:
            protected.add(target)
    candidates=posted-protected
    deleted=[]; ambiguous=[]; missing=[]; errors=[]
    for target in sorted(candidates):
        base=PurePosixPath(target).name
        matches=inventory.get(base,[])
        # A path-valued PostPlan filename must match the full relative path.
        if "/" in target:
            matches=[m for m in matches if norm(m[2])==target]
        elif len(matches)!=1:
            if not matches: missing.append(target)
            else: ambiguous.append({"file":target,"matches":len(matches)})
            continue
        for remote,folder,rel in matches:
            full=f"{remote}:{folder}/{rel}"
            result=run("deletefile",full)
            if result.returncode:
                errors.append({"path":full,"error":(result.stderr or result.stdout)[-500:]})
                raise SystemExit("Deletion stopped after an error; inspect summary. "+json.dumps(errors[-1]))
            deleted.append(full)
    # Remove posted tracking rows only when the filename was safely resolved.
    # Missing files are also safe to prune: the media is already absent.
    ambiguous_targets={x["file"] for x in ambiguous}
    removable_targets=candidates-ambiguous_targets
    kept_rows=[]
    removed_rows=0
    for row in pr:
        name=str(row[fi] if fi<len(row) else "").strip()
        status=str(row[si] if si<len(row) else "").strip().casefold()
        if status in {"posted","published","success","successful","complete","completed","done"} and norm(name) in removable_targets:
            removed_rows+=1
        else:
            kept_rows.append(row)
    post["rows"]=kept_rows
    summary={"remotes":remotes,"folders":folders,"remote_folder_checks":checks,
             "posted_unique_candidates":len(candidates),"deleted_files":deleted,
             "deleted_count":len(deleted),"missing_files":missing,
             "ambiguous_skipped":ambiguous,"errors":errors,
             "removed_postplan_rows":removed_rows,
             "remaining_postplan_rows":len(kept_rows),
             "note":"Successfully posted rows were removed only when their media was deleted or already missing. Ambiguous matches and rows protected by non-posted references remain."}
    DB_PATH.write_text(json.dumps(db,ensure_ascii=False,indent=2)+"\n",encoding="utf-8")
    Path("delete-posted-media-summary.json").write_text(json.dumps(summary,indent=2)+"\n",encoding="utf-8")
    print(json.dumps({k:v for k,v in summary.items() if k=="deleted_count" or k=="removed_postplan_rows" or k=="remaining_postplan_rows" or k=="posted_unique_candidates" or k=="ambiguous_skipped" or k=="missing_files" or k=="remotes"},indent=2))
if __name__=="__main__": main()
