#!/usr/bin/env python3
"""Export a safe, deduplicated public analytics snapshot for the Bluesky dashboard."""
from __future__ import annotations
import json, os, tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def now_utc() -> str:
    return datetime.now(timezone.utc).isoformat()


def load_db(path: Path) -> dict[str, Any]:
    if not path.is_file():
        raise SystemExit(f"Database file does not exist: {path}")
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        raise SystemExit(f"Cannot read database JSON: {exc}") from exc
    if not isinstance(value, dict):
        raise SystemExit("Database root must be a JSON object")
    return value


def get_table(db: dict[str, Any], name: str) -> tuple[list[str], list[list[Any]]]:
    tables = db.get("tables") or db.get("tabs") or {}
    table = next((v for k, v in tables.items() if str(k).strip().casefold() == name.casefold()), None)
    if table is None:
        return [], []
    if isinstance(table, list):
        if not table:
            return [], []
        headers = [str(x).strip() for x in table[0]]
        rows = table[1:]
    elif isinstance(table, dict):
        headers = [str(x).strip() for x in table.get("headers", [])]
        rows = table.get("rows", table.get("data", []))
    else:
        return [], []
    return headers, [list(r) if isinstance(r, (list, tuple)) else [r] for r in rows]


def objects(headers: list[str], rows: list[list[Any]]) -> list[dict[str, Any]]:
    return [{h: (r[i] if i < len(r) else "") for i, h in enumerate(headers) if h}
            for r in rows if any(str(v).strip() for v in r if v is not None)]


def get(rec: dict[str, Any], key: str, default: Any = "") -> Any:
    return next((v for k, v in rec.items() if str(k).strip().casefold() == key.casefold()), default)


def num(v: Any) -> int:
    try: return int(float(v or 0))
    except (TypeError, ValueError, OverflowError): return 0


def handle(v: Any) -> str:
    return str(v or "").strip().lstrip("@")


def stamp(v: Any) -> str:
    return str(v or "").strip()


def write_atomic(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=path.name + ".", suffix=".tmp", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False, indent=2)
            f.write("\n"); f.flush(); os.fsync(f.fileno())
        os.replace(tmp, path)
    finally:
        try: os.unlink(tmp)
        except FileNotFoundError: pass


def main() -> None:
    db_path = Path(os.getenv("MEGA_DB_PATH") or os.getenv("BLUESKY_DB_PATH") or "database.json")
    out_path = Path(os.getenv("DASHBOARD_OUTPUT", "dashboard-data.json"))
    db = load_db(db_path)
    rh, rr = get_table(db, "Report")
    ah, ar = get_table(db, "PostAnalytics")
    ch, cr = get_table(db, "Credentials")
    report_rows, snapshot_rows, credential_data = objects(rh, rr), objects(ah, ar), cr

    # Remove duplicate report entries by account + timestamp. Keep the last occurrence.
    report_by_key: dict[tuple[str, str], dict[str, Any]] = {}
    for rec in report_rows:
        h = handle(get(rec, "Handle")); ts = stamp(get(rec, "Timestamp (UTC)"))
        if h and ts:
            report_by_key[(h.casefold(), ts)] = rec
    clean_reports = list(report_by_key.values())

    history = []
    latest_accounts: dict[str, dict[str, Any]] = {}
    for rec in clean_reports:
        h = handle(get(rec, "Handle"))
        item = {"timestamp": stamp(get(rec, "Timestamp (UTC)")), "handle": h,
                "followers": num(get(rec, "Followers")), "gained": num(get(rec, "Gained")),
                "topPost": str(get(rec, "Top Post")), "engagement": num(get(rec, "Engagement")),
                "status": str(get(rec, "Status"))}
        history.append(item)
        key = h.casefold()
        if key not in latest_accounts or item["timestamp"] > latest_accounts[key]["timestamp"]:
            latest_accounts[key] = item
    history.sort(key=lambda x: x["timestamp"], reverse=True)

    # Latest snapshot per URI only; historical snapshots remain available for audits.
    latest_post: dict[str, dict[str, Any]] = {}
    for rec in snapshot_rows:
        uri = str(get(rec, "Post URI")).strip()
        if not uri: continue
        old = latest_post.get(uri)
        if old is None or stamp(get(rec, "Snapshot UTC")) >= stamp(get(old, "Snapshot UTC")):
            latest_post[uri] = rec
    posts = []
    for rec in latest_post.values():
        h = handle(get(rec, "Handle")); acc = latest_accounts.get(h.casefold(), {})
        posts.append({"snapshotAt": stamp(get(rec, "Snapshot UTC")), "handle": h,
            "followers": num(get(rec, "Followers at snapshot")), "uri": str(get(rec, "Post URI")),
            "url": str(get(rec, "Post URL")), "createdAt": stamp(get(rec, "Post created UTC")),
            "caption": str(get(rec, "Full caption")), "hashtags": str(get(rec, "Hashtags")),
            "likes": num(get(rec, "Likes")), "replies": num(get(rec, "Replies")),
            "reposts": num(get(rec, "Reposts")), "quotes": num(get(rec, "Quotes")),
            "engagement": num(get(rec, "Engagement")), "saves": None,
            "followerGained": num(acc.get("gained", 0))})
    posts.sort(key=lambda x: x["createdAt"], reverse=True)

    credentials = []
    for row_no, values in enumerate(credential_data, start=1):
        if not any(str(v).strip() for v in values if v is not None): continue
        rec = {h: (values[i] if i < len(values) else "") for i, h in enumerate(ch) if h}
        h = handle(get(rec, "BSKY_HANDLE"))
        if h:
            credentials.append({"row": row_no, "handle": h,
                "status": str(get(rec, "ACCOUNT_STATUS")).strip() or "Unmarked"})

    progress_headers, progress_data = get_table(db, "PostingProgress")
    progress_rows = objects(progress_headers, progress_data)
    latest_progress = progress_rows[-1] if progress_rows else {}
    run_progress = {
        "runId": str(get(latest_progress, "Run ID")),
        "status": str(get(latest_progress, "Status")),
        "startedAt": stamp(get(latest_progress, "Started UTC")),
        "updatedAt": stamp(get(latest_progress, "Updated UTC")),
        "total": num(get(latest_progress, "Total")),
        "completed": num(get(latest_progress, "Completed")),
        "attempted": num(get(latest_progress, "Attempted")),
        "successful": num(get(latest_progress, "Successful")),
        "skipped": num(get(latest_progress, "Skipped")),
        "failed": num(get(latest_progress, "Failed")),
        "currentRow": str(get(latest_progress, "Current Row")),
        "currentHandle": str(get(latest_progress, "Current Handle")),
        "message": str(get(latest_progress, "Message")),
    }

    def plan_counts(name: str) -> dict[str, int]:
        headers, rows = get_table(db, name)
        records = objects(headers, rows)
        statuses = [str(get(r, "Status")).strip().casefold() for r in records]
        posted = sum(1 for s in statuses if s in ("posted", "published", "success", "complete", "done"))
        failed = sum(1 for s in statuses if "fail" in s or "error" in s)
        processing = sum(1 for s in statuses if any(x in s for x in ("claim", "process", "progress", "reserved", "queue")))
        return {"total": len(records), "posted": posted, "failed": failed,
                "inProgress": processing, "pending": max(0, len(records)-posted-failed-processing)}

    post_plan_summary = plan_counts("PostPlan")
    link_plan_summary = plan_counts("LinkPlan")
    plan_headers, plan_rows = get_table(db, "PostPlan")
    plan_records = objects(plan_headers, plan_rows)
    posted_plan_items = []
    for rec in plan_records:
        status = str(get(rec, "Status")).strip()
        if status.casefold() not in ("posted", "published", "success", "complete", "done"):
            continue
        posted_plan_items.append({
            "file": str(get(rec, "File Name") or get(rec, "Image Filename") or get(rec, "Filename") or get(rec, "File")),
            "caption": str(get(rec, "Caption")),
            "handle": handle(get(rec, "BSKY_HANDLE") or get(rec, "Handle")),
            "postedAt": stamp(get(rec, "Posted At") or get(rec, "Timestamp UTC") or get(rec, "Posted UTC")),
            "url": str(get(rec, "Post URL") or get(rec, "URL")),
            "status": status,
        })
    posted_plan_items = posted_plan_items[-100:][::-1]

    media_summary = {"images": 0, "videos": 0, "other": 0}
    for rec in plan_records:
        filename = str(get(rec, "File Name") or get(rec, "Image Filename") or get(rec, "Filename") or get(rec, "File") or "").strip()
        if not filename:
            continue
        ext = filename.rsplit(".", 1)[-1].casefold() if "." in filename else ""
        if ext in {"jpg","jpeg","png","gif","webp","heic","bmp","tif","tiff"}:
            media_summary["images"] += 1
        elif ext in {"mp4","mov","mkv","webm","avi","m4v","mpeg","mpg","3gp"}:
            media_summary["videos"] += 1
        else:
            media_summary["other"] += 1

    event_headers, event_data = get_table(db, "PostingEvents")
    event_records = objects(event_headers, event_data)
    posting_events = [{
        "timestamp": stamp(get(rec, "Timestamp UTC")),
        "row": str(get(rec, "Credentials Row")),
        "handle": handle(get(rec, "Handle")),
        "result": str(get(rec, "Result")),
        "message": str(get(rec, "Message")),
    } for rec in event_records[-100:]][::-1]

    previous_path = Path(os.getenv("PREVIOUS_DASHBOARD_JSON", "dashboard-data.previous.json"))
    previous = {}
    if previous_path.is_file():
        try: previous = json.loads(previous_path.read_text(encoding="utf-8"))
        except Exception: previous = {}
    batches = [x for x in previous.get("batchHistory", []) if isinstance(x, dict)] if isinstance(previous, dict) else []
    run_id = os.getenv("GITHUB_RUN_ID", "").strip()
    if run_id:
        batches = [x for x in batches if str(x.get("runId", "")) != run_id]
        repo = os.getenv("GITHUB_REPOSITORY", "")
        batches.append({"runId": run_id, "runNumber": os.getenv("GITHUB_RUN_NUMBER", ""),
            "workflow": os.getenv("GITHUB_WORKFLOW", "Bluesky Poster"), "repository": repo,
            "sha": os.getenv("GITHUB_SHA", ""), "updatedAt": now_utc(),
            "status": os.getenv("GITHUB_RUN_STATUS", "completed"),
            "url": f"https://github.com/{repo}/actions/runs/{run_id}" if repo else ""})
    batches.sort(key=lambda x: str(x.get("updatedAt", "")), reverse=True)

    payload = {"schemaVersion": 3, "generatedAt": now_utc(),
        "source": "Mega JSON database + public Bluesky analytics",
        "limitations": {"saves": "Bluesky public author-feed metrics do not expose reliable bookmark/save counts."},
        "accounts": sorted(latest_accounts.values(), key=lambda x: x["handle"].casefold()),
        "credentialRows": credentials, "accountHistory": history, "posts": posts,
        "postSnapshots": snapshot_rows, "batchHistory": batches[:200], "runProgress": run_progress,
        "planSummary": {"postPlan": post_plan_summary, "linkPlan": link_plan_summary, "media": media_summary},
        "postingEvents": posting_events, "postedPlanItems": posted_plan_items,
        "deduplication": {"reportKey": "handle + report timestamp", "postKey": "post URI; latest snapshot retained"}}
    write_atomic(out_path, payload)
    print(f"Exported {out_path}: {len(payload['accounts'])} latest accounts, {len(history)} unique reports, {len(posts)} unique posts, {len(credentials)} credential rows")

if __name__ == "__main__": main()
