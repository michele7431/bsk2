#!/usr/bin/env python3
"""Export the Mega JSON database into the static Vercel dashboard payload.

Supported database layouts:
  * normalized: {"tables": {"Report": {"headers": [...], "rows": [...]}}}
  * legacy:     {"tabs": {"Report": [[header, ...], [row, ...]]}}

The export intentionally contains account handles/status and public analytics only;
credential passwords, app passwords, session tokens, and other secret columns are
never copied to dashboard-data.json.
"""
from __future__ import annotations

import json
import os
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def load_database(path: Path) -> dict[str, Any]:
    if not path.is_file():
        raise SystemExit(f"Database file does not exist: {path}")
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        raise SystemExit(f"Cannot read database JSON {path}: {exc}") from exc
    if not isinstance(value, dict):
        raise SystemExit("Database JSON root must be an object.")
    return value


def get_table(db: dict[str, Any], wanted: str) -> tuple[list[str], list[list[Any]]]:
    tables = db.get("tables")
    if not isinstance(tables, dict):
        tables = db.get("tabs")
    if not isinstance(tables, dict):
        return [], []

    table = next((v for k, v in tables.items()
                  if str(k).strip().casefold() == wanted.casefold()), None)
    if table is None:
        return [], []

    if isinstance(table, list):
        if not table:
            return [], []
        headers = [str(x).strip() for x in table[0]]
        rows = [list(row) if isinstance(row, (list, tuple)) else [row]
                for row in table[1:]]
        return headers, rows

    if not isinstance(table, dict):
        return [], []
    headers = table.get("headers", [])
    rows = table.get("rows", table.get("data", []))
    if not isinstance(headers, list) or not isinstance(rows, list):
        raise SystemExit(f"Table {wanted} has an invalid headers/rows structure.")
    return [str(x).strip() for x in headers], [
        list(row) if isinstance(row, (list, tuple)) else [row] for row in rows
    ]


def row_objects(headers: list[str], rows: list[list[Any]]) -> list[dict[str, Any]]:
    result: list[dict[str, Any]] = []
    for row in rows:
        if not any(str(value).strip() for value in row if value is not None):
            continue
        result.append({header: (row[i] if i < len(row) else "")
                       for i, header in enumerate(headers) if header})
    return result


def field(record: dict[str, Any], name: str, default: Any = "") -> Any:
    wanted = name.casefold()
    for key, value in record.items():
        if str(key).strip().casefold() == wanted:
            return value
    return default


def number(value: Any) -> int:
    try:
        return int(float(value or 0))
    except (ValueError, TypeError, OverflowError):
        return 0


def clean_handle(value: Any) -> str:
    return str(value or "").strip().lstrip("@")


def load_previous(path: Path) -> dict[str, Any]:
    if not path.is_file():
        return {}
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
        return value if isinstance(value, dict) else {}
    except Exception as exc:
        print(f"Warning: ignoring unreadable previous dashboard JSON ({exc}).")
        return {}


def make_batch_history(previous: dict[str, Any]) -> list[dict[str, Any]]:
    history = previous.get("batchHistory", [])
    if not isinstance(history, list):
        history = []
    batches = [item for item in history if isinstance(item, dict)]

    run_id = os.getenv("GITHUB_RUN_ID", "").strip()
    if run_id:
        batches = [item for item in batches if str(item.get("runId", "")) != run_id]
        repository = os.getenv("GITHUB_REPOSITORY", "")
        batches.append({
            "runId": run_id,
            "runNumber": os.getenv("GITHUB_RUN_NUMBER", ""),
            "workflow": os.getenv("GITHUB_WORKFLOW", "Bluesky Poster (Mega JSON)"),
            "repository": repository,
            "sha": os.getenv("GITHUB_SHA", ""),
            "updatedAt": utc_now(),
            "status": os.getenv("GITHUB_RUN_STATUS", "completed"),
            "url": (f"https://github.com/{repository}/actions/runs/{run_id}"
                    if repository else ""),
        })

    batches.sort(key=lambda item: str(item.get("updatedAt", "")), reverse=True)
    return batches[:200]


def write_json_atomic(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix=path.name + ".", suffix=".tmp", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(payload, stream, ensure_ascii=False, indent=2)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    finally:
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass


def main() -> None:
    database_path = Path(os.getenv("MEGA_DB_PATH") or os.getenv("BLUESKY_DB_PATH") or "database.json")
    output_path = Path(os.getenv("DASHBOARD_OUTPUT", "dashboard-data.json"))
    previous_path = Path(os.getenv("PREVIOUS_DASHBOARD_JSON", "dashboard-data.previous.json"))

    db = load_database(database_path)
    report_headers, report_rows = get_table(db, "Report")
    analytics_headers, analytics_rows = get_table(db, "PostAnalytics")
    credential_headers, credential_data = get_table(db, "Credentials")

    reports = row_objects(report_headers, report_rows)
    snapshots = row_objects(analytics_headers, analytics_rows)

    # Preserve the latest public analytics snapshot for each post URI.
    latest_by_uri: dict[str, dict[str, Any]] = {}
    for record in snapshots:
        uri = str(field(record, "Post URI")).strip()
        if not uri:
            continue
        stamp = str(field(record, "Snapshot UTC"))
        old = latest_by_uri.get(uri)
        if old is None or stamp >= str(field(old, "Snapshot UTC")):
            latest_by_uri[uri] = record

    # Keep every Credentials data-row index (including blank rows) so row numbers
    # shown in the dashboard match the workflow_dispatch start_row/account_rows.
    credential_rows: list[dict[str, Any]] = []
    for row_number, values in enumerate(credential_data, start=1):
        if not any(str(value).strip() for value in values if value is not None):
            continue
        record = {header: (values[i] if i < len(values) else "")
                  for i, header in enumerate(credential_headers) if header}
        handle = clean_handle(field(record, "BSKY_HANDLE"))
        if not handle:
            continue
        credential_rows.append({
            "row": row_number,
            "handle": handle,
            "status": str(field(record, "ACCOUNT_STATUS")).strip() or "Unmarked",
        })

    # Keep the most recent account report for each handle.
    latest_accounts: dict[str, dict[str, Any]] = {}
    history: list[dict[str, Any]] = []
    for record in reports:
        handle = clean_handle(field(record, "Handle"))
        if not handle:
            continue
        item = {
            "timestamp": field(record, "Timestamp (UTC)"),
            "handle": handle,
            "followers": number(field(record, "Followers")),
            "gained": number(field(record, "Gained")),
            "topPost": field(record, "Top Post"),
            "engagement": number(field(record, "Engagement")),
            "status": field(record, "Status"),
        }
        history.append(record)
        key = handle.casefold()
        if (key not in latest_accounts or
                str(item["timestamp"]) >= str(latest_accounts[key]["timestamp"])):
            latest_accounts[key] = item

    posts: list[dict[str, Any]] = []
    for record in latest_by_uri.values():
        handle = clean_handle(field(record, "Handle"))
        account = latest_accounts.get(handle.casefold(), {})
        posts.append({
            "snapshotAt": field(record, "Snapshot UTC"),
            "handle": handle,
            "followers": number(field(record, "Followers at snapshot")),
            "uri": field(record, "Post URI"),
            "url": field(record, "Post URL"),
            "createdAt": field(record, "Post created UTC"),
            "caption": field(record, "Full caption"),
            "hashtags": field(record, "Hashtags"),
            "likes": number(field(record, "Likes")),
            "replies": number(field(record, "Replies")),
            "reposts": number(field(record, "Reposts")),
            "quotes": number(field(record, "Quotes")),
            "engagement": number(field(record, "Engagement")),
            "saves": None,
            "followerGained": number(account.get("gained", 0)),
        })

    previous = load_previous(previous_path)
    payload = {
        "schemaVersion": 2,
        "generatedAt": utc_now(),
        "source": "Mega JSON database + public Bluesky analytics",
        "limitations": {
            "saves": "Bluesky public author-feed metrics do not expose bookmark/save counts."
        },
        "accounts": sorted(latest_accounts.values(), key=lambda item: item["handle"].casefold()),
        "credentialRows": credential_rows,
        "accountHistory": history,
        "posts": sorted(posts, key=lambda item: item["engagement"], reverse=True),
        "postSnapshots": snapshots,
        "batchHistory": make_batch_history(previous),
    }
    write_json_atomic(output_path, payload)
    print(
        f"Dashboard export complete: {output_path}; "
        f"accounts={len(payload['accounts'])}; credentials={len(credential_rows)}; "
        f"posts={len(posts)}; snapshots={len(snapshots)}; "
        f"batch_history={len(payload['batchHistory'])}"
    )


if __name__ == "__main__":
    main()
