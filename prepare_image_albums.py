#!/usr/bin/env python3
"""Assign complete image albums to one Bluesky handle before parallel batches start.

This runs once in the canonical MEGA restore job, before worker snapshots are
created. It is deliberately not run inside account workers: that prevents two
parallel batches from independently assigning the same album.
"""
import json
from pathlib import Path

DB = Path("database.json")
INACTIVE = ("banned", "suspended", "taken down", "auth failed", "disabled", "paused", "inactive")


def norm(value):
    return str(value or "").strip().lstrip("@").casefold()


def main():
    db = json.loads(DB.read_text(encoding="utf-8"))
    tables = db.setdefault("tables", {})
    creds = next((v for k, v in tables.items() if k.casefold() == "credentials"), None)
    if not creds or not creds.get("headers"):
        raise SystemExit("Credentials table is missing; album allocation stopped.")
    images_key = next((k for k in tables if k.casefold() == "images"), "Images")
    images = tables.setdefault(images_key, {"headers": [], "rows": []})
    required = ["File Name", "Caption", "Folder", "Hashtags", "Status", "Assigned To", "Posted At", "Album Status"]
    for name in required:
        if not any(str(h).strip().casefold() == name.casefold() for h in images["headers"]):
            images["headers"].append(name)
    ih = {str(h).strip().casefold(): i for i, h in enumerate(images["headers"])}
    ch = {str(h).strip().casefold(): i for i, h in enumerate(creds["headers"])}
    if "bsky_handle" not in ch:
        raise SystemExit("Credentials has no BSKY_HANDLE column.")
    if "folder" not in ih or "assigned to" not in ih or "status" not in ih:
        raise SystemExit("Images table requires Folder, Assigned To and Status columns.")

    start_row = max(1, int(__import__("os").environ.get("START_ROW", "1")))
    batch_size = max(1, min(10, int(__import__("os").environ.get("BATCH_SIZE", "10"))))
    batch_count = max(1, int(__import__("os").environ.get("BATCH_COUNT", "19")))
    end_row = min(len(creds["rows"]), int(__import__("os").environ.get("END_ROW", str(start_row + batch_size * batch_count - 1))))
    selected_rows = set(range(start_row, end_row + 1))
    accounts = []
    seen_handles = set()
    status_i = ch.get("account_status")
    for row_no, row in enumerate(creds["rows"], start=1):
        if row_no not in selected_rows:
            continue
        handle = norm(row[ch["bsky_handle"]] if ch["bsky_handle"] < len(row) else "")
        status = str(row[status_i] if status_i is not None and status_i < len(row) else "").casefold()
        if not handle or any(x in status for x in INACTIVE) or handle in seen_handles:
            continue
        seen_handles.add(handle)
        accounts.append(handle)

    albums = {}
    for row in images["rows"]:
        while len(row) < len(images["headers"]):
            row.append("")
        folder = str(row[ih["folder"]] or "").strip().strip("/")
        filename = str(row[ih["file name"]] or "").strip()
        if not folder or not filename:
            continue
        albums.setdefault(folder, []).append(row)

    active_owners = set()
    unassigned = []
    for folder, rows in albums.items():
        states = [str(r[ih["status"]] or "").strip().casefold() for r in rows]
        owners = {norm(r[ih["assigned to"]]) for r in rows if norm(r[ih["assigned to"]])}
        complete = all(s == "posted" for s in states)
        if complete:
            for r in rows:
                r[ih["album status"]] = "Completed"
            continue
        if len(owners) > 1:
            raise SystemExit(f"Album '{folder}' has conflicting Assigned To values: {sorted(owners)}")
        if owners:
            owner = next(iter(owners))
            active_owners.add(owner)
            for r in rows:
                if not norm(r[ih["assigned to"]]):
                    r[ih["assigned to"]] = owner
                r[ih["album status"]] = "In Progress"
        else:
            unassigned.append((folder, rows))

    available = [h for h in accounts if h not in active_owners]
    assigned = 0
    for (folder, rows), handle in zip(unassigned, available):
        for row in rows:
            row[ih["assigned to"]] = handle
            row[ih["album status"]] = "In Progress"
            if not str(row[ih["status"]] or "").strip():
                row[ih["status"]] = "Pending"
        active_owners.add(handle)
        assigned += 1

    DB.write_text(json.dumps(db, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    pending = sum(1 for _, rows in albums.items() for r in rows if str(r[ih["status"]] or "").casefold() != "posted")
    print(f"Image albums: {len(albums)} total; {assigned} newly assigned; {len(active_owners)} handles currently own an active album; {pending} images not yet posted.")
    if unassigned[assigned:]:
        print(f"Waiting for {len(unassigned[assigned:])} album(s): they will be assigned after an account finishes its current album.")


if __name__ == "__main__":
    main()
