#!/usr/bin/env python3
"""Build isolated per-matrix-job snapshots and partition LinkPlan URL rows."""
from __future__ import annotations
import copy
import json
import math
import os
import re
import shutil
from pathlib import Path


def read(path):
    return json.loads(Path(path).read_text(encoding="utf-8"))


def write(path, value):
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    Path(path).write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n",
                          encoding="utf-8")


def key_for(tables, wanted):
    return next((k for k in tables if k.strip().lower() == wanted.strip().lower()), None)


def safe_handle(handle):
    return re.sub(r"[^a-zA-Z0-9_.-]+", "_", str(handle).lstrip("@"))


def main():
    start = int(os.environ["START_ROW"])
    size = max(1, min(10, int(os.environ["BATCH_SIZE"])))
    end = int(os.environ.get("END_ROW", start + int(os.environ.get("BATCH_COUNT", "19")) * size - 1))
    if start < 1 or end < start or size < 1:
        raise SystemExit("Invalid start/end/batch size.")

    database_path = Path("database.json")
    base = read(database_path)
    tables = base.get("tables")
    if not isinstance(tables, dict):
        raise SystemExit("database.json must be normalized before batch preparation.")

    creds_key = key_for(tables, "Credentials")
    creds = tables.get(creds_key, {}) if creds_key else {}
    creds_headers = [str(x).strip().upper() for x in creds.get("headers", [])]
    creds_rows = creds.get("rows", [])
    end = min(end, len(creds_rows))
    if start > end:
        raise SystemExit(f"start_row {start} exceeds Credentials rows {len(creds_rows)}.")
    batches = []
    for number, first in enumerate(range(start, end + 1, size), 1):
        batches.append((f"{number:04d}", first, min(first + size - 1, end)))
    def cval(row, name):
        try:
            idx = creds_headers.index(name)
            return row[idx] if idx < len(row) else ""
        except ValueError:
            return ""

    settings_key = key_for(tables, "Settings")
    settings = {}
    if settings_key:
        st = tables[settings_key]
        sh = [str(x).strip().upper() for x in st.get("headers", [])]
        try:
            ki, vi = sh.index("KEY"), sh.index("VALUE")
            for row in st.get("rows", []):
                if len(row) > ki and row[ki]:
                    settings[str(row[ki]).strip().upper()] = row[vi] if len(row) > vi else ""
        except ValueError:
            pass

    link_names = set()
    for row_num in range(start, end + 1):
        row = creds_rows[row_num - 1] if row_num - 1 < len(creds_rows) else []
        name = cval(row, "LINK_PLAN_SHEET_NAME") or settings.get("LINK_PLAN_SHEET_NAME") or "LinkPlan"
        if str(name).strip():
            link_names.add(str(name).strip())
    if not link_names:
        link_names.add("LinkPlan")

    # Route rows explicitly assigned during dashboard import to the batch
    # containing that account. Unassigned rows remain evenly distributed.
    batch_handles = []
    first_row_for_handle = {}
    duplicate_rows_by_batch = [[] for _ in batches]
    for batch_index, (_, first, last) in enumerate(batches):
        handles = set()
        for rn in range(first, last + 1):
            if rn - 1 >= len(creds_rows):
                continue
            handle = str(cval(creds_rows[rn - 1], "BSKY_HANDLE") or "").strip().lstrip("@").lower()
            if not handle:
                continue
            if handle in first_row_for_handle:
                duplicate_rows_by_batch[batch_index].append((rn, handle, first_row_for_handle[handle]))
            else:
                first_row_for_handle[handle] = rn
            handles.add(handle)
        batch_handles.append(handles)

    def allocate_rows(available, assigned_values):
        result = [[] for _ in batches]
        unassigned = []
        for sheet_row in available:
            owner = str(assigned_values.get(sheet_row, "") or "").strip().lstrip("@").lower()
            if not owner:
                unassigned.append(sheet_row)
                continue
            for batch_index, handles in enumerate(batch_handles):
                if owner in handles:
                    result[batch_index].append(sheet_row)
                    break
        chunk = math.ceil(len(unassigned) / len(batches)) if batches else 0
        for batch_index in range(len(batches)):
            result[batch_index].extend(unassigned[batch_index * chunk:(batch_index + 1) * chunk])
            result[batch_index].sort()
        return result

    allocations = {}
    available_by_table = {}
    for wanted in sorted(link_names):
        table_key = key_for(tables, wanted)
        if table_key is None:
            continue
        table = tables[table_key]
        headers = table.setdefault("headers", [])
        upper = [str(x).strip().upper() for x in headers]
        if "URL" not in upper and "LINK_URL" not in upper:
            continue
        if "STATUS" not in upper:
            headers.append("Status")
            upper.append("STATUS")
        if "POSTED AT" not in upper:
            headers.append("Posted At")
            upper.append("POSTED AT")
        if "ASSIGNED TO" not in upper:
            headers.append("Assigned To")
            upper.append("ASSIGNED TO")
        url_idx = upper.index("URL") if "URL" in upper else upper.index("LINK_URL")
        status_idx, assigned_idx = upper.index("STATUS"), upper.index("ASSIGNED TO")
        available, assigned_values = [], {}
        for idx, row in enumerate(table.setdefault("rows", [])):
            url = row[url_idx] if url_idx < len(row) else ""
            status = str(row[status_idx] if status_idx < len(row) else "").strip().lower()
            if url and status != "posted" and not status.startswith("claimed_"):
                sheet_row = idx + 2
                available.append(sheet_row)
                assigned_values[sheet_row] = row[assigned_idx] if assigned_idx < len(row) else ""
        allocations[table_key] = allocate_rows(available, assigned_values)
        available_by_table[table_key] = (url_idx, status_idx, available)

    # Allocate independent hashtag sets to batches so parallel account runners
    # never claim the same set from their isolated database snapshots.
    hashtag_key = key_for(tables, "HashTag")
    if hashtag_key is not None:
        table = tables[hashtag_key]
        headers = table.setdefault("headers", [])
        upper = [str(x).strip().upper() for x in headers]
        if "HASHTAGS" in upper:
            if "STATUS" not in upper:
                headers.append("status")
                upper.append("STATUS")
            if "ASSIGNED TO" not in upper:
                headers.append("Assigned To")
                upper.append("ASSIGNED TO")
            tags_idx, status_idx, assigned_idx = upper.index("HASHTAGS"), upper.index("STATUS"), upper.index("ASSIGNED TO")
            available, assigned_values = [], {}
            for idx, row in enumerate(table.setdefault("rows", [])):
                raw = row[tags_idx] if tags_idx < len(row) else ""
                status = str(row[status_idx] if status_idx < len(row) else "").strip().lower()
                if raw and status not in ("posted", "used", "uncertain") and not status.startswith("claimed_"):
                    sheet_row = idx + 2
                    available.append(sheet_row)
                    assigned_values[sheet_row] = row[assigned_idx] if assigned_idx < len(row) else ""
            allocations[hashtag_key] = allocate_rows(available, assigned_values)
            available_by_table[hashtag_key] = (tags_idx, status_idx, available)
            print(f"Allocated {len(available)} unused hashtag sets across {len(batches)} batches.")

    # Persist any newly-added Status headers in the canonical baseline.
    write(database_path, base)

    output_root = Path("batch-inputs")
    if output_root.exists():
        shutil.rmtree(output_root)
    sessions_root = Path(os.environ.get("MEGA_SESSION_DIR", "sessions"))

    for i, (batch_id, first, last) in enumerate(batches):
        snapshot = copy.deepcopy(base)
        allowed = {}
        for table_key, (url_idx, status_idx, available) in available_by_table.items():
            allowed_rows = set(allocations[table_key][i])
            allowed[table_key] = sorted(allowed_rows)
            table = snapshot["tables"][table_key]
            for idx, row in enumerate(table.get("rows", [])):
                sheet_row = idx + 2
                if sheet_row in available and sheet_row not in allowed_rows:
                    while len(row) <= status_idx:
                        row.append("")
                    row[status_idx] = "CLAIMED_RESERVED"

        # A repeated handle must never be processed by two isolated runners.
        # Keep its first selected row; mark later duplicate rows as run-local skips.
        if duplicate_rows_by_batch[i]:
            ct = snapshot["tables"][creds_key]
            ch = [str(x).strip().casefold() for x in ct.get("headers", [])]
            if "account_status" not in ch:
                ct.setdefault("headers", []).append("ACCOUNT_STATUS")
                ch.append("account_status")
            status_idx = ch.index("account_status")
            for duplicate_row, duplicate_handle, original_row in duplicate_rows_by_batch[i]:
                target = ct["rows"][duplicate_row - 1]
                while len(target) <= status_idx:
                    target.append("")
                target[status_idx] = f"Duplicate handle row; skipped (same as Credentials row {original_row})"
                print(f"Marked duplicate @{duplicate_handle} at Credentials row {duplicate_row}; first occurrence is row {original_row}.")
        folder = output_root / f"batch-input-{batch_id}"
        folder.mkdir(parents=True, exist_ok=True)
        write(folder / "database.json", snapshot)
        write(folder / "linkplan_allocations.json", allowed)
        write(folder / "batch.json", {"batch": batch_id, "start_row": first, "end_row": last})
        batch_sessions = folder / "sessions"
        batch_sessions.mkdir(exist_ok=True)
        for row_num in range(first, last + 1):
            row = creds_rows[row_num - 1] if row_num - 1 < len(creds_rows) else []
            handle = cval(row, "BSKY_HANDLE")
            if not handle:
                continue
            session_file = sessions_root / (safe_handle(handle) + ".session.enc")
            if session_file.is_file():
                shutil.copy2(session_file, batch_sessions / session_file.name)
        print(f"Prepared batch {batch_id}: Credentials rows {first}-{last}; "
              f"{sum(len(v) for v in allowed.values())} reserved LinkPlan row(s).")

    print(f"Created {len(batches)} isolated batch inputs.")
    

if __name__ == "__main__":
    main()
