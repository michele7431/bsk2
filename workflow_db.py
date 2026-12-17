#!/usr/bin/env python3
"""Normalize and safely merge isolated GitHub Actions batch snapshots."""
from __future__ import annotations
import argparse
import copy
import json
import shutil
from pathlib import Path


def load(path):
    with open(path, encoding="utf-8") as f:
        data = json.load(f)
    if not isinstance(data, dict):
        raise SystemExit(f"{path}: database root must be an object")
    return data


def normalize(path):
    data = load(path)
    names = ("Credentials", "Backupacc", "mixmul", "vidimages", "Report",
             "Profiledata", "Settings", "PostPlan", "Sheet5", "LinkPlan",
             "Sheet6", "profiledataa", "PostAnalytics", "Proxies")
    if "tables" not in data and isinstance(data.get("tabs"), dict):
        converted = {}
        for name, value in data["tabs"].items():
            if isinstance(value, list):
                rows = [list(r) if isinstance(r, (list, tuple)) else [r] for r in value]
                converted[name] = {"headers": rows[0] if rows else [],
                                   "rows": rows[1:] if rows else []}
            elif isinstance(value, dict):
                headers = value.get("headers", [])
                rows = value.get("rows", value.get("data", []))
                if not isinstance(headers, list) or not isinstance(rows, list):
                    raise SystemExit(f"Invalid legacy table {name}; refusing to rewrite.")
                converted[name] = {"headers": headers, "rows": rows}
            else:
                raise SystemExit(f"Unsupported legacy table type for {name}.")
        data["tables"] = converted
        del data["tabs"]
        print(f"Converted legacy tabs format ({len(converted)} tabs).")
    elif "tables" not in data:
        direct = {k: v for k, v in data.items() if k in names}
        if not direct:
            raise SystemExit("Unsupported database layout; refusing to rewrite.")
        data = {"schemaVersion": 1, "tables": direct}
    if not isinstance(data.get("tables"), dict):
        raise SystemExit("database tables must be an object.")
    for name in names:
        value = data["tables"].get(name)
        if value is None:
            data["tables"][name] = {"headers": [], "rows": []}
        elif isinstance(value, list):
            rows = [list(r) if isinstance(r, (list, tuple)) else [r] for r in value]
            data["tables"][name] = {"headers": rows[0] if rows else [],
                                    "rows": rows[1:] if rows else []}
        elif isinstance(value, dict):
            value.setdefault("headers", [])
            if "rows" not in value:
                value["rows"] = value.pop("data", [])
            if not isinstance(value["headers"], list) or not isinstance(value["rows"], list):
                raise SystemExit(f"Invalid table schema for {name}.")
        else:
            raise SystemExit(f"Invalid table type for {name}.")
    write(path, data)
    for name in ("Credentials", "PostPlan", "LinkPlan"):
        table = data["tables"][name]
        print(f"{name}: {len(table['rows'])} rows, {len(table['headers'])} columns")
    print("Database normalized without dropping auxiliary tabs.")


def write(path, data):
    Path(path).write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n",
                          encoding="utf-8")


def cell(row, index):
    return row[index] if index < len(row) else ""


def merge_table(name, base_table, current_table, incoming_table, conflicts, allowed_rows=None):
    base = copy.deepcopy(base_table or {"headers": [], "rows": []})
    cur = copy.deepcopy(current_table or {"headers": [], "rows": []})
    inc = incoming_table or {"headers": [], "rows": []}
    bh, ch, ih = base.get("headers", []), cur.get("headers", []), inc.get("headers", [])
    width = max(len(bh), len(ch), len(ih))
    for i in range(width):
        b, c, v = cell(bh, i), cell(ch, i), cell(ih, i)
        if v != b and c not in (b, v):
            conflicts.append(f"{name} header column {i+1}")
        elif v != b and c == b:
            while len(ch) <= i:
                ch.append("")
            ch[i] = v
    cur["headers"] = ch

    br = base.get("rows", [])
    cr = cur.get("rows", [])
    ir = inc.get("rows", [])

    # Append-only logs are merged by unique full-row content.
    if name.strip().lower() in ("report", "postanalytics"):
        seen = {json.dumps(row, sort_keys=True, ensure_ascii=False) for row in cr}
        for row in ir[len(br):]:
            key = json.dumps(row, sort_keys=True, ensure_ascii=False)
            if key not in seen:
                cr.append(copy.deepcopy(row))
                seen.add(key)
        cur["rows"] = cr
        return cur

    row_count = max(len(br), len(cr), len(ir))
    while len(cr) < row_count:
        cr.append([])
    for ri in range(row_count):
        if allowed_rows is not None and (ri + 2) not in allowed_rows:
            continue
        b_row = br[ri] if ri < len(br) else []
        i_row = ir[ri] if ri < len(ir) else []
        c_row = cr[ri]
        col_count = max(len(b_row), len(i_row), len(c_row))
        while len(c_row) < col_count:
            c_row.append("")
        for ci in range(col_count):
            b, c, v = cell(b_row, ci), cell(c_row, ci), cell(i_row, ci)
            if v != b:
                if c not in (b, v):
                    conflicts.append(f"{name} row {ri+2} column {ci+1}")
                elif c == b:
                    c_row[ci] = v
    cur["rows"] = cr
    return cur


def merge(base_path, results_dir, expected):
    base = load(base_path)
    if not isinstance(base.get("tables"), dict):
        raise SystemExit("Base database is not normalized.")
    files = sorted(Path(results_dir).glob("batch-*/database.json"))
    if expected is not None and len(files) > expected:
        raise SystemExit(f"Found {len(files)} batch result databases, more than expected {expected}.")
    if not files:
        print("No batch result databases were uploaded; canonical database remains unchanged.")
        return
    if expected is not None and len(files) < expected:
        print(f"WARNING: only {len(files)}/{expected} batch results are available; merging the available results only.")
    merged = copy.deepcopy(base)
    conflicts = []
    for file in files:
        incoming = load(file)
        if not isinstance(incoming.get("tables"), dict):
            raise SystemExit(f"{file} is not a normalized database.")
        allocation_path = file.parent / "linkplan_allocations.json"
        allocations = json.loads(allocation_path.read_text(encoding="utf-8")) if allocation_path.exists() else {}
        names = set(merged["tables"]) | set(incoming["tables"]) | set(base["tables"])
        for name in names:
            allowed = set(allocations[name]) if name in allocations else None
            merged["tables"][name] = merge_table(
                name, base["tables"].get(name), merged["tables"].get(name),
                incoming["tables"].get(name), conflicts, allowed_rows=allowed)

    if conflicts:
        sample = "\n".join("  - " + x for x in conflicts[:30])
        raise SystemExit("Conflicting parallel updates detected; refusing to overwrite Mega:\n" + sample)

    write(base_path, merged)

    # Every runner starts with a full copy of the common session directory.
    # Therefore unchanged copies are expected and must not conflict. Apply only
    # session files whose bytes differ from the common base. If two batches
    # independently changed the same account session to different bytes, fail
    # closed rather than silently choosing one.
    target = Path(base_path).parent / "sessions"
    target.mkdir(exist_ok=True)
    for batch_dir in sorted(Path(results_dir).glob("batch-*")):
        session_dir = batch_dir / "sessions"
        if not session_dir.exists():
            continue
        for file in sorted(session_dir.rglob("*")):
            if not file.is_file():
                continue
            relative = file.relative_to(session_dir)
            destination = target / relative
            destination.parent.mkdir(parents=True, exist_ok=True)
            incoming_bytes = file.read_bytes()
            base_bytes = destination.read_bytes() if destination.exists() else None

            if base_bytes is None:
                shutil.copy2(file, destination)
                continue
            if incoming_bytes == base_bytes:
                # This batch merely returned the unchanged starting session.
                continue

            # A previous batch may already have applied a changed version.
            # If it matches this incoming copy, the merge is idempotent.
            # Otherwise the same account was changed by two batches.
            original_path = Path(base_path).parent / "base-sessions" / relative
            original_bytes = original_path.read_bytes() if original_path.exists() else None
            if original_bytes is not None and base_bytes == original_bytes:
                shutil.copy2(file, destination)
            elif base_bytes != incoming_bytes:
                raise SystemExit(
                    f"Conflicting encrypted session updates from multiple batches: {destination}"
                )

    print(f"Merged {len(files)} isolated batch snapshots.")
    for name in ("Credentials", "PostPlan", "LinkPlan", "Report", "PostAnalytics", "Proxies"):
        table = merged["tables"].get(name, {})
        print(f"{name}: {len(table.get('rows', []))} rows")
    print("Encrypted sessions merged.")


def main():
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="command", required=True)
    n = sub.add_parser("normalize")
    n.add_argument("database")
    m = sub.add_parser("merge")
    m.add_argument("--base", default="database.json")
    m.add_argument("--results-dir", default="batch-results")
    m.add_argument("--expected-batches", type=int, default=None)
    args = parser.parse_args()
    if args.command == "normalize":
        normalize(args.database)
    else:
        merge(args.base, args.results_dir, args.expected_batches)


if __name__ == "__main__":
    main()
