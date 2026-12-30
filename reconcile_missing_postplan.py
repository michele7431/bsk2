#!/usr/bin/env python3
"""Audit pending PostPlan media against every configured MEGA remote.

Only pending rows whose file is absent from every Credentials upload/processed
folder on every discovered megaN remote are removed. Any listing/auth/network
error aborts the run before the database is changed.
"""
from __future__ import annotations

import json
import os
import re
import subprocess
import tempfile
from pathlib import Path, PurePosixPath

DB_PATH = Path(os.getenv("MEGA_DB_PATH", "database.json"))
RCLONE_CONFIG = os.getenv("RCLONE_CONFIG_PATH", "")
REMOTE_BASE = os.getenv("MEGA_REMOTE_BASE", "mega").strip() or "mega"


def rclone(*args: str) -> subprocess.CompletedProcess[str]:
    cmd = ["rclone"]
    if RCLONE_CONFIG:
        cmd += ["--config", RCLONE_CONFIG]
    return subprocess.run(cmd + list(args), text=True, capture_output=True)


def table_key(tables: dict, wanted: str) -> str | None:
    return next((k for k in tables if str(k).strip().casefold() == wanted.casefold()), None)


def col(headers: list, *names: str) -> int:
    wanted = {x.casefold() for x in names}
    return next((i for i, h in enumerate(headers) if str(h).strip().casefold() in wanted), -1)


def norm_path(value: str) -> str:
    return str(value or "").replace("\\", "/").strip().strip("/").casefold()


def atomic_write(path: Path, data: dict) -> None:
    fd, tmp = tempfile.mkstemp(prefix=path.name + ".", suffix=".tmp", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
            f.write("\n")
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    finally:
        try:
            os.unlink(tmp)
        except FileNotFoundError:
            pass


def discover_remotes() -> list[str]:
    result = rclone("listremotes")
    if result.returncode:
        raise RuntimeError("Could not discover MEGA remotes: " + result.stderr[-1000:])
    pattern = re.compile(r"^" + re.escape(REMOTE_BASE) + r"\\d*$", re.I)
    names = [line.strip().rstrip(":") for line in result.stdout.splitlines()
             if pattern.fullmatch(line.strip().rstrip(":"))]
    names.sort(key=lambda n: (0 if n.casefold() == REMOTE_BASE.casefold() else 1,
                              int(re.search(r"(\\d+)$", n).group(1)) if re.search(r"(\\d+)$", n) else 0))
    if not names:
        raise RuntimeError(f"No remotes named {REMOTE_BASE}, {REMOTE_BASE}1, {REMOTE_BASE}2, ... were found.")
    return names


def list_folder(remote: str, folder: str) -> list[str]:
    result = rclone("lsf", f"{remote}:{folder}", "--recursive", "--files-only")
    if result.returncode:
        message = (result.stderr or result.stdout).casefold()
        # A missing folder on one MEGA account is a normal empty result. All
        # other errors fail closed so a temporary outage never deletes rows.
        if any(x in message for x in ("directory not found", "object not found", "doesn't exist", "not found:")):
            return []
        raise RuntimeError(f"Could not safely inspect {remote}:{folder}: {(result.stderr or result.stdout)[-1000:]}")
    return [line.strip().replace("\\", "/") for line in result.stdout.splitlines() if line.strip()]


def main() -> None:
    db = json.loads(DB_PATH.read_text(encoding="utf-8"))
    tables = db.get("tables") if isinstance(db, dict) else None
    if not isinstance(tables, dict) or not tables:
        raise SystemExit("Invalid or empty database.json; refusing to modify it.")

    pk, ck = table_key(tables, "PostPlan"), table_key(tables, "Credentials")
    if not pk or not ck:
        raise SystemExit("PostPlan or Credentials table is missing; refusing to modify the database.")
    post, creds = tables[pk], tables[ck]
    ph, pr = post.get("headers", []), post.get("rows", [])
    ch, cr = creds.get("headers", []), creds.get("rows", [])
    fi, si = col(ph, "File Name", "Filename", "File"), col(ph, "Status")
    ui, pi = col(ch, "MEGA_UPLOAD_FOLDER"), col(ch, "MEGA_PROCESSED_FOLDER")
    if fi < 0 or si < 0:
        raise SystemExit("PostPlan must contain File Name and Status columns; refusing to guess.")
    if ui < 0 and pi < 0:
        raise SystemExit("Credentials has no MEGA upload/processed folder columns; refusing to guess.")

    folders = set()
    for row in cr:
        for idx in (ui, pi):
            if idx >= 0 and idx < len(row) and str(row[idx] or "").strip():
                folders.add(str(row[idx]).strip().strip("/"))
    if not folders:
        raise SystemExit("No MEGA upload or processed folders were found in Credentials.")

    remotes = discover_remotes()
    found_names: set[str] = set()
    found_paths: set[str] = set()
    inspected = 0
    for remote in remotes:
        for folder in sorted(folders, key=str.casefold):
            files = list_folder(remote, folder)
            inspected += 1
            for rel in files:
                found_paths.add(norm_path(rel))
                found_names.add(PurePosixPath(rel).name.casefold())

    keep, missing = [], []
    skipped_status = 0
    for row_number, row in enumerate(pr, start=2):
        filename = str(row[fi] if fi < len(row) else "").strip()
        status = str(row[si] if si < len(row) else "").strip().casefold()
        # Do not touch completed, failed, claimed, processing, or uncertain
        # rows. Only empty/pending/queued rows are candidates for cleanup.
        if status not in ("", "pending", "queued", "ready", "not posted"):
            keep.append(row)
            skipped_status += 1
            continue
        if not filename:
            keep.append(row)
            continue
        normalized = norm_path(filename)
        basename = PurePosixPath(filename.replace("\\", "/")).name.casefold()
        exists = normalized in found_paths or basename in found_names
        if exists:
            keep.append(row)
        else:
            missing.append({"row": row_number, "file": filename, "status": status or "blank"})

    if missing:
        post["rows"] = keep
        atomic_write(DB_PATH, db)

    summary = {
        "remotes": remotes,
        "folders": sorted(folders),
        "remoteFolderChecks": inspected,
        "postPlanBefore": len(pr),
        "postPlanAfter": len(keep),
        "missingRowsDeleted": len(missing),
        "rowsKept": len(keep),
        "nonPendingRowsProtected": skipped_status,
        "missing": missing,
    }
    Path("reconcile-summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({k: v for k, v in summary.items() if k != "missing"}, indent=2))
    if missing:
        print("Removed PostPlan rows whose files were absent from every scanned MEGA remote/folder:")
        for item in missing[:100]:
            print(f"  row {item['row']}: {item['file']}")
        if len(missing) > 100:
            print(f"  ... and {len(missing)-100} more (see reconcile-summary.json).")
    else:
        print("No missing pending PostPlan files found; database left unchanged.")


if __name__ == "__main__":
    main()
