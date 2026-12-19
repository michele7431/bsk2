#!/usr/bin/env python3
"""Synchronize the canonical MEGA JSON database into the Worker primary store."""
import json
import os
from pathlib import Path
import requests

src = Path(os.getenv("MEGA_DB_PATH", "database.json"))
base = os.environ["POSTER_API_URL"].rstrip("/")
key = os.environ["POSTER_API_KEY"]
if not src.is_file():
    raise SystemExit(f"Missing source database: {src}")
data = json.loads(src.read_text(encoding="utf-8"))
if not isinstance(data.get("tables"), dict):
    raise SystemExit("Expected a tables object; refusing sync.")
for name, table in data["tables"].items():
    if not isinstance(table, dict) or not isinstance(table.get("headers"), list) or not isinstance(table.get("rows"), list):
        raise SystemExit(f"Invalid table {name}; refusing sync.")
print("Validated source database:")
for name, table in data["tables"].items():
    print(f" {name}: {len(table['rows'])} rows")
if os.getenv("CONFIRM_STORAGE_SYNC", os.getenv("CONFIRM_KV_SYNC", os.getenv("CONFIRM_D1_IMPORT", ""))).lower() != "true":
    raise SystemExit("Set CONFIRM_STORAGE_SYNC=true to authorize sync.")

response = requests.post(
    base + "/api/admin/sync",
    json=data,
    headers={"X-API-Key": key},
    timeout=600,
)
if not response.ok:
    raise SystemExit(f"Worker database sync failed {response.status_code}: {response.text[:1200]}")
sync_result = response.json()
print("Worker storage sync:", sync_result)
if sync_result.get("fallbackTables"):
    print("NOTICE: These tables are safely served from KV overflow and will be promoted on a later recovery run:", ", ".join(sync_result["fallbackTables"]))

verify = requests.get(base + "/api/admin/export", headers={"X-API-Key": key}, timeout=600)
if not verify.ok:
    raise SystemExit(f"Verification export failed: {verify.status_code}: {verify.text[:500]}")
actual = verify.json().get("tables", {})
for name, table in data["tables"].items():
    if name not in actual or actual[name]["headers"] != table["headers"] or actual[name]["rows"] != table["rows"]:
        raise SystemExit(f"Verification mismatch in {name}; keep MEGA source unchanged.")
print("SUCCESS: Worker database tables match the MEGA source exactly.")
