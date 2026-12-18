#!/usr/bin/env python3
"""Validate and import the canonical MEGA JSON database into Cloudflare D1."""
import json,os,requests
from pathlib import Path
src=Path(os.getenv("MEGA_DB_PATH","database.json"))
base=os.environ["POSTER_API_URL"].rstrip("/")
key=os.environ["POSTER_API_KEY"]
if not src.is_file():raise SystemExit(f"Missing source database: {src}")
data=json.loads(src.read_text(encoding="utf-8"))
if not isinstance(data.get("tables"),dict):raise SystemExit("Expected a tables object; refusing import.")
for n,t in data["tables"].items():
 if not isinstance(t,dict) or not isinstance(t.get("headers"),list) or not isinstance(t.get("rows"),list):raise SystemExit(f"Invalid table {n}; refusing import.")
print("Validated source database:")
for n,t in data["tables"].items():print(f" {n}: {len(t['rows'])} rows")
if os.getenv("CONFIRM_D1_IMPORT","").lower()!="true":raise SystemExit("Set CONFIRM_D1_IMPORT=true to authorize import.")
r=requests.post(base+"/api/admin/import",json=data,headers={"X-API-Key":key},timeout=600)
if not r.ok:raise SystemExit(f"Import failed {r.status_code}: {r.text[:1000]}")
print(r.json())
v=requests.get(base+"/api/admin/export",headers={"X-API-Key":key},timeout=600)
if not v.ok:raise SystemExit(f"Verification export failed: {v.status_code}")
actual=v.json().get("tables",{})
for n,t in data["tables"].items():
 if n not in actual or actual[n]["headers"]!=t["headers"] or actual[n]["rows"]!=t["rows"]:raise SystemExit(f"Verification mismatch in {n}; keep MEGA source unchanged.")
print("SUCCESS: D1 rows and headers match MEGA source exactly.")
