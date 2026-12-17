#!/usr/bin/env python3
"""Pre-assign configured proxies sequentially before parallel account batches.

This uses the poster's existing Settings/Credentials proxy policy unchanged.
Doing it once against the shared baseline prevents independent runners from
choosing the same initially-free proxy from stale copies of Proxies.
"""
from __future__ import annotations
import os
import sys

start = int(os.environ["START_ROW"])
end = int(os.environ["END_ROW"])
if start < 1 or end < start:
    raise SystemExit("Invalid Credentials row range.")

import bsky_poster_mega as poster

core = poster.load_core_data(force=True)
headers = poster.hmap(core["creds"])
handle_col = headers.get("BSKY_HANDLE")
if handle_col is None:
    raise SystemExit("Credentials is missing the BSKY_HANDLE column.")

assigned = 0
skipped = 0
for row in range(start, end + 1):
    handle = poster.cell(core["creds"], row + 1, handle_col)
    if not str(handle or "").strip():
        print(f"Row {row}: empty handle; skipping proxy pre-assignment.")
        skipped += 1
        continue

    os.environ["ACCOUNT_ROW"] = str(row)
    poster.ACCOUNT_ROW = row
    poster._account_config = None
    poster._core_cache = None
    poster._plan_cache = None
    if hasattr(poster, "_post_plan_cache"):
        poster._post_plan_cache = None
    poster._proxies_cache = {"t": 0.0, "values": None}

    poster._startup_checks()
    cfg = poster._cfg()
    if not cfg.get("use_proxy", True):
        print(f"Row {row} ({handle}): proxy disabled by Settings; leaving direct connection.")
        continue

    proxy_url = poster.ensure_account_proxy(cfg)
    if proxy_url:
        print(f"Row {row} ({handle}): proxy assignment prepared.")
        assigned += 1
    else:
        print(f"Row {row} ({handle}): no proxy assigned (PROXY_REQUIRED is false).")

print(f"Proxy pre-assignment complete: {assigned} assigned, {skipped} empty rows skipped.")
