#!/usr/bin/env python3
"""Create the Cloudflare D1-backed poster from the tested MEGA-compatible poster."""
from pathlib import Path
src=Path("bsky_poster_mega.py")
out=Path("bsky_poster_d1.py")
text=src.read_text(encoding="utf-8")
old="from mega_storage import build_sheets_client, HttpError, load_encrypted_session, save_encrypted_session"
new="from d1_storage import build_sheets_client, HttpError, load_encrypted_session, save_encrypted_session"
if text.count(old)!=1: raise SystemExit("Expected exactly one MEGA storage import; refusing to generate D1 poster.")
text=text.replace(old,new,1)
text=text.replace("MEGA JSON database","Cloudflare D1 database").replace("Mega JSON storage","Cloudflare D1 API")
out.write_text(text,encoding="utf-8")
print("Generated bsky_poster_d1.py")
