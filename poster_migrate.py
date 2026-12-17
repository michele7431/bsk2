#!/usr/bin/env python3
"""Generate a Google-Sheets-free poster backed by Mega JSON and reusable sessions."""
import argparse
import pathlib
import re
import sys

IMPORT_BLOCK = "from mega_storage import build_sheets_client, HttpError, load_encrypted_session, save_encrypted_session\n"
INIT_BLOCK = '''GOOGLE_SHEET_ID = os.getenv("GOOGLE_SHEET_ID", "mega-json-local")
GOOGLE_APPLICATION_CREDENTIALS = ""
SHEETS_RETRY_BUDGET_SECONDS = get_int_env("SHEETS_RETRY_BUDGET_SECONDS", 240)
SHEETS_MAX_BACKOFF_SECONDS = get_int_env("SHEETS_MAX_BACKOFF_SECONDS", 60)
START_JITTER_MAX_SECONDS = get_int_env("START_JITTER_MAX_SECONDS", 45)
SHEETS_CALL_PACING_SECONDS = _parse_plain_float(os.getenv("SHEETS_CALL_PACING_SECONDS"), 0.0)

_service = None
_sheets = None

def _build_sheets_client():
    global _service, _sheets
    _service = build_sheets_client()
    _sheets = _service.spreadsheets()

_build_sheets_client()
'''

SESSION_HELPER = r"""
def _login_with_reusable_session(client, handle, app_password):
    # Restore a Fernet-encrypted atproto session; use app password only to bootstrap/recover.
    key = os.getenv("SESSION_ENCRYPTION_KEY", "").strip()
    if not key:
        raise RuntimeError("SESSION_ENCRYPTION_KEY is required for persistent session login")

    def persist_session(event, session):
        if event in (SessionEvent.CREATE, SessionEvent.REFRESH):
            save_encrypted_session(handle, session.export(), key)
            print(f"Encrypted Bluesky session saved for {handle}.")

    client.on_session_change(persist_session)
    saved_session = None
    try:
        saved_session = load_encrypted_session(handle, key)
    except Exception as exc:
        print(f"Stored session for {handle} could not be decrypted; will bootstrap a new session: {exc}")

    if saved_session:
        try:
            client.login(session_string=saved_session)
            print(f"Reused saved Bluesky session for {handle}.")
            return
        except Exception as exc:
            print(f"Saved session for {handle} is no longer valid; falling back to app-password bootstrap: {type(exc).__name__}: {exc}")

    if not app_password:
        raise RuntimeError(f"No valid saved session and no BSKY_APP_PW bootstrap value for {handle}.")
    client.login(handle, app_password)
"""

def migrate(source: str) -> str:
    old_imports = "from google.oauth2 import service_account\nfrom googleapiclient.discovery import build\nfrom googleapiclient.errors import HttpError\n"
    if source.count(old_imports) != 1:
        raise ValueError("Expected Google API import block exactly once.")
    source = source.replace(old_imports, IMPORT_BLOCK, 1)
    source = source.replace("from atproto import Client, models", "from atproto import Client, models, SessionEvent", 1)

    pattern = re.compile(r'GOOGLE_SHEET_ID\s*=\s*get_env\("GOOGLE_SHEET_ID"\).*?\n_build_sheets_client\(\)\n', re.S)
    match = pattern.search(source)
    if not match:
        raise ValueError("Expected Google Sheets client initialization block not found.")
    source = source[:match.start()] + INIT_BLOCK + source[match.end():]

    if source.count('client.login(handle, cfg["app_pw"])') != 1:
        raise ValueError("Expected exactly one Bluesky password-login call.")
    if source.count("def run_once():") != 1:
        raise ValueError("Expected exactly one run_once function.")
    source = source.replace("def run_once():", SESSION_HELPER + "\n\ndef run_once():", 1)
    source = source.replace('client.login(handle, cfg["app_pw"])', '_login_with_reusable_session(client, handle, cfg["app_pw"])', 1)
    source = source.replace("Google Sheets", "Mega JSON storage").replace("Google Sheet", "Mega JSON database")
    return source

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", default="bsky_poster.py")
    parser.add_argument("--output", default="bsky_poster_mega.py")
    args = parser.parse_args()
    src_path = pathlib.Path(args.source)
    out_path = pathlib.Path(args.output)
    if not src_path.is_file():
        parser.error(f"source file not found: {src_path}")
    try:
        migrated = migrate(src_path.read_text(encoding="utf-8"))
    except Exception as exc:
        print(f"MIGRATION FAILED: {exc}", file=sys.stderr)
        return 2
    out_path.write_text(migrated, encoding="utf-8")
    print(f"Migrated Google-Sheets-free poster written: {out_path}")
    return 0

if __name__ == "__main__":
    raise SystemExit(main())
