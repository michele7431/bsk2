#!/usr/bin/env python3
"""
Bluesky auto-poster (GitHub Actions + Google Colab compatible)

Coordination data (Credentials / Settings / PostPlan / LinkPlan / Report)
lives in a Google Sheet, read/written via the Sheets API v4. Media files
(images/videos) live on Mega, accessed via rclone.

MULTIPLE MEGA ACCOUNTS (NEW)
────────────────────────────
rclone.conf can hold several Mega remotes: mega1, mega2, mega3, ...
Files are posted from mega1 first. Only when mega1 has NO more postable
file (for image AND video) does the script move on to mega2, then mega3...
Every Mega account must use the SAME folder names (MEGA_UPLOAD_FOLDER /
MEGA_PROCESSED_FOLDER from the Credentials sheet). Posted files are moved
to the processed folder of the SAME Mega account they came from.

  Auto-detect : every remote named  <RCLONE_REMOTE_NAME><number>
                (default base "mega" -> mega, mega1, mega2 ...), ordered
                by number.
  Explicit    : RCLONE_REMOTE_NAMES="mega1,mega2,mega3"  (env var)

HASHTAGS FROM POSTPLAN (NEW)
────────────────────────────
PostPlan columns:  File Name | Caption | hashtags | status
If the row has hashtags they are used for that post. If Credentials HASHTAGS
is empty, the matching PostPlan/LinkPlan row hashtags are always used,
even when HASHTAGS_FROM_SHEET=false. Otherwise the setting controls whether
sheet hashtags override the account's HASHTAGS column / hashtags.txt.

NO ACCOUNT LOCKING
──────────────────
The old LOCKED_BY / LOCKED_AT per-account lock has been removed. Running a
row never checks or writes any lock, so it can never be skipped because of
a previous run (e.g. a different Colab session). You are responsible for
not running the same account row in two places at the same time.

(Posting is still safe against double-posting the same file/row: media
files are "claimed" on Mega and LinkPlan rows are "claimed" in the sheet.)

COLAB USAGE
───────────
  # Run forever (one account)
  python bsky_poster.py

  # Run only one cycle then exit
  python bsky_poster.py --once

  # Run rows 23 to 31 sequentially (one cycle each)
  python bsky_poster.py --rows 23-31

  # Run rows 23 to 31, each account for 25 minutes
  python bsky_poster.py --rows 23-31 --minutes 25

  Required env vars:
    ACCOUNT_ROW, GOOGLE_SHEET_ID, GOOGLE_APPLICATION_CREDENTIALS,
    RCLONE_CONFIG_PATH, RCLONE_REMOTE_NAME (optional: RCLONE_REMOTE_NAMES)

QUOTA / RATE-LIMIT DESIGN
────────────────────────────
Google Sheets API quotas are per-minute. This file minimizes call count:
Credentials + Settings + Report are fetched in ONE batchGet per cycle, and
PostPlan/LinkPlan in a second batchGet. Writes use batchUpdate.
"""

import http.client
import io
import json
import os
import random
import re
import socket
import ssl
import subprocess
import sys
import tempfile
import time
import traceback
import uuid
from datetime import datetime
from urllib.parse import urljoin

import grapheme          # correct Bluesky grapheme counting
import requests
from bs4 import BeautifulSoup
from atproto import Client, models
from atproto_client.utils import TextBuilder
from atproto_client.request import Request as AtprotoRequest

from google.oauth2 import service_account
from googleapiclient.discovery import build
from googleapiclient.errors import HttpError

RUN_TAG      = os.getenv("GITHUB_RUN_ID") or f"{socket.gethostname()}-{uuid.uuid4().hex[:8]}"
CLAIM_PREFIX = "CLAIMED_"

# Only used by discover / auto row assignment (ASSIGNED_REPO), NOT for locking.
CURRENT_REPO = os.getenv("GITHUB_REPOSITORY") or f"local-{socket.gethostname()}"

# ═══════════════════════════════════════════════════════════════════════════
#  ENV / VALUE PARSING HELPERS
# ═══════════════════════════════════════════════════════════════════════════

def get_env(name, required=True, default=""):
    v = os.getenv(name)
    if v is None or not v.strip():
        if required:
            raise RuntimeError(f"Missing required env var: {name}")
        return default
    return v.strip()

def _parse_bool(raw, default=False):
    if raw is None or not str(raw).strip():
        return default
    return str(raw).strip().lower() in ("1", "true", "yes", "on")

def _parse_pct(raw, default):
    if raw is None or not str(raw).strip():
        return default
    raw = str(raw).strip().rstrip("%")
    try:
        v = float(raw)
        return v / 100.0 if v > 1 else v
    except ValueError:
        return default

def _parse_plain_float(raw, default):
    if raw is None or not str(raw).strip():
        return default
    try:
        return float(str(raw).strip())
    except ValueError:
        return default

def _parse_int(raw, default):
    if raw is None or not str(raw).strip():
        return default
    try:
        return max(1, int(str(raw).strip()))
    except ValueError:
        return default

def get_bool_env(name, default=False):
    return _parse_bool(os.getenv(name), default)

def get_float_env(name, default):
    return _parse_pct(os.getenv(name), default)

def get_int_env(name, default):
    return _parse_int(os.getenv(name), default)


# ═══════════════════════════════════════════════════════════════════════════
#  STATIC WORKFLOW KNOBS
# ═══════════════════════════════════════════════════════════════════════════

ACCOUNT_ROW = get_int_env("ACCOUNT_ROW", 1)   # 1-based data row (header is row 1 in the sheet)

RCLONE_CONFIG_PATH = get_env("RCLONE_CONFIG_PATH", required=False) or "rclone.conf"
RCLONE_REMOTE_NAME = get_env("RCLONE_REMOTE_NAME", required=False) or "mega"

CREDS_TAB    = "Credentials"
SETTINGS_TAB = "Settings"
REPORT_TAB   = "Report"
POST_ANALYTICS_TAB = "PostAnalytics"
PROXIES_TAB  = "Proxies"
HASHTAG_TAB  = "HashTag"

SKIP_STATUS_MARKERS = ("banned", "suspended", "taken down", "auth failed")

REPORT_HEADER = ["Timestamp (UTC)", "Handle", "Followers", "Gained", "Top Post", "Engagement", "Status"]
POST_ANALYTICS_HEADER = [
    "Snapshot UTC", "Handle", "Followers at snapshot", "Post URI", "Post URL",
    "Post created UTC", "Full caption", "Hashtags", "Likes", "Replies",
    "Reposts", "Quotes", "Engagement", "Saves"
]

CREDENTIALS_HEADER = [
    "BSKY_HANDLE", "BSKY_APP_PW", "HASHTAGS",
    "MEGA_UPLOAD_FOLDER", "MEGA_PROCESSED_FOLDER",
    "LINK_URL", "LINK_DISPLAY_TEXT",
    "ACCOUNT_STATUS", "ACCOUNT_STATUS_AT",
    "ASSIGNED_REPO", "ASSIGNED_STATUS", "ASSIGNED_AT",
    "PROXY_IP", "PROXY_PORT", "PROXY_ASSIGNED_AT",
    "VIDEO_COUNT_TODAY", "VIDEO_COUNT_DATE", "AUTO_HASHTAGS",
]

PROXIES_BASE_HEADER = ["IP", "Port", "ResponseTime(s)", "Status"]
PROXY_TRACKING_COLUMNS = ["Status", "ASSIGNED_TO", "ASSIGNED_AT", "LAST_CHECKED", "LAST_CHECK_OK"]

DEFAULT_SETTINGS = [
    ("IMAGE_RATIO", "0.60"),
    ("IMAGES_ROOT_FOLDER", "images"),
    ("IMAGES_PER_POST", "1"),
    ("VIDEO_RATIO", "0.40"),
    ("LINK_RATIO", "0.0"),
    ("AUTO_LINK_PLAN_ENABLED", "true"),
    ("AUTO_LINK_PLAN_RATIO", "0.20"),
    ("AUTO_HASHTAGS_FROM_TAB", "false"),
    ("HASHTAGS_ENABLED_IMAGE", "true"),
    ("HASHTAGS_ENABLED_VIDEO", "false"),
    ("HASHTAGS_ENABLED_LINK", "true"),
    # Use the 'hashtags' column of PostPlan / LinkPlan when a row has one
    ("HASHTAGS_FROM_SHEET", "true"),
    ("LINK_ENABLED_IMAGE", "true"),
    ("LINK_ENABLED_VIDEO", "true"),
    ("LINK_PERCENTAGE", "1.0"),
    ("MAX_IMAGE_MB", "2.0"),
    ("CAPTION_ENABLED", "true"),
    ("AUTO_CAPTION_ENABLED_LINK", "true"),
    ("PREVIEW_FETCH_TIMEOUT", "15"),
    ("MAX_THUMB_MB", "1.0"),
    ("ENABLE_REPORT", "true"),
    ("REPORT_TIMES_PER_DAY", "1"),
    ("TOP_POSTS_COUNT", "1"),
    ("TOP_POSTS_WITHIN", "100"),
    ("POST_PLAN_SHEET_NAME", "PostPlan"),
    ("LINK_PLAN_SHEET_NAME", "LinkPlan"),
    ("LOOP_INTERVAL_SECONDS", "1800"),
    ("MAX_ACCOUNTS_PER_RUN", ""),
    ("USE_PROXY", "true"),
    ("PROXY_REQUIRED", "true"),
    ("PROXY_CHECK_TIMEOUT_SECONDS", "10"),
    # Video daily limit: 0 = unlimited.
    ("MAX_VIDEOS_PER_DAY", "0"),
    # "rich" | "plain" | "random"
    ("LINK_STYLE", "random"),
    ("LINK_DISPLAY_TEXT_ONLY", "false"),
    ("LINK_ON_NEW_LINE", "true"),
    # ── Caption mode: custom | sheet | mixed ──
    ("CAPTION_MODE", "custom"),
    ("CAPTION_SHEET_PERCENTAGE", "50"),
    ("CAPTION_FALLBACK_TO_CUSTOM", "true"),
    # ── Profile setup (from Profiledata tab) ──
    ("PROFILE_SETUP_ENABLED", "false"),
    ("PROFILE_COVER_ENABLED", "false"),
    ("PROFILE_FORCE_SETUP", "false"),
    ("PROFILE_MATCH_BY_FULLNAME", "true"),
    ("PROFILE_PRONOUNS_ENABLED", "true"),
    ("PROFILE_PRONOUNS", "she/her"),
    ("PROFILE_LINK_ENABLED", "false"),
    ("PROFILE_IMAGES_FOLDER", "recipe_images"),
    ("PROFILEDATA_SHEET_NAME", "Profiledata"),
    # ── Link-card preview source: og = the link's own Open Graph card
    #    (title/description/image generated automatically, we WAIT for it),
    #    custom = thumbnail from a Mega image, mixed = random per post ──
    ("LINK_PREVIEW_MODE", "og"),
    ("LINK_PREVIEW_CUSTOM_PERCENTAGE", "50"),
    ("LINK_PREVIEW_CUSTOM_FOLDER", "recipe_images"),
    ("LINK_PREVIEW_WAIT_SECONDS", "90"),
    ("LINK_PREVIEW_WAIT_INTERVAL", "10"),
    ("LINK_PREVIEW_ON_TIMEOUT", "post_anyway"),
    ("PIN_PREVIEW_MODE", "og"),
    ("PIN_PREVIEW_ENABLED", "false"),
    ("PIN_PREVIEW_FOLDER", "recipe_images"),
    # Initial OG attempt plus this many retries before using account Profiledata.
    ("PIN_PREVIEW_OG_RETRIES", "2"),
]

POSTED_STATUS_VALUE = "posted"
ASSIGN_STATUS_IN_USE = "In Use"

_URL_RE     = re.compile(r"https?://\S+")
_MENTION_RE = re.compile(r"@\S+")

REQUEST_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/webp,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
}

CARDYB_EXTRACT_URL = "https://cardyb.bsky.app/v1/extract"
LINK_PREVIEW_MAX_RETRIES = 3
LINK_PREVIEW_RETRY_DELAY = 2

DEFAULT_LOOP_INTERVAL_SECONDS = 1800

PROXY_CHECK_URL = "https://bsky.social/xrpc/com.atproto.server.describeServer"


# ═══════════════════════════════════════════════════════════════════════════
#  RCLONE HELPERS (media files only — images/videos on Mega)
#  Multiple Mega accounts: mega1, mega2, mega3 ... (filled in that order)
# ═══════════════════════════════════════════════════════════════════════════

def _rclone_run(args, timeout=120):
    return subprocess.run(
        ["rclone", "--config", RCLONE_CONFIG_PATH] + args,
        capture_output=True, text=True, timeout=timeout,
    )


_MEGA_REMOTES_CACHE = None


def _remote_sort_key(name, base):
    m = re.match(r"^" + re.escape(base) + r"(\d*)$", name, re.IGNORECASE)
    if not m:
        return (10**9, name)
    return (int(m.group(1)) if m.group(1) else 0, name)


def get_mega_remotes(force=False):
    """Ordered list of rclone remote names to use (mega1 first).

    1) RCLONE_REMOTE_NAMES="mega1,mega2,mega3" if set, else
    2) every remote in rclone.conf called <base> or <base><number>
       (base = RCLONE_REMOTE_NAME, default 'mega'), sorted by number, else
    3) just [RCLONE_REMOTE_NAME]."""
    global _MEGA_REMOTES_CACHE
    if _MEGA_REMOTES_CACHE is not None and not force:
        return _MEGA_REMOTES_CACHE

    explicit = get_env("RCLONE_REMOTE_NAMES", required=False)
    names = []
    if explicit:
        names = [n.strip().rstrip(":") for n in explicit.split(",") if n.strip()]
    else:
        found = []
        try:
            res = _rclone_run(["listremotes"], timeout=30)
            found = [l.strip().rstrip(":") for l in res.stdout.splitlines() if l.strip()]
        except Exception as exc:
            print(f"Warning: could not list rclone remotes: {exc}")
        pat = re.compile(r"^" + re.escape(RCLONE_REMOTE_NAME) + r"\d*$", re.IGNORECASE)
        names = sorted([n for n in found if pat.match(n)],
                       key=lambda n: _remote_sort_key(n, RCLONE_REMOTE_NAME))

    if not names:
        names = [RCLONE_REMOTE_NAME]

    _MEGA_REMOTES_CACHE = names
    print(f"Mega remotes (used in this order): {', '.join(names)}")
    return names


def rclone_list_files(remote_folder):
    result = _rclone_run(["lsf", remote_folder, "--files-only"])
    if result.returncode != 0:
        # Album folders are distributed across several MEGA remotes. A folder
        # that is absent from one remote is an expected "no match", not an
        # operational warning; continue searching the remaining remotes quietly.
        error_text = (result.stderr or result.stdout or "").strip()
        error_lower = error_text.casefold()
        missing_folder_markers = (
            "directory not found",
            "directory does not exist",
            "folder not found",
            "path not found",
            "object not found",
            "doesn't exist",
            "does not exist",
        )
        if any(marker in error_lower for marker in missing_folder_markers):
            return []
        print(f"Warning: rclone lsf failed for '{remote_folder}': {error_text[-300:]}")
        return []
    return [line.strip() for line in result.stdout.splitlines() if line.strip()]

def rclone_claim(remote_folder, name):
    claimed_name = f"{CLAIM_PREFIX}{RUN_TAG}__{name}"
    result = _rclone_run(["moveto", f"{remote_folder}/{name}", f"{remote_folder}/{claimed_name}"])
    return claimed_name if result.returncode == 0 else None

def rclone_download(remote_folder, filename, local_path, timeout=120):
    result = _rclone_run(["copyto", f"{remote_folder}/{filename}", local_path], timeout=timeout)
    return result.returncode == 0

def rclone_move(src, dst, timeout=120):
    result = _rclone_run(["moveto", src, dst], timeout=timeout)
    return result.returncode == 0


# ═══════════════════════════════════════════════════════════════════════════
#  GOOGLE SHEETS: LOW-LEVEL CLIENT + QUOTA-AWARE RETRY WRAPPER
# ═══════════════════════════════════════════════════════════════════════════

GOOGLE_SHEET_ID                 = get_env("GOOGLE_SHEET_ID")
GOOGLE_APPLICATION_CREDENTIALS  = get_env("GOOGLE_APPLICATION_CREDENTIALS", required=False) or "google_creds.json"
SHEETS_RETRY_BUDGET_SECONDS     = get_int_env("SHEETS_RETRY_BUDGET_SECONDS", 240)
SHEETS_MAX_BACKOFF_SECONDS      = get_int_env("SHEETS_MAX_BACKOFF_SECONDS", 60)
START_JITTER_MAX_SECONDS        = get_int_env("START_JITTER_MAX_SECONDS", 45)
SHEETS_CALL_PACING_SECONDS      = _parse_plain_float(os.getenv("SHEETS_CALL_PACING_SECONDS"), 0.3)

_SCOPES = ["https://www.googleapis.com/auth/spreadsheets"]
_creds  = service_account.Credentials.from_service_account_file(
    GOOGLE_APPLICATION_CREDENTIALS, scopes=_SCOPES
)
_service = None
_sheets  = None


def _build_sheets_client():
    """(Re)build the googleapiclient service. Called at import and again
    after a network-level error (stale keep-alive connection after a long
    sleep)."""
    global _service, _sheets
    _service = build("sheets", "v4", credentials=_creds, cache_discovery=False)
    _sheets  = _service.spreadsheets()


_build_sheets_client()

_NETWORK_TRANSIENT_EXCEPTIONS = (
    ssl.SSLError,
    ConnectionError,
    http.client.HTTPException,
    TimeoutError,
    socket.timeout,
    socket.error,
    OSError,
)


def _is_quota_error(exc):
    if not isinstance(exc, HttpError):
        return False
    status = getattr(exc.resp, "status", None)
    body = ""
    try:
        body = exc.content.decode("utf-8", "ignore") if isinstance(exc.content, bytes) else str(exc.content)
    except Exception:
        body = str(exc)
    return (
        status == 429
        or "RESOURCE_EXHAUSTED" in body
        or "rateLimitExceeded" in body
        or "Quota exceeded" in body
        or "quotaExceeded" in body
    )


def sheets_call(request_factory, budget_seconds=None):
    """Run a Sheets API request with exponential backoff + jitter on quota
    errors, transient 5xx, and raw network/SSL errors. `request_factory`
    MUST be a zero-arg callable that builds the request fresh each attempt
    (so a rebuilt client is picked up on retry)."""
    budget = budget_seconds if budget_seconds is not None else SHEETS_RETRY_BUDGET_SECONDS
    start = time.time()
    attempt = 0
    while True:
        try:
            result = request_factory().execute()
            if SHEETS_CALL_PACING_SECONDS > 0:
                time.sleep(SHEETS_CALL_PACING_SECONDS)
            return result
        except HttpError as exc:
            status = getattr(exc.resp, "status", None)
            transient = _is_quota_error(exc) or status in (408, 429, 500, 502, 503, 504)
            if not transient:
                raise
            attempt += 1
            elapsed = time.time() - start
            if elapsed > budget:
                print(f"[sheets] giving up after {attempt} attempts / {elapsed:.0f}s "
                      f"(still hitting {'quota' if _is_quota_error(exc) else f'HTTP {status}'}).")
                raise
            delay = min(SHEETS_MAX_BACKOFF_SECONDS, 2 * (2 ** (attempt - 1))) + random.uniform(0, 1.5)
            kind = "quota" if _is_quota_error(exc) else f"HTTP {status}"
            print(f"[sheets] {kind} error (attempt {attempt}, {elapsed:.0f}s elapsed) — "
                  f"retrying in {delay:.1f}s…")
            time.sleep(delay)
        except _NETWORK_TRANSIENT_EXCEPTIONS as exc:
            attempt += 1
            elapsed = time.time() - start
            if elapsed > budget:
                print(f"[sheets] giving up after {attempt} attempts / {elapsed:.0f}s "
                      f"(still hitting network error: {exc!r}).")
                raise
            delay = min(SHEETS_MAX_BACKOFF_SECONDS, 2 * (2 ** (attempt - 1))) + random.uniform(0, 1.5)
            print(f"[sheets] network/connection error (attempt {attempt}, {elapsed:.0f}s elapsed): "
                  f"{exc!r} — rebuilding client and retrying in {delay:.1f}s…")
            try:
                _build_sheets_client()
            except Exception as rebuild_exc:
                print(f"[sheets] warning: failed to rebuild client ({rebuild_exc}); will retry anyway.")
            time.sleep(delay)


def qrange(tab, a1):
    safe = tab.replace("'", "''")
    return f"'{safe}'!{a1}"


def col_letter(n):
    letters = ""
    while n > 0:
        n, r = divmod(n - 1, 26)
        letters = chr(65 + r) + letters
    return letters


def sheets_get_batch(ranges):
    return sheets_call(
        lambda: _sheets.values().batchGet(
            spreadsheetId=GOOGLE_SHEET_ID, ranges=ranges,
            valueRenderOption="UNFORMATTED_VALUE",
        )
    )


def sheets_get(rng):
    return sheets_call(
        lambda: _sheets.values().get(
            spreadsheetId=GOOGLE_SHEET_ID, range=rng,
            valueRenderOption="UNFORMATTED_VALUE",
        )
    )


def sheets_update(rng, values):
    return sheets_call(
        lambda: _sheets.values().update(
            spreadsheetId=GOOGLE_SHEET_ID, range=rng,
            valueInputOption="USER_ENTERED", body={"values": values},
        )
    )


def sheets_batch_update_values(data):
    """data: list of {'range': A1_range, 'values': [[...]]}. One HTTP call."""
    if not data:
        return None
    return sheets_call(
        lambda: _sheets.values().batchUpdate(
            spreadsheetId=GOOGLE_SHEET_ID,
            body={"valueInputOption": "USER_ENTERED", "data": data},
        )
    )


def sheets_append(rng, values):
    return sheets_call(
        lambda: _sheets.values().append(
            spreadsheetId=GOOGLE_SHEET_ID, range=rng,
            valueInputOption="USER_ENTERED", insertDataOption="INSERT_ROWS",
            body={"values": values},
        )
    )


def sheets_existing_titles():
    meta = sheets_call(
        lambda: _sheets.get(spreadsheetId=GOOGLE_SHEET_ID, fields="sheets.properties.title")
    )
    return {s["properties"]["title"] for s in meta.get("sheets", [])}


REQUIRED_TABS = {
    CREDS_TAB:    CREDENTIALS_HEADER,
    SETTINGS_TAB: ["KEY", "VALUE"],
    REPORT_TAB:   REPORT_HEADER,
    POST_ANALYTICS_TAB: POST_ANALYTICS_HEADER,
    PROXIES_TAB:  PROXIES_BASE_HEADER,
    HASHTAG_TAB:  ["hashtags", "count", "likes", "seed", "status"],
}


def ensure_required_tabs():
    """Check that Credentials/Settings/Report/Proxies tabs exist (matching
    case/whitespace-insensitively); create any that are missing."""
    existing = sheets_existing_titles()
    existing_norm = {str(t).strip().lower() for t in existing}

    header_writes = []
    for tab, header in REQUIRED_TABS.items():
        if tab.strip().lower() in existing_norm:
            continue
        try:
            sheets_call(
                lambda t=tab: _sheets.batchUpdate(
                    spreadsheetId=GOOGLE_SHEET_ID,
                    body={"requests": [{"addSheet": {"properties": {"title": t}}}]},
                )
            )
            header_writes.append({"range": qrange(tab, "A1"), "values": [header]})
            print(f"Created missing tab: {tab}")
        except HttpError as exc:
            body = ""
            try:
                body = exc.content.decode("utf-8", "ignore") if isinstance(exc.content, bytes) else str(exc.content)
            except Exception:
                body = str(exc)
            if "already exists" in body:
                print(f"Note: tab '{tab}' already exists (under a slightly different name/case) — skipping creation.")
            else:
                raise
    if header_writes:
        sheets_batch_update_values(header_writes)


def ensure_grid_capacity(tab, min_cols=None, min_rows=None):
    """Grow a tab's grid so writes beyond current limits don't fail with
    'exceeds grid limits'."""
    meta = sheets_call(
        lambda: _sheets.get(
            spreadsheetId=GOOGLE_SHEET_ID,
            fields="sheets.properties(sheetId,title,gridProperties)",
        )
    )
    want = tab.strip().lower()
    props = None
    for s in meta.get("sheets", []):
        if str(s["properties"]["title"]).strip().lower() == want:
            props = s["properties"]
            break
    if props is None:
        return

    sheet_id = props["sheetId"]
    grid = props.get("gridProperties", {})
    cur_cols = grid.get("columnCount", 26)
    cur_rows = grid.get("rowCount", 1000)

    requests_ = []
    if min_cols and cur_cols < min_cols:
        requests_.append({"appendDimension": {
            "sheetId": sheet_id, "dimension": "COLUMNS",
            "length": min_cols - cur_cols,
        }})
    if min_rows and cur_rows < min_rows:
        requests_.append({"appendDimension": {
            "sheetId": sheet_id, "dimension": "ROWS",
            "length": min_rows - cur_rows,
        }})
    if not requests_:
        return

    sheets_call(
        lambda: _sheets.batchUpdate(
            spreadsheetId=GOOGLE_SHEET_ID, body={"requests": requests_}
        )
    )
    print(f"Expanded grid of '{tab}' "
          f"(cols {cur_cols}→{max(cur_cols, min_cols or 0)}, "
          f"rows {cur_rows}→{max(cur_rows, min_rows or 0)}).")


def ensure_extra_columns(tab, required_headers):
    """Append any missing headers as trailing columns. Never touches
    existing columns/data."""
    res = sheets_get(qrange(tab, "1:1"))
    rows = res.get("values", [])
    existing_header = rows[0] if rows else []
    existing_upper = {str(h).strip().upper() for h in existing_header if str(h).strip()}

    missing = [h for h in required_headers if h.upper() not in existing_upper]
    if not missing:
        return

    start_col = len(existing_header) + 1
    end_col = start_col + len(missing) - 1
    ensure_grid_capacity(tab, min_cols=end_col)
    sheets_update(qrange(tab, f"{col_letter(start_col)}1"), [missing])
    print(f"Added missing column(s) to '{tab}': {missing}")


def ensure_settings_defaults():
    core = load_core_data(force=True)
    settings_existing = set(core["settings"].keys())
    missing_rows = [[k, v] for k, v in DEFAULT_SETTINGS if k not in settings_existing]
    if missing_rows:
        sheets_append(qrange(SETTINGS_TAB, "A:B"), missing_rows)
        print(f"Added {len(missing_rows)} missing default setting(s).")
        load_core_data(force=True)


# ═══════════════════════════════════════════════════════════════════════════
#  SHEET VALUE HELPERS
# ═══════════════════════════════════════════════════════════════════════════

def hmap(values):
    """Header map: {UPPERCASE_HEADER_NAME: 1-based column index}."""
    if not values:
        return {}
    header = {}
    for i, v in enumerate(values[0], start=1):
        if v is not None and str(v).strip():
            header[str(v).strip().upper()] = i
    return header

def cell(values, row, col):
    """1-based row/col cell lookup into a 2D list from batchGet."""
    if col is None or row < 1 or row > len(values):
        return ""
    r = values[row - 1]
    if col > len(r):
        return ""
    v = r[col - 1]
    return str(v).strip() if v is not None else ""


# ═══════════════════════════════════════════════════════════════════════════
#  CYCLE-LEVEL DATA LOADING (batched, cached per cycle)
# ═══════════════════════════════════════════════════════════════════════════

_core_cache = None
_plan_cache = None


def load_core_data(force=False):
    """ONE batchGet call fetching Credentials + Settings + Report."""
    global _core_cache
    if _core_cache is not None and not force:
        return _core_cache

    ranges = [qrange(CREDS_TAB, "A:ZZ"), qrange(SETTINGS_TAB, "A:ZZ"), qrange(REPORT_TAB, "A:ZZ")]
    res = sheets_get_batch(ranges)
    vr = res.get("valueRanges", [])

    def vals(i):
        return vr[i].get("values", []) if i < len(vr) else []

    creds_values, settings_values, report_values = vals(0), vals(1), vals(2)

    settings = {}
    for row in settings_values[1:]:
        if row and str(row[0]).strip():
            key = str(row[0]).strip().upper()
            val = str(row[1]).strip() if len(row) > 1 and row[1] is not None else ""
            settings[key] = val

    _core_cache = {"creds": creds_values, "settings": settings, "report": report_values}
    return _core_cache


def _core_cache_invalidate_report():
    """Keep the cache; just mark the Report slice stale so the next cycle
    (which does one forced reload anyway) picks the new row up."""
    return None


def load_plan_data(post_plan_tab, link_plan_tab, force=False):
    """ONE batchGet call fetching PostPlan + LinkPlan together."""
    global _plan_cache
    key = (post_plan_tab, link_plan_tab)
    if _plan_cache is not None and _plan_cache["key"] == key and not force:
        return _plan_cache

    tabs = []
    if post_plan_tab:
        tabs.append(post_plan_tab)
    if link_plan_tab and link_plan_tab not in tabs:
        tabs.append(link_plan_tab)
    if HASHTAG_TAB not in tabs:
        tabs.append(HASHTAG_TAB)
    if "Images" not in tabs:
        tabs.append("Images")

    by_tab = {}
    if tabs:
        ranges = [qrange(t, "A:ZZ") for t in tabs]
        res = sheets_get_batch(ranges)
        vr = res.get("valueRanges", [])
        for t, r in zip(tabs, vr):
            by_tab[t] = r.get("values", [])

    _plan_cache = {"key": key, "by_tab": by_tab}
    return _plan_cache


# ═══════════════════════════════════════════════════════════════════════════
#  ACCOUNT CONFIG + LIVE SETTINGS
# ═══════════════════════════════════════════════════════════════════════════

_account_config = None


def load_global_settings(force_refresh=False):
    return load_core_data(force=force_refresh)["settings"]


def load_account_config(force_refresh=False):
    global _account_config

    if _account_config is not None and not force_refresh:
        return _account_config

    core = load_core_data(force=force_refresh)
    creds_values = core["creds"]
    header = hmap(creds_values)

    excel_row = ACCOUNT_ROW + 1
    if excel_row > len(creds_values):
        raise RuntimeError(
            f"ACCOUNT_ROW={ACCOUNT_ROW} but '{CREDS_TAB}' only has "
            f"{max(0, len(creds_values) - 1)} data row(s)."
        )

    def col(*names):
        for n in names:
            c = header.get(n.upper())
            if c is not None:
                return cell(creds_values, excel_row, c)
        return ""

    shared = core["settings"]
    def setting(key):
        return col(key) or shared.get(key, "")

    raw_link     = col("LINK_URL") or "https://foodiesposts.com"
    link_url     = raw_link if raw_link.startswith("http") else f"https://{raw_link}"
    link_display = col("LINK_DISPLAY_TEXT") or link_url.replace("https://", "").replace("http://", "")

    img_ratio_raw  = _parse_pct(setting("IMAGE_RATIO"), 0.60)
    vid_ratio_raw  = _parse_pct(setting("VIDEO_RATIO"), 0.40)
    link_ratio_raw = _parse_pct(setting("LINK_RATIO"), 0.0)
    ratio_sum      = img_ratio_raw + vid_ratio_raw + link_ratio_raw
    if ratio_sum > 0:
        image_ratio = img_ratio_raw / ratio_sum
        video_ratio = vid_ratio_raw / ratio_sum
        link_ratio  = link_ratio_raw / ratio_sum
    else:
        image_ratio, video_ratio, link_ratio = 0.60, 0.40, 0.0

    cfg = {
        "handle":                col("BSKY_HANDLE"),
        "app_pw":                col("BSKY_APP_PW"),
        "link_url":              link_url,
        "link_display_text":     link_display,
        "hashtags_raw":          col("HASHTAGS"),
        # Explicit per-account import checkbox overrides the global default.
        "auto_hashtags":          (None if not str(col("AUTO_HASHTAGS") or "").strip() else _parse_bool(col("AUTO_HASHTAGS"), False)),
		"mega_upload_folder":    setting("MEGA_UPLOAD_FOLDER"),
		"mega_processed_folder": setting("MEGA_PROCESSED_FOLDER"),
        "row_num":               ACCOUNT_ROW,

        "image_ratio":              image_ratio,
        "images_root_folder":       (setting("IMAGES_ROOT_FOLDER") or "images").strip().strip("/"),
        "images_per_post":          min(4, max(1, _parse_int(setting("IMAGES_PER_POST"), 1))),
        "video_ratio":              video_ratio,
        "link_ratio":               link_ratio,
        "auto_link_plan_enabled":    _parse_bool(setting("AUTO_LINK_PLAN_ENABLED"), True),
        "auto_link_plan_ratio":      _parse_pct(setting("AUTO_LINK_PLAN_RATIO"), 0.20),
        "hashtags_enabled_image":   _parse_bool(setting("HASHTAGS_ENABLED_IMAGE"), True),
        "hashtags_enabled_video":   _parse_bool(setting("HASHTAGS_ENABLED_VIDEO"), False),
        "hashtags_enabled_link":    _parse_bool(setting("HASHTAGS_ENABLED_LINK"), True),
        "hashtags_from_sheet":      _parse_bool(setting("HASHTAGS_FROM_SHEET"), True),
        "link_enabled_image":       _parse_bool(setting("LINK_ENABLED_IMAGE"), True),
        "link_enabled_video":       _parse_bool(setting("LINK_ENABLED_VIDEO"), True),
        "link_percentage":          _parse_pct(setting("LINK_PERCENTAGE"), 1.0),
        "max_image_bytes":          int(_parse_plain_float(setting("MAX_IMAGE_MB"), 2.0) * 1024 * 1024),
        "caption_enabled":          _parse_bool(setting("CAPTION_ENABLED"), True),
        "auto_caption_enabled_link": _parse_bool(setting("AUTO_CAPTION_ENABLED_LINK"), True),
        "preview_timeout":          _parse_int(setting("PREVIEW_FETCH_TIMEOUT"), 15),
        "max_thumb_bytes":          int(_parse_plain_float(setting("MAX_THUMB_MB"), 1.0) * 1024 * 1024),
        "enable_report":            _parse_bool(setting("ENABLE_REPORT"), False),
        "report_times_per_day":     _parse_int(setting("REPORT_TIMES_PER_DAY"), 1),
        "top_posts_count":          _parse_int(setting("TOP_POSTS_COUNT"), 1),
        "top_posts_within":         _parse_int(setting("TOP_POSTS_WITHIN"), 30),
        "post_plan_sheet_name":     setting("POST_PLAN_SHEET_NAME") or "PostPlan",
        "link_plan_sheet_name":     setting("LINK_PLAN_SHEET_NAME") or "LinkPlan",
        "loop_interval_seconds":    _parse_int(setting("LOOP_INTERVAL_SECONDS"),
                                                DEFAULT_LOOP_INTERVAL_SECONDS),

        "account_status": col("ACCOUNT_STATUS"),

        # ── Proxy config ──
        "use_proxy":            _parse_bool(setting("USE_PROXY"), True),
        "proxy_required":       _parse_bool(setting("PROXY_REQUIRED"), True),
        "proxy_check_timeout":  _parse_int(setting("PROXY_CHECK_TIMEOUT_SECONDS"), 10),
        "proxy_ip":             col("PROXY_IP"),
        "proxy_port":           col("PROXY_PORT"),
        "proxy_assigned_at":    col("PROXY_ASSIGNED_AT"),

        # ── Video daily limit + link presentation ──
        "max_videos_per_day":   _parse_int(setting("MAX_VIDEOS_PER_DAY"), 0),  # 0 = unlimited
        "link_style":           (setting("LINK_STYLE") or "random").strip().lower(),
        "link_display_text_only": _parse_bool(setting("LINK_DISPLAY_TEXT_ONLY"), False),
        "link_on_new_line":     _parse_bool(setting("LINK_ON_NEW_LINE"), True),
        "video_count_today":    col("VIDEO_COUNT_TODAY"),
        "video_count_date":     col("VIDEO_COUNT_DATE"),

        # ── Caption mode ──
        "caption_mode":              (setting("CAPTION_MODE") or "custom").strip().lower(),
        "caption_sheet_percentage":  _parse_pct(setting("CAPTION_SHEET_PERCENTAGE"), 0.5),
        "caption_fallback_custom":   _parse_bool(setting("CAPTION_FALLBACK_TO_CUSTOM"), True),

        # ── Profile setup ──
        "profile_setup_enabled":   _parse_bool(setting("PROFILE_SETUP_ENABLED"), False),
        "profile_cover_enabled":   _parse_bool(setting("PROFILE_COVER_ENABLED"), False),
        "profile_force_setup":     _parse_bool(setting("PROFILE_FORCE_SETUP"), False),
        "profile_match_fullname":  _parse_bool(setting("PROFILE_MATCH_BY_FULLNAME"), True),
        "account_fullname":        col("FULLNAME", "FULL_NAME", "FULL NAME"),
        "profile_pronouns_enabled": _parse_bool(setting("PROFILE_PRONOUNS_ENABLED"), True),
        "profile_pronouns":        setting("PROFILE_PRONOUNS") or "she/her",
        "profile_link_enabled":    _parse_bool(setting("PROFILE_LINK_ENABLED"), False),
        "profile_images_folder":   setting("PROFILE_IMAGES_FOLDER") or "recipe_images",
        "profiledata_sheet_name":  setting("PROFILEDATA_SHEET_NAME") or "Profiledata",

        # ── Pinned preview post ──
        "pin_preview_enabled":     _parse_bool(setting("PIN_PREVIEW_ENABLED"), False),
        "pin_preview_folder":      setting("PIN_PREVIEW_FOLDER") or "recipe_images",
        "pinned_post_uri":         col("PINNED_POST_URI"),
        "link_preview_mode":       (setting("LINK_PREVIEW_MODE") or "og").strip().lower(),
        "link_preview_custom_pct": _parse_pct(setting("LINK_PREVIEW_CUSTOM_PERCENTAGE"), 0.5),
        "link_preview_custom_folder": setting("LINK_PREVIEW_CUSTOM_FOLDER") or setting("PIN_PREVIEW_FOLDER") or "recipe_images",
        "link_preview_wait_seconds":  _parse_int(setting("LINK_PREVIEW_WAIT_SECONDS"), 90),
        "link_preview_wait_interval": max(1, _parse_int(setting("LINK_PREVIEW_WAIT_INTERVAL"), 10)),
        "link_preview_on_timeout": (setting("LINK_PREVIEW_ON_TIMEOUT") or "post_anyway").strip().lower(),
        "pin_preview_mode":        (setting("PIN_PREVIEW_MODE") or "og").strip().lower(),
        "pin_preview_og_retries":   _parse_int(setting("PIN_PREVIEW_OG_RETRIES"), 2),
    }

    if not cfg["handle"]:
        raise RuntimeError(
            f"BSKY_HANDLE is empty for account row {ACCOUNT_ROW} in '{CREDS_TAB}'."
        )

    _account_config = cfg
    return cfg

def _cfg():
    return load_account_config()

def refresh_account_config():
    return load_account_config(force_refresh=True)


# ═══════════════════════════════════════════════════════════════════════════
#  AUTO ACCOUNT-ROW ASSIGNMENT
#  (only used when ACCOUNT_ROW isn't set explicitly; fallback path)
# ═══════════════════════════════════════════════════════════════════════════

def resolve_account_row():
    explicit = get_env("ACCOUNT_ROW", required=False)
    if explicit:
        row = _parse_int(explicit, 1)
        print(f"ACCOUNT_ROW={row} was explicitly set — using it as a manual override "
              f"(auto-assignment skipped).")
        return row

    core = load_core_data(force=True)
    creds_values = core["creds"]
    header = hmap(creds_values)

    def hidx(*names):
        for n in names:
            if n.upper() in header:
                return header[n.upper()]
        return None

    handle_col = hidx("BSKY_HANDLE")
    repo_col   = hidx("ASSIGNED_REPO")
    status_col = hidx("ASSIGNED_STATUS")
    at_col     = hidx("ASSIGNED_AT")

    if handle_col is None or repo_col is None or status_col is None:
        raise RuntimeError(
            f"Auto row-assignment needs 'BSKY_HANDLE', 'ASSIGNED_REPO' and "
            f"'ASSIGNED_STATUS' columns in '{CREDS_TAB}'. Add any missing ones "
            f"to the header row, or set ACCOUNT_ROW manually for this run."
        )

    max_row = len(creds_values)

    for excel_row in range(2, max_row + 1):
        if cell(creds_values, excel_row, repo_col) == CURRENT_REPO:
            handle = cell(creds_values, excel_row, handle_col)
            data_idx = excel_row - 1
            print(f"Repo '{CURRENT_REPO}' already owns Credentials row {data_idx} "
                  f"({handle or 'no handle'}) — reusing it.")
            return data_idx

    for excel_row in range(2, max_row + 1):
        handle_val = cell(creds_values, excel_row, handle_col)
        status_val = cell(creds_values, excel_row, status_col)
        if not handle_val:
            continue
        if status_val.lower() == ASSIGN_STATUS_IN_USE.lower():
            continue

        now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        data = [
            {"range": qrange(CREDS_TAB, f"{col_letter(repo_col)}{excel_row}"), "values": [[CURRENT_REPO]]},
            {"range": qrange(CREDS_TAB, f"{col_letter(status_col)}{excel_row}"), "values": [[ASSIGN_STATUS_IN_USE]]},
        ]
        if at_col is not None:
            data.append({"range": qrange(CREDS_TAB, f"{col_letter(at_col)}{excel_row}"), "values": [[now]]})
        sheets_batch_update_values(data)

        data_idx = excel_row - 1
        print(f"Claimed Credentials row {data_idx} ({handle_val}) for repo '{CURRENT_REPO}'.")
        return data_idx

    raise RuntimeError(
        f"No available account rows left in '{CREDS_TAB}' — every configured "
        f"row is already marked '{ASSIGN_STATUS_IN_USE}'. Add a new account "
        f"row, or clear ASSIGNED_REPO/ASSIGNED_STATUS on one you want to free up."
    )


def _write_account_status(status):
    global _account_config

    core = load_core_data()
    header = hmap(core["creds"])
    status_col = header.get("ACCOUNT_STATUS")
    if status_col is None:
        print("Note: no ACCOUNT_STATUS column in Credentials — add one to track per-row status.")
        return
    at_col = header.get("ACCOUNT_STATUS_AT")
    excel_row = ACCOUNT_ROW + 1

    data = [{"range": qrange(CREDS_TAB, f"{col_letter(status_col)}{excel_row}"), "values": [[status]]}]
    if at_col is not None:
        data.append({"range": qrange(CREDS_TAB, f"{col_letter(at_col)}{excel_row}"), "values": [[_now_str()]]})

    try:
        sheets_batch_update_values(data)
        if _account_config:
            _account_config["account_status"] = status
        print(f"Credentials ACCOUNT_STATUS set to '{status}' for row {ACCOUNT_ROW}.")
    except Exception as exc:
        print(f"Warning: could not update ACCOUNT_STATUS: {exc}")


# ═══════════════════════════════════════════════════════════════════════════
#  PROXIES (per-account assignment, persisted; live-checked every cycle)
# ═══════════════════════════════════════════════════════════════════════════

class NoProxyAvailableError(Exception):
    """No live, unused proxy could be found this cycle (and PROXY_REQUIRED
    is true), or the previously-assigned proxy died and nothing else was
    available to replace it with."""


def _http_proxy_url(ip, port):
    return f"http://{ip}:{port}"


def check_proxy_alive(ip, port, timeout=10):
    """A proxy is 'alive' if it can actually reach Bluesky's PDS through it."""
    proxy_url = _http_proxy_url(ip, port)
    try:
        resp = requests.get(
            PROXY_CHECK_URL,
            proxies={"http": proxy_url, "https": proxy_url},
            timeout=timeout,
        )
        return resp.status_code < 500
    except Exception:
        return False


_proxies_cache = {"t": 0.0, "values": None}
PROXIES_CACHE_TTL = 60


def _load_proxies_values(fresh=False):
    now = time.time()
    if (not fresh and _proxies_cache["values"] is not None
            and now - _proxies_cache["t"] < PROXIES_CACHE_TTL):
        return _proxies_cache["values"]
    res = sheets_get(qrange(PROXIES_TAB, "A:ZZ"))
    _proxies_cache["values"] = res.get("values", [])
    _proxies_cache["t"] = now
    return _proxies_cache["values"]


def _proxy_cols(values):
    header = hmap(values)
    def ci(*names):
        for n in names:
            if n.upper() in header:
                return header[n.upper()]
        return None
    return {
        "ip":           ci("IP"),
        "port":         ci("PORT"),
        "status":       ci("STATUS"),
        "rt":           ci("RESPONSETIME(S)", "RESPONSE TIME(S)", "RESPONSETIME"),
        "assigned_to":  ci("ASSIGNED_TO"),
        "assigned_at":  ci("ASSIGNED_AT"),
        "last_checked": ci("LAST_CHECKED"),
        "last_ok":      ci("LAST_CHECK_OK"),
    }


def _write_proxy_row(excel_row, cols, updates):
    data = []
    for key, val in updates.items():
        col = cols.get(key)
        if col is None:
            continue
        data.append({"range": qrange(PROXIES_TAB, f"{col_letter(col)}{excel_row}"), "values": [[val]]})
    if data:
        sheets_batch_update_values(data)
        _proxies_cache["values"] = None


def _find_proxy_row(ip, port, fresh=False):
    """Returns (excel_row, cols, values) for the Proxies row matching
    ip/port, or (None, None, None) if not found."""
    values = _load_proxies_values(fresh=fresh)
    cols = _proxy_cols(values)
    if cols["ip"] is None:
        return None, None, None
    for excel_row in range(2, len(values) + 1):
        if cell(values, excel_row, cols["ip"]) == ip and cell(values, excel_row, cols["port"]) == port:
            return excel_row, cols, values
    return None, None, None


def _proxy_owned_by(ip, port, handle):
    """True only if the Proxies tab shows THIS handle as ASSIGNED_TO owner
    of ip:port (prevents two accounts sharing one proxy)."""
    excel_row, cols, values = _find_proxy_row(ip, port, fresh=True)
    if excel_row is None or cols["assigned_to"] is None:
        return False
    assigned_to = cell(values, excel_row, cols["assigned_to"])
    if not assigned_to:
        return False
    return assigned_to.strip().lower() == handle.strip().lower()


def touch_proxy_alive(ip, port):
    excel_row, cols, _values = _find_proxy_row(ip, port)
    if excel_row is None:
        return
    _write_proxy_row(excel_row, cols, {"last_checked": _now_str(), "last_ok": "alive"})


def release_or_kill_proxy(ip, port, alive):
    """alive=False: mark proxy 'dead'. alive=True: release back to pool."""
    excel_row, cols, _values = _find_proxy_row(ip, port)
    if excel_row is None:
        return
    now = _now_str()
    if alive:
        _write_proxy_row(excel_row, cols, {
            "status": "", "assigned_to": "", "assigned_at": "",
            "last_checked": now, "last_ok": "alive",
        })
    else:
        _write_proxy_row(excel_row, cols, {
            "status": "dead", "last_checked": now, "last_ok": "dead",
        })


def _claim_proxy_row(cols, excel_row, handle):
    """Optimistic claim: re-read Status (or ASSIGNED_TO) fresh right before
    writing."""
    if cols["status"] is not None:
        rng = qrange(PROXIES_TAB, f"{col_letter(cols['status'])}{excel_row}")
        fresh = sheets_get(rng)
        rows = fresh.get("values", [])
        current = str(rows[0][0]).strip().lower() if rows and rows[0] else ""
        if current in ("assigned", "dead"):
            return False
    elif cols["assigned_to"] is not None:
        rng = qrange(PROXIES_TAB, f"{col_letter(cols['assigned_to'])}{excel_row}")
        fresh = sheets_get(rng)
        rows = fresh.get("values", [])
        current = str(rows[0][0]).strip() if rows and rows[0] else ""
        if current:
            return False

    now = _now_str()
    _write_proxy_row(excel_row, cols, {
        "status": "assigned", "assigned_to": handle, "assigned_at": now,
        "last_checked": now, "last_ok": "alive",
    })
    return True


def find_and_claim_free_proxy(handle, timeout):
    """Scan Proxies for a free (not assigned, not dead) proxy, fastest first,
    live-check each candidate, and claim the first one that's alive."""
    values = _load_proxies_values(fresh=True)
    if not values or len(values) < 2:
        return None
    cols = _proxy_cols(values)
    if cols["ip"] is None or cols["port"] is None:
        print(f"Warning: '{PROXIES_TAB}' needs at least IP and Port columns.")
        return None

    candidates = []
    for excel_row in range(2, len(values) + 1):
        ip = cell(values, excel_row, cols["ip"])
        port = cell(values, excel_row, cols["port"])
        if not ip or not port:
            continue
        status = cell(values, excel_row, cols["status"]).lower() if cols["status"] else ""
        last_ok = cell(values, excel_row, cols["last_ok"]).lower() if cols["last_ok"] else ""
        assigned_to = cell(values, excel_row, cols["assigned_to"]).strip() if cols["assigned_to"] else ""
        if status in ("assigned", "dead"):
            continue
        if last_ok == "dead":
            continue
        if assigned_to:
            continue
        rt = 999.0
        if cols["rt"]:
            raw_rt = cell(values, excel_row, cols["rt"])
            try:
                rt = float(raw_rt) if raw_rt else 999.0
            except ValueError:
                rt = 999.0
        candidates.append((rt, excel_row, ip, port))

    candidates.sort(key=lambda t: t[0])

    for _, excel_row, ip, port in candidates:
        if check_proxy_alive(ip, port, timeout):
            if _claim_proxy_row(cols, excel_row, handle):
                print(f"Claimed proxy {ip}:{port} for {handle}.")
                return ip, port
            print(f"Lost claim race on proxy {ip}:{port} — trying next candidate.")
            continue
        _write_proxy_row(excel_row, cols, {"status": "dead", "last_checked": _now_str(), "last_ok": "dead"})
        print(f"Proxy {ip}:{port} failed liveness check — marked dead, trying next candidate.")

    return None


def _write_account_proxy(ip, port):
    global _account_config
    core = load_core_data()
    header = hmap(core["creds"])
    ip_col   = header.get("PROXY_IP")
    port_col = header.get("PROXY_PORT")
    at_col   = header.get("PROXY_ASSIGNED_AT")
    if ip_col is None or port_col is None:
        print(f"Warning: '{CREDS_TAB}' needs PROXY_IP and PROXY_PORT columns to "
              f"persist the proxy assignment across cycles.")
        return
    excel_row = ACCOUNT_ROW + 1
    data = [
        {"range": qrange(CREDS_TAB, f"{col_letter(ip_col)}{excel_row}"), "values": [[ip]]},
        {"range": qrange(CREDS_TAB, f"{col_letter(port_col)}{excel_row}"), "values": [[port]]},
    ]
    if at_col is not None:
        data.append({"range": qrange(CREDS_TAB, f"{col_letter(at_col)}{excel_row}"), "values": [[_now_str()]]})
    sheets_batch_update_values(data)
    if _account_config:
        _account_config["proxy_ip"] = ip
        _account_config["proxy_port"] = port


def _clear_account_proxy():
    global _account_config
    core = load_core_data()
    header = hmap(core["creds"])
    ip_col   = header.get("PROXY_IP")
    port_col = header.get("PROXY_PORT")
    if ip_col is None or port_col is None:
        return
    excel_row = ACCOUNT_ROW + 1
    sheets_batch_update_values([
        {"range": qrange(CREDS_TAB, f"{col_letter(ip_col)}{excel_row}"), "values": [[""]]},
        {"range": qrange(CREDS_TAB, f"{col_letter(port_col)}{excel_row}"), "values": [[""]]},
    ])
    if _account_config:
        _account_config["proxy_ip"] = ""
        _account_config["proxy_port"] = ""


def ensure_account_proxy(cfg):
    """Called once per cycle, right before login. Keeps the account on its
    previously-assigned proxy while it's alive; otherwise claims a fresh one.
    Returns 'http://ip:port' or None if proxies are disabled."""
    if not cfg.get("use_proxy", True):
        return None

    handle  = cfg["handle"]
    timeout = cfg.get("proxy_check_timeout", 10)

    ip, port = cfg.get("proxy_ip", ""), cfg.get("proxy_port", "")
    if ip and port:
        if not _proxy_owned_by(ip, port, handle):
            print(f"Proxy {ip}:{port} on file for {handle} is not exclusively assigned to "
                  f"this account in '{PROXIES_TAB}' — clearing the stale record and "
                  f"claiming a fresh, unshared proxy instead.")
            _clear_account_proxy()
        elif check_proxy_alive(ip, port, timeout):
            touch_proxy_alive(ip, port)
            print(f"Reusing existing proxy {ip}:{port} for {handle} (still alive).")
            return _http_proxy_url(ip, port)
        else:
            print(f"Assigned proxy {ip}:{port} for {handle} is dead — releasing it and picking a new one.")
            release_or_kill_proxy(ip, port, alive=False)
            _clear_account_proxy()

    claimed = find_and_claim_free_proxy(handle, timeout)
    if claimed is None:
        if cfg.get("proxy_required", True):
            raise NoProxyAvailableError(
                f"No live, unused proxy available in '{PROXIES_TAB}' for {handle}."
            )
        print("No proxy available and PROXY_REQUIRED is false — continuing without a proxy.")
        return None

    ip, port = claimed
    _write_account_proxy(ip, port)
    return _http_proxy_url(ip, port)


class ProxyClientBuildError(Exception):
    """A proxy was required but could not be attached to the atproto Client."""


def build_bsky_client(proxy_url):
    """Create the atproto Client, routed through `proxy_url` if given.
    Builds the underlying Request ourselves (Request(**kwargs) forwards to
    httpx.Client) and hands it to Client(request=...)."""
    if not proxy_url:
        return Client()

    last_exc = None
    for kwargs in (
        {"proxy": proxy_url},                                          # httpx >= 0.26
        {"proxies": {"http://": proxy_url, "https://": proxy_url}},     # older httpx
    ):
        try:
            req = AtprotoRequest(**kwargs)
            try:
                req._client.timeout = 120.0
            except Exception:
                pass
            return Client(request=req)
        except TypeError as exc:
            last_exc = exc
            continue

    raise ProxyClientBuildError(
        f"Could not configure HTTP proxy {proxy_url!r} on the atproto Client "
        f"with the installed httpx/atproto version ({last_exc})."
    )


def _looks_like_proxy_error(exc):
    text = f"{type(exc).__name__}: {exc}"
    markers = (
        "ProxyError", "ConnectError", "ConnectTimeout", "ReadTimeout",
        "Failed to establish a new connection", "Connection refused",
        "Cannot connect to proxy", "Tunnel connection failed",
        "Max retries exceeded", "RemoteProtocolError", "ConnectionResetError",
    )
    return any(m in text for m in markers)


# ═══════════════════════════════════════════════════════════════════════════
#  TEXT HELPERS
# ═══════════════════════════════════════════════════════════════════════════

def _posting_handle():
    h = _cfg()["handle"]
    return h if h.startswith("@") else f"@{h}"

def replace_mentions(text):
    return _MENTION_RE.sub(_posting_handle(), text) if text else text

def replace_urls(text):
    return _URL_RE.sub(_cfg()["link_url"], text) if text else text


# ═══════════════════════════════════════════════════════════════════════════
#  CONFIG SUMMARY
# ═══════════════════════════════════════════════════════════════════════════

def print_config_summary():
    cfg = _cfg()
    print("── Run config (live from Settings + Credentials in Google Sheets) ──")
    print(f"  Account row:              {cfg['row_num']}  ({_posting_handle()})")
    print(f"  Account status:           {cfg.get('account_status') or '(not set)'}")
    print(f"  Mega remotes (in order):  {', '.join(get_mega_remotes())}")
    print(f"  Mega upload folder:       {cfg['mega_upload_folder'] or '(not set!)'}")
    print(f"  Mega processed folder:    {cfg['mega_processed_folder'] or '(not set!)'}")
    print(f"  Post link (in-caption):   {cfg['link_display_text']} -> {cfg['link_url']}")
    print(f"  Post-type mix:            image {cfg['image_ratio']:.0%} / "
          f"video {cfg['video_ratio']:.0%} / previewLink {cfg['link_ratio']:.0%}")
    print(f"  Caption enabled:          {cfg['caption_enabled']}")
    print(f"  Hashtags on image posts:  {cfg['hashtags_enabled_image']}")
    print(f"  Hashtags on video posts:  {cfg['hashtags_enabled_video']}")
    print(f"  Hashtags on previewLink:  {cfg['hashtags_enabled_link']}")
    print(f"  Hashtags from sheet:      {cfg['hashtags_from_sheet']} (PostPlan/LinkPlan 'hashtags' column)")
    print(f"  Link on image posts:      {cfg['link_enabled_image']}")
    print(f"  Link on video posts:      {cfg['link_enabled_video']}")
    print(f"  Link inclusion rate:      {cfg['link_percentage']:.0%} of eligible image/video posts")
    print(f"  Max image size:           {cfg['max_image_bytes']/(1024*1024):.2f} MB")
    print(f"  previewLink auto-caption: {cfg['auto_caption_enabled_link']}")
    print(f"  previewLink fetch timeout:{cfg['preview_timeout']}s")
    print(f"  previewLink max thumb:    {cfg['max_thumb_bytes']/(1024*1024):.2f} MB")
    print(f"  Loop interval:            {cfg['loop_interval_seconds']}s ({cfg['loop_interval_seconds']/60:.1f} min)")
    print(f"  Generate report:          {cfg['enable_report']}")
    if cfg["enable_report"]:
        print(f"  Report frequency:         {cfg['report_times_per_day']}x per 24h")
        print(f"  Top posts combined:       {cfg['top_posts_count']}")
        print(f"  Scan last N posts:        {cfg['top_posts_within']}")
    print(f"  Post-plan sheet (media):  {cfg['post_plan_sheet_name']}")
    print(f"  LinkPlan sheet:           {cfg['link_plan_sheet_name']}")
    print(f"  Config source:            Google Sheet ({GOOGLE_SHEET_ID})")
    print("  Account locking:          removed (never skips because of a lock)")
    print(f"  Proxy usage:              {'enabled' if cfg.get('use_proxy', True) else 'disabled'}"
          f"{' (required)' if cfg.get('use_proxy', True) and cfg.get('proxy_required', True) else ''}")
    if cfg.get("use_proxy", True):
        proxy_display = f"{cfg.get('proxy_ip') or '—'}:{cfg.get('proxy_port') or '—'}"
        print(f"  Current proxy:            {proxy_display}")
        print(f"  Proxy check timeout:      {cfg.get('proxy_check_timeout', 10)}s")
    max_v = cfg.get("max_videos_per_day", 0)
    if max_v > 0:
        used = get_video_count_today()
        print(f"  Video daily limit:        {used}/{max_v} (UTC day)")
    else:
        print(f"  Video daily limit:        unlimited")
    print(f"  Link style:               {cfg.get('link_style', 'random')}"
          f"{' (custom display text only)' if cfg.get('link_display_text_only') else ''}")
    print(f"  Link placement:           {'new line' if cfg.get('link_on_new_line', True) else 'inline with caption'}")
    print(f"  Caption mode:             {cfg.get('caption_mode')}"
          f" (sheet share {cfg.get('caption_sheet_percentage', 0):.0%},"
          f" fallback to custom: {cfg.get('caption_fallback_custom')},"
          f" captions enabled: {cfg.get('caption_enabled')})")
    print(f"  Profile setup:            {cfg.get('profile_setup_enabled')}"
          f" (cover: {cfg.get('profile_cover_enabled')},"
          f" pronouns: {cfg.get('profile_pronouns') if cfg.get('profile_pronouns_enabled') else 'off'},"
          f" link in bio: {cfg.get('profile_link_enabled')},"
          f" images: {cfg.get('profile_images_folder')})")
    print(f"  Link preview source:      {cfg.get('link_preview_mode')}"
          f" (custom share {cfg.get('link_preview_custom_pct', 0):.0%},"
          f" wait {cfg.get('link_preview_wait_seconds')}s every {cfg.get('link_preview_wait_interval')}s,"
          f" on timeout: {cfg.get('link_preview_on_timeout')})")
    print(f"  Pinned preview post:      {cfg.get('pin_preview_enabled')}"
          f" (folder: {cfg.get('pin_preview_folder')})")
    print(f"  Sheets retry budget:      {SHEETS_RETRY_BUDGET_SECONDS}s per call "
          f"(max backoff {SHEETS_MAX_BACKOFF_SECONDS}s)")
    print("─────────────────────────────────────────────────")


# ═══════════════════════════════════════════════════════════════════════════
#  REPORT TAB
# ═══════════════════════════════════════════════════════════════════════════
# Columns (fixed, 1-based):
#   A Timestamp (UTC) | B Handle | C Followers | D Gained
#   E Top Post        | F Engagement | G Status

def _now_str():
    return time.strftime("%Y-%m-%d %H:%M", time.gmtime()) + " UTC"

def _parse_report_ts(s):
    try:
        return time.mktime(time.strptime(s.replace(" UTC", ""), "%Y-%m-%d %H:%M"))
    except Exception:
        return None


def _normalize_handle(h):
    return (h or "").strip().lstrip("@").lower()


def _sanitize_report_text(s, max_len=200):
    if s is None:
        return ""
    text = re.sub(r"[\r\n\t]+", " ", str(s))
    text = re.sub(r" {2,}", " ", text).strip()
    if len(text) > max_len:
        text = text[: max_len - 1] + "…"
    return text


def ensure_report_header():
    """Make sure Report!A1:G1 is exactly REPORT_HEADER."""
    res = sheets_get(qrange(REPORT_TAB, "1:1"))
    rows = res.get("values", [])
    existing = [str(c).strip() if c is not None else "" for c in (rows[0] if rows else [])]
    existing_norm = (existing + [""] * 7)[:7]
    expected = list(REPORT_HEADER)
    if existing_norm == expected:
        return
    sheets_update(qrange(REPORT_TAB, "A1:G1"), [expected])
    print(f"Report header repaired to: {expected}")


def _next_report_row():
    res = sheets_get(qrange(REPORT_TAB, "A:A"))
    values = res.get("values", [])
    for i, row in enumerate(values):
        if i == 0:
            continue
        cell0 = str(row[0]).strip() if row and row[0] is not None else ""
        if not cell0:
            return i + 1
    return len(values) + 1


def _last_report_for_handle(handle):
    report_values = load_core_data()["report"]
    target = _normalize_handle(handle)
    for r in range(len(report_values), 1, -1):
        h = cell(report_values, r, 2)
        if _normalize_handle(h) == target:
            ts = cell(report_values, r, 1)
            followers = None
            f_raw = cell(report_values, r, 3)
            if f_raw:
                try:
                    followers = int(float(f_raw))
                except ValueError:
                    followers = None
            return ts, followers
    return None, None


def _report_due(handle, times_per_day):
    times_per_day = max(1, times_per_day)
    last_ts, _ = _last_report_for_handle(handle)
    if last_ts is None:
        return True
    last_epoch = _parse_report_ts(last_ts)
    if last_epoch is None:
        return True
    interval_seconds = 86400.0 / times_per_day
    return (time.time() - last_epoch) >= interval_seconds


def _ensure_report_grid(last_row_needed):
    """Google Sheets tabs start with a 1000-row grid. Writing past it fails
    with 'exceeds grid limits', so grow the Report tab first (with headroom)."""
    try:
        meta = sheets_call(lambda: _sheets.get(
            spreadsheetId=GOOGLE_SHEET_ID,
            fields="sheets.properties(sheetId,title,gridProperties)"))
        for sh in meta.get("sheets", []):
            p = sh["properties"]
            if p.get("title") != REPORT_TAB:
                continue
            gp = p.get("gridProperties", {})
            rows = int(gp.get("rowCount", 1000))
            cols = int(gp.get("columnCount", 26))
            reqs = []
            if rows < last_row_needed:
                reqs.append({"appendDimension": {
                    "sheetId": p["sheetId"], "dimension": "ROWS",
                    "length": max(last_row_needed - rows, 0) + 5000}})
            if cols < 7:
                reqs.append({"appendDimension": {
                    "sheetId": p["sheetId"], "dimension": "COLUMNS",
                    "length": 7 - cols}})
            if reqs:
                sheets_call(lambda: _sheets.batchUpdate(
                    spreadsheetId=GOOGLE_SHEET_ID, body={"requests": reqs}))
                print(f"Report tab grid expanded (was {rows} rows).")
            return
    except Exception as e:
        print(f"Warning: could not check Report grid size: {e}")


def _append_report(rows):
    """Write report rows into the correct A–G columns using an explicit
    next-row values.update."""
    if not rows:
        return
    ensure_report_header()
    start_row = _next_report_row()
    clean = []
    for row in rows:
        r = list(row) + [""] * 7
        r = r[:7]
        ts       = str(r[0] or "")
        handle   = str(r[1] or "").lstrip("@")
        try:
            followers = int(float(r[2])) if str(r[2]).strip() != "" else ""
        except (ValueError, TypeError):
            followers = str(r[2] or "")
        try:
            gained = int(float(r[3])) if str(r[3]).strip() != "" else ""
        except (ValueError, TypeError):
            gained = str(r[3] or "")
        top_post = _sanitize_report_text(r[4], max_len=250)
        try:
            engagement = int(float(r[5])) if str(r[5]).strip() != "" else ""
        except (ValueError, TypeError):
            engagement = str(r[5] or "")
        status = str(r[6] or "")
        clean.append([ts, handle, followers, gained, top_post, engagement, status])

    end_row = start_row + len(clean) - 1
    _ensure_report_grid(end_row)
    rng = qrange(REPORT_TAB, f"A{start_row}:G{end_row}")
    sheets_update(rng, clean)
    _core_cache_invalidate_report()
    print(f"Report row(s) written to {REPORT_TAB}!A{start_row}:G{end_row}")


def _fetch_author_feed(client, handle, within):
    try:
        response = client.get_author_feed(actor=handle, limit=min(100, max(1, int(within))))
        return list(response.feed or [])
    except Exception as exc:
        print(f"Warning: couldn't fetch author feed for {handle}: {exc}")
        return []


def _store_post_analytics(handle, followers, feed_items):
    """Append a timestamped snapshot of public post metrics for dashboard history."""
    if not feed_items:
        return
    snapshot = _now_str()
    rows = []
    for item in feed_items:
        if getattr(item, "reason", None) is not None:
            continue
        post = getattr(item, "post", None)
        if post is None:
            continue
        record = getattr(post, "record", None)
        caption = getattr(record, "text", "") or ""
        uri = getattr(post, "uri", "") or ""
        if not uri:
            continue
        rkey = uri.rsplit("/", 1)[-1]
        post_url = f"https://bsky.app/profile/{handle.lstrip('@')}/post/{rkey}"
        created = getattr(record, "created_at", "") or ""
        tags = sorted(set(re.findall(r"(?<![\w])#([\w]+)", caption, flags=re.UNICODE)), key=str.lower)
        likes = int(getattr(post, "like_count", 0) or 0)
        replies = int(getattr(post, "reply_count", 0) or 0)
        reposts = int(getattr(post, "repost_count", 0) or 0)
        quotes = int(getattr(post, "quote_count", 0) or 0)
        engagement = likes + replies + reposts + quotes
        rows.append([snapshot, handle.lstrip("@"), int(followers or 0), uri, post_url,
                     created, caption, " ".join("#" + t for t in tags), likes,
                     replies, reposts, quotes, engagement, ""])
    if rows:
        try:
            sheets_append(qrange(POST_ANALYTICS_TAB, "A:N"), rows)
            print(f"Saved {len(rows)} post analytics snapshots for {handle}.")
        except Exception as exc:
            print(f"Warning: could not save post analytics for {handle}: {exc}")


def _top_post_summary(client, handle, top_n, within, feed_items=None):
    if feed_items is None:
        feed_items = _fetch_author_feed(client, handle, within)
    if not feed_items:
        return "(no posts found or feed unavailable)", 0

    posts = []
    for item in feed_items:
        if getattr(item, "reason", None) is not None:
            continue
        p       = item.post
        likes   = getattr(p, "like_count",   0) or 0
        reposts = getattr(p, "repost_count", 0) or 0
        replies = getattr(p, "reply_count",  0) or 0
        quotes  = getattr(p, "quote_count",  0) or 0
        try:
            text = p.record.text or ""
        except AttributeError:
            text = ""
        posts.append({
            "text": text, "likes": likes, "reposts": reposts,
            "replies": replies, "quotes": quotes,
            "engagement": likes + reposts + replies + quotes,
        })

    if not posts:
        return "(no posts found)", 0

    ranked = sorted(posts, key=lambda p: p["engagement"], reverse=True)[:max(1, top_n)]

    if len(ranked) == 1:
        p = ranked[0]
        preview = _sanitize_report_text(p["text"], max_len=100)
        return preview, p["engagement"]

    parts = []
    for i, p in enumerate(ranked, start=1):
        preview = _sanitize_report_text(p["text"], max_len=60)
        parts.append(f"{i}) {preview} ({p['engagement']})")
    return " | ".join(parts), ranked[0]["engagement"]


def generate_report(client, handle, cfg):
    if not _report_due(handle, cfg["report_times_per_day"]):
        print(f"Report for {handle} not due yet (limit: {cfg['report_times_per_day']}x/24h).")
        return
    try:
        profile = client.get_profile(actor=handle)
        total   = int(profile.followers_count or 0)

        _, prev_followers = _last_report_for_handle(handle)
        prev   = prev_followers if prev_followers is not None else total
        gained = total - prev

        feed_items = _fetch_author_feed(client, handle, cfg["top_posts_within"])
        _store_post_analytics(handle, total, feed_items)
        top_preview, top_engagement = _top_post_summary(
            client, handle, cfg["top_posts_count"], cfg["top_posts_within"],
            feed_items=feed_items
        )

        row = [
            _now_str(),
            handle.lstrip("@"),
            total,
            gained,
            top_preview,
            int(top_engagement or 0),
            "OK",
        ]
        _append_report([row])
        print(f"Report logged for {handle}: {total} followers ({gained:+d} since last), "
              f"top post engagement={top_engagement}.")
    except Exception as exc:
        print(f"Warning: report generation failed: {exc}")
        traceback.print_exc()


def run_report(client, handle, cfg):
    try:
        generate_report(client, handle, cfg)
    except Exception as exc:
        print(f"Warning: report generation failed: {exc}")


# ═══════════════════════════════════════════════════════════════════════════
#  ERROR TYPES
# ═══════════════════════════════════════════════════════════════════════════

class AccountTakenDownError(Exception):
    """Fatal — log to sheet, disable workflow."""

class NoMediaFoundError(Exception):
    """Clean exit (code 0) — nothing postable this cycle; keep schedule running."""

class NoPreviewError(Exception):
    """Link-preview metadata could not be fetched via cardyb or manual scrape."""


def log_account_problem(handle, status):
    try:
        _append_report([[_now_str(), handle, "", "", "", "", status]])
        print(f"Logged '{status}' for {handle}.")
    except Exception as exc:
        print(f"Warning: could not log account status: {exc}")


# ═══════════════════════════════════════════════════════════════════════════
#  ACCOUNT DISPLAY
# ═══════════════════════════════════════════════════════════════════════════

def print_target_account(handle):
    display = handle if handle.startswith("@") else f"@{handle}"
    print(f"Target Bluesky account: {display}")
    print(f"  (app password: {'loaded' if _cfg().get('app_pw') else 'MISSING!'})")


# ═══════════════════════════════════════════════════════════════════════════
#  HASHTAGS
# ═══════════════════════════════════════════════════════════════════════════

def get_account_hashtags():
    raw = _cfg().get("hashtags_raw", "")
    if raw:
        tags = [w.lstrip("#") for w in raw.split() if w.startswith("#")]
        if tags:
            return tags
    try:
        with open("hashtags.txt", "r", encoding="utf-8") as f:
            sets = [l.strip() for l in f if l.strip()]
        return [w.lstrip("#") for w in random.choice(sets).split() if w.startswith("#")] if sets else []
    except FileNotFoundError:
        return []


def parse_sheet_hashtags(raw):
    """'#a #b, c;d' -> ['a', 'b', 'c', 'd'] (de-duplicated, order kept).
    Accepts tags with or without '#', separated by spaces, commas, semicolons
    or new lines."""
    tags, seen = [], set()
    for w in re.split(r"[\s,;]+", str(raw or "")):
        w = w.strip().lstrip("#")
        if w and w.lower() not in seen:
            seen.add(w.lower())
            tags.append(w)
    return tags


_active_hashtag_set = None


def claim_next_hashtag_set():
    """Claim one unused hashtag set; parallel batches receive disjoint rows."""
    global _active_hashtag_set
    _active_hashtag_set = None
    cfg = _cfg()
    account_setting = cfg.get("auto_hashtags")
    global_enabled = _parse_bool(load_global_settings().get("AUTO_HASHTAGS_FROM_TAB"), False)
    # Imported accounts explicitly set AUTO_HASHTAGS=TRUE. That opt-in must
    # work even when the legacy global switch is off. Explicit FALSE always
    # disables it; blank legacy rows continue to follow the global switch.
    if account_setting is False or (account_setting is None and not global_enabled):
        return None
    values = load_plan_data(get_post_plan_tab_name(), get_link_plan_tab_name()).get("by_tab", {}).get(HASHTAG_TAB, [])
    if not values:
        return None
    header = hmap(values)
    tags_col, status_col = header.get("HASHTAGS"), header.get("STATUS")
    if tags_col is None or status_col is None:
        print("HashTag tab needs hashtags and status columns; automatic hashtag sets skipped.")
        return None
    assigned_col = header.get("ASSIGNED TO")
    current_handle = str(cfg.get("handle") or "").strip().lstrip("@").lower()
    candidates = []
    for row_num in range(2, len(values) + 1):
        raw = cell(values, row_num, tags_col)
        status = cell(values, row_num, status_col).strip().lower()
        assigned_to = cell(values, row_num, assigned_col).strip().lstrip("@").lower() if assigned_col is not None else ""
        if not raw or status in ("posted", "used", "uncertain") or status.startswith("claimed_"):
            continue
        if assigned_to and assigned_to != current_handle:
            continue
        candidates.append((0 if assigned_to == current_handle and assigned_to else 1, row_num, raw))
    for _, row_num, raw in sorted(candidates):
        rng = qrange(HASHTAG_TAB, f"{col_letter(status_col)}{row_num}")
        fresh_values = sheets_get(rng).get("values", [])
        current = str(fresh_values[0][0]).strip().lower() if fresh_values and fresh_values[0] else ""
        if current in ("posted", "used", "uncertain") or current.startswith("claimed_"):
            continue
        sheets_update(rng, [[f"{CLAIM_PREFIX}{RUN_TAG}"]])
        tags = parse_sheet_hashtags(raw)
        if not tags:
            sheets_update(rng, [["assigned" if assigned_col is not None and cell(values, row_num, assigned_col).strip() else ""]])
            continue
        _active_hashtag_set = {"row": row_num, "status_col": status_col, "tags": tags}
        print(f"Claimed HashTag set row {row_num} ({len(tags)} hashtags) for {current_handle or 'unassigned account'}.")
        return _active_hashtag_set
    print("No unused hashtag sets remain in HashTag.")
    return None


def finish_active_hashtag_set(status="posted"):
    global _active_hashtag_set
    item = _active_hashtag_set
    if not item:
        return
    try:
        updates = [{"range": qrange(HASHTAG_TAB, f"{col_letter(item['status_col'])}{item['row']}"),
                    "values": [[status]]}]
        sheets_batch_update_values(updates)
        print(f"HashTag row {item['row']} marked {status or 'pending'}.")
    except Exception as exc:
        print(f"WARNING: could not update HashTag row {item['row']}: {exc}")
    finally:
        _active_hashtag_set = None


def release_active_hashtag_set(uncertain=False):
    finish_active_hashtag_set("uncertain" if uncertain else "")


def resolve_hashtags(kind, sheet_raw):
    """Resolve sheet/account hashtags and optionally append one claimed HashTag set."""
    cfg = _cfg()
    sheet_tags = parse_sheet_hashtags(sheet_raw)
    credential_tags = parse_sheet_hashtags(cfg.get("hashtags_raw", ""))
    flag = {"image": cfg["hashtags_enabled_image"], "video": cfg["hashtags_enabled_video"],
            "previewLink": cfg["hashtags_enabled_link"]}.get(kind, False)
    if not credential_tags and sheet_tags:
        base_tags = sheet_tags
    elif cfg.get("hashtags_from_sheet", True) and sheet_tags:
        base_tags = sheet_tags
    else:
        base_tags = get_account_hashtags() if flag else []
    auto = claim_next_hashtag_set()
    result, seen = [], set()
    for tag in base_tags + (auto["tags"] if auto else []):
        if tag.lower() not in seen:
            seen.add(tag.lower())
            result.append(tag)
    return result


# ═══════════════════════════════════════════════════════════════════════════
#  AUTO ADULT / LIVE-CAM CAPTIONS (unique every post, with emojis)
# ═══════════════════════════════════════════════════════════════════════════
# Post layout (every media post):
#
#   <main body caption with emoji>
#
#   💖 <action words> 😘 <rich "Live Models"  OR  plain actual URL>
#
#   #hashtag1 #hashtag2 ...

_CAPTION_EMOJIS = [
    "🔥", "😈", "💋", "🥵", "💦", "🍑", "🍆", "❤️‍🔥", "😉", "👅",
    "💃", "🎥", "🔴", "💕", "✨", "👀", "🥰", "😏", "💖", "🌙", "😘",
]

_BODY_CAPTION_TEMPLATES = [
    "I'm owning my body without a single thread in the way. These nipples are hard and ready for attention. {e}",
    "No clothes, no rules — just me, bare and waiting. Come closer. {e}",
    "Soft skin, hard nipples, and a very dirty mind tonight. {e}",
    "Fully naked and online. My body is yours to look at right now. {e}",
    "These curves aren't hiding anymore. Want a closer look? {e}",
    "Bare, wet, and ready for 1-on-1 attention. {e}",
    "I took everything off just for you. Don't be shy. {e}",
    "Nipples out, legs open, live and unfiltered. {e}",
    "No bra, no panties — just me and this cam. {e}",
    "Feeling extra naughty. My body is on full display. {e}",
    "Every inch of me is online right now. Come watch. {e}",
    "Hard nipples and a soft bed. Guess where I am. {e}",
    "Stripped down and live. Private shows start when you join. {e}",
    "I'm not wearing a single thing. Your move. {e}",
    "Body on show, mind in the gutter. Join me live. {e}",
    "These tits are out and ready for attention. {e}",
    "Ass up, cam on, waiting for someone fun. {e}",
    "Naked and bored until you show up. {e}",
    "Skin only. No filters. Real body, real time. {e}",
    "I undressed just so you could stare. Enjoy. {e}",
    "Live, nude, and in the mood. 1-on-1 is open. {e}",
    "My nipples got hard the second the cam went on. {e}",
    "Nothing left to the imagination — come see. {e}",
    "Bare skin and dirty thoughts. Private chat is open. {e}",
    "Fully exposed and loving every second of it. {e}",
]

_ACTION_LINE_TEMPLATES = [
    "Join my private show",
    "Watch me live now",
    "Start 1-on-1 chat",
    "Come play with me",
    "Enter private cam",
    "Unlock full access",
    "See me completely nude",
    "Join exclusive live",
    "Open private room",
    "Chat with me live",
    "Get the full show",
    "Watch every inch",
    "Private nude live",
    "Come inside now",
    "Live cam is open",
    "Tap for more of me",
    "See what I'm hiding",
    "Join my OnlyFans",
    "Full nude content here",
    "Don't miss this show",
]

_RICH_LINK_DISPLAY_OPTIONS = [
    "Live Models",
    "Live Cam",
    "1-on-1 Live",
    "Private Show",
    "Live Chat",
    "Join Live",
    "Watch Live",
    "Private Cam",
    "Adult Live",
    "Live Now",
    "OnlyFans",
    "Full Video",
]


def _pick_emoji():
    return random.choice(_CAPTION_EMOJIS)


def generate_body_caption():
    tmpl = random.choice(_BODY_CAPTION_TEMPLATES)
    return tmpl.format(e=_pick_emoji())


def generate_action_line():
    words = random.choice(_ACTION_LINE_TEMPLATES)
    return f"💖 {words} 😘"


def resolve_body_caption(sheet_caption):
    """Decide the body caption according to CAPTION_MODE.

    CAPTION_ENABLED=false            -> "" (no caption at all)
    CAPTION_MODE=custom              -> generated caption
    CAPTION_MODE=sheet               -> sheet caption (PostPlan/LinkPlan)
    CAPTION_MODE=mixed               -> sheet with CAPTION_SHEET_PERCENTAGE, else custom
    CAPTION_FALLBACK_TO_CUSTOM=true  -> empty sheet caption falls back to generated
    """
    cfg = _cfg()
    if not cfg.get("caption_enabled", True):
        return ""

    mode = cfg.get("caption_mode", "custom")
    if mode not in ("custom", "sheet", "mixed"):
        print(f"Unknown CAPTION_MODE={mode!r} — using 'custom'.")
        mode = "custom"

    if mode == "mixed":
        mode = "sheet" if random.random() < cfg.get("caption_sheet_percentage", 0.5) else "custom"

    if mode == "custom":
        return generate_body_caption()

    sheet_text = _URL_RE.sub("", sheet_caption or "").strip()
    if sheet_text:
        return sheet_text
    if cfg.get("caption_fallback_custom", True):
        print("Sheet caption empty — falling back to generated caption.")
        return generate_body_caption()
    print("Sheet caption empty and CAPTION_FALLBACK_TO_CUSTOM is off — posting without a caption.")
    return ""


def choose_caption_and_link_style(sheet_caption, add_link):
    """Returns (body_caption, action_line, link_mode, rich_display)."""
    cfg = _cfg()
    body_caption = resolve_body_caption(sheet_caption)

    if not add_link:
        return body_caption, "", None, None

    action_line = generate_action_line()

    style = (cfg.get("link_style") or "random").strip().lower()
    if style == "rich":
        link_mode = "rich"
    elif style == "plain":
        link_mode = "plain"
    else:
        link_mode = random.choice(["rich", "plain"])

    rich_display = None
    if link_mode == "rich":
        account_display = (cfg.get("link_display_text") or "").strip()
        bare_url = (cfg.get("link_url") or "").replace("https://", "").replace("http://", "").lower()
        only_custom = cfg.get("link_display_text_only", False)
        if only_custom:
            rich_display = account_display if account_display and account_display.lower() not in (bare_url, "") else "Live Models"
        else:
            if account_display and account_display.lower() not in (bare_url, ""):
                rich_display = account_display if random.random() < 0.55 else random.choice(_RICH_LINK_DISPLAY_OPTIONS)
            else:
                rich_display = random.choice(_RICH_LINK_DISPLAY_OPTIONS)

    return body_caption, action_line, link_mode, rich_display


# ═══════════════════════════════════════════════════════════════════════════
#  LINK-IN-POST DECISION
# ═══════════════════════════════════════════════════════════════════════════

def should_add_link(kind):
    cfg     = _cfg()
    enabled = cfg["link_enabled_image"] if kind == "image" else cfg["link_enabled_video"]
    if not enabled:
        return False
    return random.random() < cfg["link_percentage"]


# ═══════════════════════════════════════════════════════════════════════════
#  POST-TYPE SELECTION
# ═══════════════════════════════════════════════════════════════════════════

def _today_utc_str():
    return time.strftime("%Y-%m-%d", time.gmtime())


def get_video_count_today():
    """How many videos this account has already posted today (UTC)."""
    cfg = _cfg()
    max_v = cfg.get("max_videos_per_day", 0)
    if max_v <= 0:
        return 0
    today = _today_utc_str()
    stored_date = (cfg.get("video_count_date") or "").strip()
    if stored_date != today:
        return 0
    try:
        return max(0, int(float(cfg.get("video_count_today") or "0")))
    except (ValueError, TypeError):
        return 0


def increment_video_count():
    """After a successful video post, bump VIDEO_COUNT_TODAY for this account."""
    global _account_config
    cfg = _cfg()
    max_v = cfg.get("max_videos_per_day", 0)
    if max_v <= 0:
        return
    today = _today_utc_str()
    current = get_video_count_today()
    new_count = current + 1

    core = load_core_data()
    header = hmap(core["creds"])
    count_col = header.get("VIDEO_COUNT_TODAY")
    date_col  = header.get("VIDEO_COUNT_DATE")
    if count_col is None or date_col is None:
        print("Warning: VIDEO_COUNT_TODAY / VIDEO_COUNT_DATE columns missing — cannot track video limit.")
        return
    excel_row = ACCOUNT_ROW + 1
    sheets_batch_update_values([
        {"range": qrange(CREDS_TAB, f"{col_letter(count_col)}{excel_row}"), "values": [[str(new_count)]]},
        {"range": qrange(CREDS_TAB, f"{col_letter(date_col)}{excel_row}"),  "values": [[today]]},
    ])
    if _account_config:
        _account_config["video_count_today"] = str(new_count)
        _account_config["video_count_date"]  = today
    print(f"Video count for today updated: {new_count}/{max_v}")


# Smooth weighted round-robin state. Unlike independent random draws, this
# spreads each configured post type across cycles and honors the exact mix over
# time (e.g. 90% video / 10% previewLink = nine videos, then one link, repeated).
_MEDIA_KIND_CURRENT_WEIGHTS = {"image": 0.0, "video": 0.0, "previewLink": 0.0}
_MEDIA_KIND_SCHEDULER_ROW = None
_MEDIA_KIND_SCHEDULER_SIGNATURE = None


def choose_media_kind():
    """Choose post types with a smooth weighted rotation using live Settings."""
    cfg = _cfg()
    max_v = cfg.get("max_videos_per_day", 0)
    used = get_video_count_today() if max_v > 0 else 0
    video_allowed = (max_v <= 0) or (used < max_v)

    kinds = ["image", "video", "previewLink"]
    weights = {
        "image": max(0.0, float(cfg.get("image_ratio", 0.0))),
        "video": max(0.0, float(cfg.get("video_ratio", 0.0))) if video_allowed else 0.0,
        "previewLink": max(0.0, float(cfg.get("link_ratio", 0.0))),
    }

    if not video_allowed:
        print(f"Video daily limit reached ({used}/{max_v}) — video is excluded until the daily counter resets.")

    total = sum(weights.values())
    if total <= 0:
        print("Warning: all configured post-type percentages are zero; defaulting to image.")
        return "image"

    # Seed each account's scheduler at its position in the Credentials sheet.
    # This keeps the configured mix across separate one-cycle account workers,
    # while subsequent cycles in a long-running worker continue the same
    # smooth weighted rotation. Reset when live Settings percentages change.
    global _MEDIA_KIND_SCHEDULER_ROW, _MEDIA_KIND_SCHEDULER_SIGNATURE
    signature = tuple(weights[kind] for kind in kinds)
    if (_MEDIA_KIND_SCHEDULER_ROW != ACCOUNT_ROW
            or _MEDIA_KIND_SCHEDULER_SIGNATURE != signature):
        for kind in kinds:
            _MEDIA_KIND_CURRENT_WEIGHTS[kind] = 0.0
        offset = max(0, int(ACCOUNT_ROW or 0) - 2)
        for _ in range(offset):
            for kind in kinds:
                _MEDIA_KIND_CURRENT_WEIGHTS[kind] += weights[kind]
            prior = max(kinds, key=lambda kind: (
                _MEDIA_KIND_CURRENT_WEIGHTS[kind], -kinds.index(kind)
            ))
            _MEDIA_KIND_CURRENT_WEIGHTS[prior] -= total
        _MEDIA_KIND_SCHEDULER_ROW = ACCOUNT_ROW
        _MEDIA_KIND_SCHEDULER_SIGNATURE = signature

    # Smooth weighted round-robin: each type accumulates its weight, the
    # highest accumulator wins, then one full cycle's weight is subtracted.
    # This avoids long random streaks while preserving the configured ratio.
    for kind in kinds:
        _MEDIA_KIND_CURRENT_WEIGHTS[kind] += weights[kind]
    chosen = max(kinds, key=lambda kind: (_MEDIA_KIND_CURRENT_WEIGHTS[kind], -kinds.index(kind)))
    _MEDIA_KIND_CURRENT_WEIGHTS[chosen] -= total

    print(
        "Post-type rotation: "
        + " / ".join(f"{kind} {weights[kind] / total:.0%}" for kind in kinds)
        + f" — selected {chosen}."
    )
    return chosen

# ═══════════════════════════════════════════════════════════════════════════
#  POST-PLAN SHEET (File Name + Caption + hashtags + Status)
# ═══════════════════════════════════════════════════════════════════════════

_post_plan_cache          = None
_post_plan_status_col_idx = None


def get_post_plan_tab_name():
    return _cfg()["post_plan_sheet_name"]


def load_post_plan(force_refresh=False):
    global _post_plan_cache, _post_plan_status_col_idx
    if _post_plan_cache is not None and not force_refresh:
        return _post_plan_cache

    tab_name = get_post_plan_tab_name()
    link_tab = get_link_plan_tab_name()
    plans = load_plan_data(tab_name, link_tab, force=force_refresh)
    values = plans["by_tab"].get(tab_name, [])

    if not values:
        print(f"Warning: post-plan sheet '{tab_name}' not found (or empty) in the spreadsheet — "
              f"add a tab with that name (File Name / Caption / hashtags / Status columns).")
        _post_plan_cache = {}
        return _post_plan_cache

    header = hmap(values)

    def ci(*names):
        for n in names:
            if n.upper() in header:
                return header[n.upper()]
        return None

    file_idx     = ci("file name", "filename", "file")
    caption_idx  = ci("caption", "captions")
    hashtags_idx = ci("hashtags", "hashtag", "tags")
    status_idx   = ci("status")
    _post_plan_status_col_idx = status_idx

    if file_idx is None or caption_idx is None:
        print(f"Warning: post-plan needs 'File Name' and 'Caption' columns. Found: {list(header)}")
        _post_plan_cache = {}
        return _post_plan_cache
    if status_idx is None:
        print("Warning: no 'Status' column — posted files won't be tracked.")
    if hashtags_idx is None:
        print("Note: no 'hashtags' column in post-plan — using account hashtags only.")

    plan_exact = {}
    plan_lower = {}
    already = 0
    blocked_names = set()

    # If a filename appears more than once in PostPlan, any historical
    # POSTED / UNCERTAIN / CLAIMED state blocks every row for that filename.
    # This prevents a blank duplicate row from making an already-used file
    # eligible again after a successful post or an ambiguous publish timeout.
    for excel_row in range(2, len(values) + 1):
        fname = cell(values, excel_row, file_idx)
        status = cell(values, excel_row, status_idx) if status_idx else ""
        if not fname:
            continue
        normalized = str(status).strip().upper()
        if normalized == POSTED_STATUS_VALUE or normalized.startswith("UNCERTAIN") or normalized.startswith("CLAIMED_"):
            blocked_names.add(str(fname).strip().casefold())
            if normalized == POSTED_STATUS_VALUE:
                already += 1

    for excel_row in range(2, len(values) + 1):
        fname = cell(values, excel_row, file_idx)
        caption = cell(values, excel_row, caption_idx)
        hashtags = cell(values, excel_row, hashtags_idx) if hashtags_idx else ""
        status = cell(values, excel_row, status_idx) if status_idx else ""
        if not fname or str(fname).strip().casefold() in blocked_names:
            continue
        entry = {"caption": caption, "hashtags": hashtags, "row": excel_row, "status": status}
        # Keep the first blank row for a filename; duplicate blank plan rows
        # must not create multiple independently postable entries.
        plan_exact.setdefault(fname, entry)
        plan_lower.setdefault(fname.lower(), entry)

    print(f"Loaded {len(plan_exact)} unique eligible filenames ({already} already posted or blocked).")
    _post_plan_cache = {"exact": plan_exact, "lower": plan_lower}
    return _post_plan_cache


def find_plan_entry(plan, filename):
    exact = plan.get("exact", {})
    lower = plan.get("lower", {})
    return (
        exact.get(filename)
        or lower.get(filename.lower())
        or lower.get(os.path.splitext(filename.lower())[0])
    )


def _live_dashboard_checkpoint(message):
    """Publish a safe dashboard snapshot after an individual media post."""
    try:
        from run_mega_posting import checkpoint_current
        checkpoint_current(message)
    except Exception as exc:
        # Posting must not fail just because the optional live dashboard feed
        # is temporarily unavailable; the parent runner still checkpoints the account.
        print(f"WARNING: live dashboard checkpoint failed: {exc}")


def mark_posted(filename, row_number, retries=3):
    global _post_plan_cache
    if _post_plan_status_col_idx is None:
        print(f"Warning: no 'Status' column — cannot mark '{filename}' as posted.")
        return

    tab_name = get_post_plan_tab_name()
    rng = qrange(tab_name, f"{col_letter(_post_plan_status_col_idx)}{row_number}")

    for attempt in range(1, retries + 1):
        try:
            sheets_update(rng, [[POSTED_STATUS_VALUE]])
            if _post_plan_cache:
                for d in (_post_plan_cache.get("exact", {}), _post_plan_cache.get("lower", {})):
                    for entry in d.values():
                        if entry["row"] == row_number:
                            entry["status"] = POSTED_STATUS_VALUE
            print(f"Marked '{filename}' row {row_number} as posted.")
            _live_dashboard_checkpoint(f"Posted media: {filename}")
            return
        except Exception as exc:
            if attempt < retries:
                wait = 2 ** attempt
                print(f"  mark_posted attempt {attempt}/{retries} failed ({exc}); retrying in {wait}s…")
                time.sleep(wait)
            else:
                print(f"ERROR: could not mark '{filename}' as posted after {retries} attempts: {exc}")
                print("  Post was successful — file will be moved. Row may need manual update.")


def mark_post_uncertain(filename, row_number):
    """Persist an ambiguous publish result and never auto-retry that media row."""
    global _post_plan_cache
    if _post_plan_status_col_idx is None:
        print(f"WARNING: cannot persist uncertain status for '{filename}': PostPlan has no Status column.")
        return
    stamp = datetime.utcnow().strftime("%Y%m%dT%H%M%SZ")
    status = f"UNCERTAIN_{stamp}_{RUN_TAG}"
    tab_name = get_post_plan_tab_name()
    rng = qrange(tab_name, f"{col_letter(_post_plan_status_col_idx)}{row_number}")
    sheets_update(rng, [[status]])
    if _post_plan_cache:
        for mapping in (_post_plan_cache.get("exact", {}), _post_plan_cache.get("lower", {})):
            for entry in mapping.values():
                if entry.get("row") == row_number:
                    entry["status"] = status
    print(f"Marked '{filename}' row {row_number} as {status}; automatic retry is blocked pending reconciliation.")
    _live_dashboard_checkpoint(f"Uncertain publish: {filename} ({status})")


def _is_ambiguous_publish_timeout(exc):
    """Detect request timeouts where Bluesky may have accepted the post."""
    seen = set()
    current = exc
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        name = type(current).__name__.lower()
        message = str(current).lower()
        if "timeout" in name or "timed out" in message or "readtimeout" in message:
            return True
        current = current.__cause__ or current.__context__
    return False


# ═══════════════════════════════════════════════════════════════════════════
#  LINKPLAN SHEET (URL + Caption + optional hashtags + Status)
# ═══════════════════════════════════════════════════════════════════════════

def get_link_plan_tab_name():
    return _cfg()["link_plan_sheet_name"]


def load_link_plan(force_refresh=False):
    tab_name  = get_link_plan_tab_name()
    post_tab  = get_post_plan_tab_name()
    plans = load_plan_data(post_tab, tab_name, force=force_refresh)
    values = plans["by_tab"].get(tab_name, [])
    if not values:
        return []

    header = hmap(values)

    def ci(*names):
        for n in names:
            if n.upper() in header:
                return header[n.upper()]
        return None

    url_idx      = ci("url", "link_url")
    cap_idx      = ci("caption")
    hashtags_idx = ci("hashtags", "hashtag", "tags")
    status_idx   = ci("status")
    if url_idx is None:
        raise RuntimeError(f"'{tab_name}' needs a 'URL' column.")

    out = []
    for excel_row in range(2, len(values) + 1):
        url = cell(values, excel_row, url_idx)
        if not url:
            continue
        caption  = cell(values, excel_row, cap_idx) if cap_idx else ""
        hashtags = cell(values, excel_row, hashtags_idx) if hashtags_idx else ""
        status   = cell(values, excel_row, status_idx) if status_idx else ""
        posted_at_idx = ci("posted at", "posted_at")
        out.append({
            "url": url, "caption": caption, "hashtags": hashtags, "status": status,
            "row": excel_row, "status_col": status_idx, "posted_at_col": posted_at_idx,
            "posted_at": cell(values, excel_row, posted_at_idx) if posted_at_idx else "",
            "assigned_to": cell(values, excel_row, ci("assigned to")) if ci("assigned to") is not None else "",
        })
    return out


def pick_next_url():
    plan = load_link_plan()
    handle = str(_cfg().get("handle") or "").strip().lstrip("@").lower()
    fallback = None
    for entry in plan:
        status = entry["status"].strip().lower()
        assigned = str(entry.get("assigned_to") or "").strip().lstrip("@").lower()
        if status == POSTED_STATUS_VALUE or status.startswith(CLAIM_PREFIX.lower()):
            continue
        if assigned:
            if assigned == handle:
                return entry
            continue
        if fallback is None:
            fallback = entry
    return fallback


def claim_url_row(entry):
    """Read-fresh-then-write on just this one cell (optimistic claim so the
    same LinkPlan row isn't posted twice)."""
    if entry["status_col"] is None:
        return True
    tab_name  = get_link_plan_tab_name()
    rng       = qrange(tab_name, f"{col_letter(entry['status_col'])}{entry['row']}")
    claim_val = f"{CLAIM_PREFIX}{RUN_TAG}"

    fresh = sheets_get(rng)
    current_rows = fresh.get("values", [])
    current = str(current_rows[0][0]).strip() if current_rows and current_rows[0] else ""
    if current.lower() == POSTED_STATUS_VALUE or current.lower().startswith(CLAIM_PREFIX.lower()):
        return False

    sheets_update(rng, [[claim_val]])
    return True


def mark_url_posted(entry):
    if entry["status_col"] is None:
        return
    tab_name = get_link_plan_tab_name()
    updates = [{"range": qrange(tab_name, f"{col_letter(entry['status_col'])}{entry['row']}"),
                "values": [[POSTED_STATUS_VALUE]]}]
    if entry.get("posted_at_col"):
        stamp = datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ")
        updates.append({"range": qrange(tab_name, f"{col_letter(entry['posted_at_col'])}{entry['row']}"),
                        "values": [[stamp]]})
        entry["posted_at"] = stamp
    sheets_batch_update_values(updates)
    entry["status"] = POSTED_STATUS_VALUE
    _live_dashboard_checkpoint(f"Posted LinkPlan URL: {entry.get('url', '')}")


def release_url_claim(entry):
    if entry["status_col"] is None:
        return
    tab_name = get_link_plan_tab_name()
    rng = qrange(tab_name, f"{col_letter(entry['status_col'])}{entry['row']}")
    try:
        sheets_update(rng, [["assigned" if str(entry.get("assigned_to") or "").strip() else ""]])
    except Exception as exc:
        print(f"Warning: could not release claim on LinkPlan row {entry['row']}: {exc}")


# ═══════════════════════════════════════════════════════════════════════════
#  LINK PREVIEW
# ═══════════════════════════════════════════════════════════════════════════

def _preview_error_is_retryable(exc):
    """Avoid wasting retries on permanent HTTP errors and DNS failures."""
    if isinstance(exc, requests.exceptions.HTTPError):
        status = getattr(getattr(exc, "response", None), "status_code", None)
        return status in (408, 425, 429) or (status is not None and status >= 500)
    message = str(exc).lower()
    permanent_dns = (
        "nameresolutionerror", "failed to resolve", "name or service not known",
        "getaddrinfo failed", "temporary failure in name resolution",
    )
    if any(marker in message for marker in permanent_dns):
        return False
    return isinstance(exc, requests.exceptions.RequestException)


def fetch_link_metadata(url, timeout=20):
    last_exc = None
    attempts_made = 0
    for attempt in range(1, LINK_PREVIEW_MAX_RETRIES + 1):
        attempts_made = attempt
        try:
            resp = requests.get(
                CARDYB_EXTRACT_URL,
                params={"url": url},
                headers=REQUEST_HEADERS,
                timeout=timeout,
            )
            resp.raise_for_status()
            data = resp.json()
            return {
                "title": (data.get("title") or url)[:300],
                "description": (data.get("description") or "")[:1000],
                "image": data.get("image") or None,
                "final_url": url,
            }
        except (requests.exceptions.RequestException, ValueError) as exc:
            last_exc = exc
            print(f"Attempt {attempt}/{LINK_PREVIEW_MAX_RETRIES} to fetch via cardyb failed: {exc}")
            if attempt >= LINK_PREVIEW_MAX_RETRIES or not _preview_error_is_retryable(exc):
                if not _preview_error_is_retryable(exc):
                    print("[preview] Cardyb error is not retryable; moving to direct-site fallback.")
                break
            delay = LINK_PREVIEW_RETRY_DELAY * (2 ** (attempt - 1))
            print(f"Retrying in {delay}s…")
            time.sleep(delay)

    print(f"cardyb extraction failed after {attempts_made} attempt(s) ({last_exc}); "
          f"falling back to manual scrape.")
    return _fetch_link_metadata_manual(url, timeout)


def _fetch_link_metadata_manual(url, timeout=20):
    last_exc = None
    attempts_made = 0
    for attempt in range(1, LINK_PREVIEW_MAX_RETRIES + 1):
        attempts_made = attempt
        try:
            resp = requests.get(url, headers=REQUEST_HEADERS, timeout=timeout, allow_redirects=True)
            resp.raise_for_status()
            return _parse_link_metadata(resp)
        except requests.exceptions.RequestException as exc:
            last_exc = exc
            print(f"Attempt {attempt}/{LINK_PREVIEW_MAX_RETRIES} to manually fetch {url} failed: {exc}")
            if attempt >= LINK_PREVIEW_MAX_RETRIES or not _preview_error_is_retryable(exc):
                if not _preview_error_is_retryable(exc):
                    print("[preview] Direct-site error is not retryable; stopping retries.")
                break
            delay = LINK_PREVIEW_RETRY_DELAY * (2 ** (attempt - 1))
            print(f"Retrying in {delay}s…")
            time.sleep(delay)

    raise NoPreviewError(
        f"Failed to fetch {url} after {attempts_made} direct-site attempt(s) "
        f"(Cardyb + manual fallback)"
    ) from last_exc


def _parse_link_metadata(resp):
    soup = BeautifulSoup(resp.text, "html.parser")
    final_url = resp.url

    def meta(*props):
        for prop in props:
            tag = soup.find("meta", property=prop) or soup.find("meta", attrs={"name": prop})
            if tag and tag.get("content"):
                return tag["content"].strip()
        return None

    title = meta("og:title", "twitter:title") or (
        soup.title.string.strip() if soup.title and soup.title.string else resp.url
    )
    description = meta("og:description", "twitter:description", "description") or ""
    raw_image = meta("og:image", "og:image:url", "twitter:image")
    image = urljoin(final_url, raw_image) if raw_image else None

    return {"title": title[:300], "description": description[:1000], "image": image, "final_url": final_url}


def upload_link_thumbnail(client, image_url, referer, max_bytes, timeout=20):
    if not image_url:
        print("No preview image found — posting without a thumbnail.")
        return None

    headers = {**REQUEST_HEADERS, "Referer": referer}
    last_exc = None
    for attempt in range(1, LINK_PREVIEW_MAX_RETRIES + 1):
        try:
            img_resp = requests.get(image_url, headers=headers, timeout=timeout)
            img_resp.raise_for_status()
            content_type = img_resp.headers.get("Content-Type", "")
            if "image" not in content_type:
                print(f"Warning: fetched image URL did not return an image (Content-Type: {content_type!r})")
                return None

            data = img_resp.content
            if len(data) > max_bytes:
                data = _compress_link_thumb(data, max_bytes)
                if data is None:
                    return None

            upload = client.upload_blob(data)
            return upload.blob
        except Exception as exc:  # noqa: BLE001
            last_exc = exc
            print(f"Attempt {attempt}/{LINK_PREVIEW_MAX_RETRIES} to fetch/upload thumbnail failed: {exc}")
            if attempt < LINK_PREVIEW_MAX_RETRIES:
                delay = LINK_PREVIEW_RETRY_DELAY * (2 ** (attempt - 1))
                print(f"Retrying in {delay}s…")
                time.sleep(delay)

    print(f"Warning: thumbnail could not be fetched/uploaded after all retries ({last_exc}); posting without one.")
    return None


def _compress_link_thumb(data, max_bytes):
    try:
        from PIL import Image
        img = Image.open(io.BytesIO(data))
        if img.mode in ("RGBA", "P", "LA"):
            img = img.convert("RGB")
        for q in range(85, 20, -10):
            buf = io.BytesIO()
            img.save(buf, format="JPEG", quality=q, optimize=True)
            if buf.tell() <= max_bytes:
                return buf.getvalue()
        return buf.getvalue()
    except Exception as exc:
        print(f"Warning: could not compress thumbnail: {exc}")
        return None


MAX_POST_GRAPHEMES = 300
SAFETY_MARGIN = 5


def grapheme_len(s: str) -> int:
    """Correct Unicode grapheme cluster count (what Bluesky actually enforces)."""
    return grapheme.length(s)


def build_link_caption_text(caption, tags, fallback_url=None):
    """Build link post text that always fits Bluesky's 300-grapheme ceiling."""
    text = _URL_RE.sub("", caption or "").strip(" \t\r")
    tags = [str(t).strip().lstrip("#") for t in (tags or []) if str(t).strip().lstrip("#")]
    url = str(fallback_url or "").strip()
    base = (f"{text}\n{url}" if text and url else text or url).strip()
    limit = MAX_POST_GRAPHEMES - SAFETY_MARGIN

    def assemble(body, tag_list):
        tb = TextBuilder()
        if body:
            tb.text(body)
        if tag_list:
            if body:
                tb.text("\n\n")
            for i, tag in enumerate(tag_list):
                tb.tag(f"#{tag}", tag)
                if i < len(tag_list) - 1:
                    tb.text(" ")
        return tb

    lo, hi, best_tags = 0, len(tags), []
    while lo <= hi:
        mid = (lo + hi) // 2
        if grapheme_len(assemble(base, tags[:mid]).build_text()) <= limit:
            best_tags = tags[:mid]
            lo = mid + 1
        else:
            hi = mid - 1
    tb = assemble(base, best_tags)
    if grapheme_len(tb.build_text()) <= limit:
        if len(best_tags) < len(tags):
            print(f"Link caption guard: retained {len(best_tags)}/{len(tags)} hashtags.")
        return tb

    fixed = url
    if fixed and grapheme_len(fixed) >= limit:
        fixed, text = fixed[:limit], ""
    budget = max(0, limit - grapheme_len(fixed) - (1 if fixed and text else 0))
    lo, hi, best_caption = 0, len(text), ""
    while lo <= hi:
        mid = (lo + hi) // 2
        trial = text[:mid].rstrip()
        if mid < len(text) and trial:
            trial += "…"
        if grapheme_len(trial) <= budget:
            best_caption = trial
            lo = mid + 1
        else:
            hi = mid - 1
    body = (best_caption + ("\n" + fixed if fixed and best_caption else fixed)).strip()
    lo, hi, best_tags = 0, len(tags), []
    while lo <= hi:
        mid = (lo + hi) // 2
        if grapheme_len(assemble(body, tags[:mid]).build_text()) <= limit:
            best_tags = tags[:mid]
            lo = mid + 1
        else:
            hi = mid - 1
    tb = assemble(body, best_tags)
    if grapheme_len(tb.build_text()) > limit:
        raise ValueError("Unable to fit link post within Bluesky's 300-grapheme limit.")
    print(f"Link caption guard: trimmed caption; retained {len(best_tags)}/{len(tags)} hashtags.")
    return tb


def build_external_embed(client, preview, max_thumb_bytes, timeout):
    thumb_blob = upload_link_thumbnail(
        client, preview["image"], referer=preview["final_url"],
        max_bytes=max_thumb_bytes, timeout=timeout,
    )
    return models.AppBskyEmbedExternal.Main(
        external=models.AppBskyEmbedExternal.External(
            uri=preview["final_url"],
            title=preview["title"],
            description=preview["description"],
            thumb=thumb_blob,
        )
    )


def compose_fallback_caption(preview):
    if not preview:
        return ""
    title = (preview.get("title") or "").strip()
    description = (preview.get("description") or "").strip()
    parts = [p for p in (title, description) if p]
    if not parts:
        return ""
    return "\n" + "\n".join(parts)


class LinkPreviewNotReady(Exception):
    """The link's Open Graph card did not become ready in time."""


def pick_preview_mode(mode, custom_pct):
    mode = (mode or "og").strip().lower()
    if mode == "mixed":
        return "custom" if random.random() < custom_pct else "og"
    if mode not in ("og", "custom"):
        print(f"Unknown preview mode {mode!r} — using 'og'.")
        return "og"
    return mode


def _external_embed(url, preview, thumb, fallback_title=None):
    p = preview or {}
    return models.AppBskyEmbedExternal.Main(
        external=models.AppBskyEmbedExternal.External(
            uri=p.get("final_url") or url,
            title=(p.get("title") or fallback_title or url)[:300],
            description=(p.get("description") or "")[:1000],
            thumb=thumb,
        )
    )


def wait_for_og_preview(client, url, cfg, max_checks=None):
    """OG mode: the link generates its own social card (og:title /
    og:description / og:image). Poll until BOTH a real title and a usable
    image are available, then return (preview, thumb_blob).

    On timeout: LINK_PREVIEW_ON_TIMEOUT=skip -> raise LinkPreviewNotReady
                post_anyway (default)         -> return best effort."""
    wait     = max(0, cfg["link_preview_wait_seconds"])
    interval = cfg["link_preview_wait_interval"]
    deadline = time.time() + wait
    best = (None, None)
    attempt = 0
    while True:
        attempt += 1
        try:
            preview = fetch_link_metadata(url, cfg["preview_timeout"])
            thumb = None
            if preview.get("image"):
                thumb = upload_link_thumbnail(
                    client, preview["image"], referer=preview["final_url"],
                    max_bytes=cfg["max_thumb_bytes"], timeout=cfg["preview_timeout"],
                )
            best = (preview, thumb)
            has_title = bool(preview.get("title")) and preview["title"].strip() != url.strip()
            if has_title and thumb:
                print(f"[og-preview] ready after {attempt} check(s): {preview['title']!r}")
                return preview, thumb
            print(f"[og-preview] check {attempt}: not ready yet "
                  f"(title={'yes' if has_title else 'no'}, image={'yes' if thumb else 'no'}).")
        except Exception as exc:
            print(f"[og-preview] check {attempt} failed: {type(exc).__name__}: {exc}")
            if isinstance(exc, NoPreviewError):
                print("[og-preview] URL is unreachable or metadata service rejected it; "
                      "stopping OG checks and using the configured fallback.")
                break
        if max_checks is not None and attempt >= max_checks:
            print(f"[og-preview] reached fallback limit ({max_checks} checks).")
            break
        if time.time() + interval > deadline:
            break
        time.sleep(interval)

    if cfg["link_preview_on_timeout"] == "skip" and max_checks is None:
        raise LinkPreviewNotReady(f"Open Graph preview for {url} not ready after {wait}s.")
    print(f"[og-preview] not fully ready after {attempt} check(s) "
          f"(configured wait ceiling: {wait}s) — returning best effort.")
    return best


def get_custom_thumb(client, cfg, folder):
    """Custom mode: claim an image from a Mega folder (searching every Mega
    remote in order) and upload it as the card thumbnail.
    Returns (thumb_blob, finish_fn, rollback_fn) or None."""
    local, name, claimed, remote = _download_mega_image(folder, None, claim=True)
    if not local:
        print(f"[custom-preview] no free image in Mega folder '{folder}' (any remote).")
        return None
    remote_up   = f"{remote}:{folder}"
    remote_done = f"{remote}:{cfg['mega_processed_folder']}"

    def _cleanup():
        try:
            os.remove(local)
        except OSError:
            pass

    def rollback():
        if claimed:
            rclone_move(f"{remote_up}/{claimed}", f"{remote_up}/{name}")
        _cleanup()

    def finish():
        if claimed and cfg["mega_processed_folder"]:
            rclone_move(f"{remote_up}/{claimed}", f"{remote_done}/{name}")
        _cleanup()

    try:
        data = _prep_image_bytes(local, cfg["max_thumb_bytes"])
        if not data:
            raise RuntimeError("could not prepare custom preview image.")
        thumb = client.upload_blob(data).blob
    except Exception:
        rollback()
        raise
    return thumb, finish, rollback


def _safe_link_meta(url, timeout):
    try:
        return fetch_link_metadata(url, timeout)
    except Exception as exc:
        print(f"[preview] could not read link metadata ({exc}); using the bare URL as title.")
        return {"title": url, "description": "", "image": None, "final_url": url}


def post_link_card(client, url, caption, tags, timeout, max_thumb_bytes, auto_caption_enabled=True):
    cfg = _cfg()
    mode = pick_preview_mode(cfg["link_preview_mode"], cfg["link_preview_custom_pct"])
    print(f"[previewLink] {url}  (preview source: {mode})")
    preview = None
    embed = None
    finish = rollback = None
    try:
        if mode == "custom":
            got = None
            try:
                got = get_custom_thumb(client, cfg, cfg["link_preview_custom_folder"])
            except Exception as exc:
                print(f"[custom-preview] failed ({exc}).")
            if got:
                thumb, finish, rollback = got
                preview = _safe_link_meta(url, timeout)
                embed = _external_embed(url, preview, thumb)
            else:
                print("[custom-preview] no custom image available — using the link's Open Graph card.")
                mode = "og"
        if mode == "og":
            preview, thumb = wait_for_og_preview(client, url, cfg)
            if preview:
                embed = _external_embed(url, preview, thumb)
                print(f"  title: {preview['title']!r}")
    except LinkPreviewNotReady:
        raise
    except Exception as exc:
        print(f"Warning: preview build failed ({exc}); posting as plain link instead.")

    sheet_clean = _URL_RE.sub("", (caption or "")).strip()
    effective_caption = resolve_body_caption(caption)
    used_auto_caption = bool(effective_caption) and effective_caption != sheet_clean
    if used_auto_caption and not auto_caption_enabled:
        # generated captions on link posts can still be switched off separately
        effective_caption = ""
        used_auto_caption = False
        print("Generated caption skipped (AUTO_CAPTION_ENABLED_LINK is off).")

    tb = build_link_caption_text(effective_caption, tags, fallback_url=(url if embed is None else None))
    try:
        client.send_post(text=tb, embed=embed)
    except Exception:
        if rollback:
            rollback()
        raise
    if finish:
        finish()

    posted_url = preview["final_url"] if preview else url
    caption_source = "auto (adult/live-cam)" if used_auto_caption else ("sheet" if caption else "no")
    print(f"✓ Posted {'link card' if embed else 'plain link'} for {posted_url} "
          f"(caption={caption_source}, tags={len(tags)})")


# ═══════════════════════════════════════════════════════════════════════════
#  MEGA.NZ HELPERS (via rclone) — image/video media
#  Multi-account: mega1 is used until it has nothing left to post, then
#  mega2, then mega3 ...
# ═══════════════════════════════════════════════════════════════════════════

_IMAGE_EXTS = {".jpg", ".jpeg", ".png", ".gif", ".webp", ".bmp", ".tiff", ".avif", ".heic"}
_VIDEO_EXTS = {".mp4", ".mov", ".avi", ".mkv", ".webm", ".m4v", ".flv", ".wmv", ".3gp", ".ts"}


def _kind_from_filename(filename):
    ext = os.path.splitext(filename.lower())[1]
    if ext in _IMAGE_EXTS:
        return "image"
    if ext in _VIDEO_EXTS:
        return "video"
    return None


def _fetch_from_remote(remote, kinds, plan):
    """Try to claim + download ONE postable file from a single Mega remote.
    `kinds` is the ordered list of kinds to try (preferred first).
    Returns (file_info, local_path, kind, caption, row, hashtags) or None
    when this remote has nothing left to post for any of the kinds."""
    cfg           = _cfg()
    upload_folder = cfg["mega_upload_folder"]
    if not upload_folder:
        raise RuntimeError("MEGA_UPLOAD_FOLDER is empty in credentials sheet.")

    remote_folder = f"{remote}:{upload_folder}"
    files = [f for f in rclone_list_files(remote_folder) if not f.startswith(CLAIM_PREFIX)]

    for kind in kinds:
        candidates = [f for f in files if _kind_from_filename(f) == kind]
        counters = {"claim": 0, "plan": 0, "posted": 0}

        for name in candidates:
            entry = find_plan_entry(plan, name)
            if entry is None:
                counters["plan"] += 1
                continue
            status = str(entry.get("status", "")).strip().lower()
            if status == POSTED_STATUS_VALUE or status.startswith(CLAIM_PREFIX.lower()) or status.startswith("uncertain"):
                counters["posted"] += 1
                continue

            print(f"[{remote}] Found {kind}: '{name}'")
            claimed_name = rclone_claim(remote_folder, name)
            if claimed_name is None:
                counters["claim"] += 1
                continue
            print(f"[{remote}] Claimed as '{claimed_name}'.")

            local_path = f"/tmp/{name}"
            if not rclone_download(remote_folder, claimed_name, local_path):
                print(f"Warning: download failed for claimed file '{claimed_name}' — releasing claim.")
                rclone_move(f"{remote_folder}/{claimed_name}", f"{remote_folder}/{name}")
                continue

            file_info = {"original_name": name, "claimed_name": claimed_name, "remote": remote}
            return (file_info, local_path, kind, entry["caption"], entry["row"],
                    entry.get("hashtags", ""))

        print(f"[{remote}] No {kind} match: "
              f"{counters['plan']} not in plan, {counters['posted']} already posted, "
              f"{counters['claim']} claimed by another run.")

    return None


def fetch_media_across_remotes(preferred_kind, plan, allow_fallback=True):
    """Walk the Mega remotes in order (mega1, mega2, ...). On each remote try
    the preferred kind, then the other kind. Only when a remote is completely
    used up does the search continue on the next remote.

    Returns (file_info, local_path, kind, caption, row, hashtags) or
    (None,)*6 when every remote is exhausted."""
    fallback = "video" if preferred_kind == "image" else "image"
    remotes = get_mega_remotes()
    for idx, remote in enumerate(remotes):
        if idx > 0:
            print(f"Earlier Mega remote(s) exhausted — trying '{remote}'.")
        got = _fetch_from_remote(remote, [preferred_kind, fallback] if allow_fallback else [preferred_kind], plan)
        if got:
            return got
        print(f"[{remote}] nothing left to post on this Mega account.")
    return None, None, None, None, None, None




def _normalized_handle(value):
    return str(value or "").strip().lstrip("@").casefold()


def fetch_album_images_across_remotes():
    """Claim up to IMAGES_PER_POST files from the album assigned to this handle."""
    cfg = _cfg()
    values = load_plan_data(get_post_plan_tab_name(), get_link_plan_tab_name()).get("by_tab", {}).get("Images", [])
    if len(values) < 2:
        return []
    header = hmap(values)
    def ci(*names):
        for name in names:
            if name.upper() in header:
                return header[name.upper()]
        return None
    file_col, caption_col = ci("File Name", "filename"), ci("Caption")
    folder_col, tags_col = ci("Folder"), ci("Hashtags", "Tags")
    status_col, owner_col = ci("Status"), ci("Assigned To")
    if not all((file_col, folder_col, owner_col, status_col)):
        raise RuntimeError("Images table requires File Name, Folder, Status and Assigned To columns.")
    handle = _normalized_handle(cfg.get("handle"))
    groups = {}
    for excel_row in range(2, len(values) + 1):
        folder = cell(values, excel_row, folder_col).strip().strip("/")
        filename = cell(values, excel_row, file_col).strip()
        owner = _normalized_handle(cell(values, excel_row, owner_col))
        status = cell(values, excel_row, status_col).strip().casefold()
        if not folder or not filename or owner != handle:
            continue
        if status == "posted" or status.startswith(("uncertain", "claimed_")):
            continue
        groups.setdefault(folder, []).append({
            "row": excel_row, "filename": filename, "folder": folder,
            "caption": cell(values, excel_row, caption_col) if caption_col else "",
            "hashtags": cell(values, excel_row, tags_col) if tags_col else "",
        })
    if not groups:
        print(f"[Images] No pending album assigned to @{cfg.get('handle')}.")
        return []
    folder, candidates = next(iter(groups.items()))
    root = cfg.get("images_root_folder") or "images"
    relative = folder if folder.casefold().startswith(root.casefold() + "/") else f"{root}/{folder}"
    limit = min(4, max(1, int(cfg.get("images_per_post", 1))))
    selected = []
    for remote in get_mega_remotes():
        remote_folder = f"{remote}:{cfg['mega_upload_folder'].rstrip('/')}/{relative}"
        available = set(rclone_list_files(remote_folder))
        for entry in candidates:
            if len(selected) >= limit:
                break
            if entry["filename"] not in available:
                continue
            claimed = rclone_claim(remote_folder, entry["filename"])
            if not claimed:
                continue
            local = f"/tmp/bsky_album_{uuid.uuid4().hex}_{os.path.basename(entry['filename'])}"
            if not rclone_download(remote_folder, claimed, local):
                rclone_move(f"{remote_folder}/{claimed}", f"{remote_folder}/{entry['filename']}")
                continue
            entry.update({"remote": remote, "remote_folder": remote_folder,
                          "claimed_name": claimed, "local_path": local})
            selected.append(entry)
        if len(selected) >= limit:
            break
    if not selected:
        print(f"[Images] Album '{folder}' is assigned to @{cfg.get('handle')}, but no source files were found on configured MEGA remotes.")
        return []
    print(f"[Images] Album '{folder}' → @{cfg.get('handle')}: claimed {len(selected)} image(s) for one post.")
    return selected


def mark_album_images_posted(items):
    """Mark all images consumed by one successful multi-image post."""
    values = load_plan_data(get_post_plan_tab_name(), get_link_plan_tab_name(), force=True).get("by_tab", {}).get("Images", [])
    header = hmap(values)
    status_col = header.get("STATUS")
    posted_at_col = header.get("POSTED AT")
    if not status_col:
        raise RuntimeError("Images table has no Status column; cannot persist album progress.")
    stamp = datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ")
    updates = []
    for item in items:
        updates.append({"range": qrange("Images", f"{col_letter(status_col)}{item['row']}"),
                        "values": [[POSTED_STATUS_VALUE]]})
        if posted_at_col:
            updates.append({"range": qrange("Images", f"{col_letter(posted_at_col)}{item['row']}"),
                            "values": [[stamp]]})
    if updates:
        sheets_batch_update_values(updates)
    _live_dashboard_checkpoint(f"Posted {len(items)} image(s) from album {items[0]['folder']}")


def finish_album_image_files(items):
    cfg = _cfg()
    for item in items:
        remote = item["remote"]
        src = f"{item['remote_folder']}/{item['claimed_name']}"
        rel = item["folder"].strip("/")
        root = cfg.get("images_root_folder") or "images"
        if rel.casefold().startswith(root.casefold() + "/"):
            rel = rel[len(root) + 1:]
        dst = f"{remote}:{cfg['mega_processed_folder'].rstrip('/')}/{root}/{rel}/{item['filename']}"
        if not rclone_move(src, dst):
            print(f"WARNING: posted image remains claimed on MEGA: {src}")
        try:
            os.remove(item["local_path"])
        except OSError:
            pass


def release_album_image_files(items):
    for item in items:
        rclone_move(f"{item['remote_folder']}/{item['claimed_name']}",
                    f"{item['remote_folder']}/{item['filename']}")
        try:
            os.remove(item["local_path"])
        except OSError:
            pass


def compress_image_under_limit(local_path):
    from PIL import Image
    max_bytes = _cfg()["max_image_bytes"]
    orig = os.path.getsize(local_path)
    if orig <= max_bytes:
        print(f"Image {orig/1024:.0f} KB — no compression needed.")
        return local_path
    img = Image.open(local_path)
    if img.mode in ("RGBA", "P", "LA"):
        img = img.convert("RGB")
    for q in range(90, 20, -10):
        buf = io.BytesIO()
        img.save(buf, format="JPEG", quality=q, optimize=True)
        if buf.tell() <= max_bytes:
            with open(local_path, "wb") as f:
                f.write(buf.getvalue())
            print(f"Compressed {orig/1024:.0f} KB → {buf.tell()/1024:.0f} KB (q={q}).")
            return local_path
    w, h = img.size
    scale = 0.9
    while scale > 0.3:
        r = img.resize((max(1, int(w * scale)), max(1, int(h * scale))), Image.LANCZOS)
        buf = io.BytesIO()
        r.save(buf, format="JPEG", quality=70, optimize=True)
        if buf.tell() <= max_bytes:
            with open(local_path, "wb") as f:
                f.write(buf.getvalue())
            print(f"Resized+compressed → {buf.tell()/1024:.0f} KB.")
            return local_path
        scale -= 0.1
    with open(local_path, "wb") as f:
        f.write(buf.getvalue())
    print(f"Warning: best-effort compression = {buf.tell()/1024:.0f} KB.")
    return local_path


def move_file_to_processed(claimed_name, original_name, remote):
    cfg = _cfg()
    remote_upload    = f"{remote}:{cfg['mega_upload_folder']}"
    remote_processed = f"{remote}:{cfg['mega_processed_folder']}"
    ok = rclone_move(f"{remote_upload}/{claimed_name}", f"{remote_processed}/{original_name}")
    print(f"Moved to processed folder on Mega ({remote})." if ok else
          f"Warning: failed to move file to processed folder on Mega ({remote}) — check manually.")
    return ok


def release_claim(claimed_name, original_name, remote):
    cfg = _cfg()
    remote_upload = f"{remote}:{cfg['mega_upload_folder']}"
    ok = rclone_move(f"{remote_upload}/{claimed_name}", f"{remote_upload}/{original_name}")
    print(f"Released claim on '{original_name}' ({remote})." if ok else
          f"Warning: could not release claim for '{original_name}' ({remote}).")
    return ok


# ═══════════════════════════════════════════════════════════════════════════
#  IMAGE/VIDEO POST BUILDING
# ═══════════════════════════════════════════════════════════════════════════

def build_post_from_caption(body_caption, action_line, tags, link_mode=None, rich_display=None):
    """
    Priority when the post is too long:
      1. Keep full body caption (highest priority)
      2. Keep as many hashtags as possible
      3. Drop action line if still needed
      4. Only as last resort → trim body caption
    """
    cfg = _cfg()
    text = replace_mentions(body_caption) if body_caption else ""
    text = _URL_RE.sub("", text).strip() if text else ""
    tags = tags or []

    on_new_line = cfg.get("link_on_new_line", True)

    def _assemble(caption_text, use_action=True, tag_list=None):
        tb = TextBuilder()
        if caption_text:
            tb.text(caption_text)

        if link_mode in ("rich", "plain") and use_action:
            if on_new_line:
                tb.text("\n\n")
            else:
                if caption_text:
                    tb.text(" ")
            if action_line:
                tb.text(action_line + " ")
            url = cfg["link_url"]
            if link_mode == "rich":
                display = (rich_display or cfg.get("link_display_text") or "Live Models").strip()
                tb.link(display, url)
            else:
                tb.link(url, url)

        if tag_list:
            tb.text("\n\n")
            for i, tag in enumerate(tag_list):
                tb.tag(f"#{tag}", tag)
                if i < len(tag_list) - 1:
                    tb.text(" ")
        return tb

    limit = MAX_POST_GRAPHEMES - SAFETY_MARGIN

    # 1. Full version
    tb = _assemble(text, use_action=True, tag_list=tags)
    if grapheme_len(tb.build_text()) <= limit:
        return tb

    # 2. Keep caption + action, reduce hashtags
    if tags:
        lo, hi, best_n = 0, len(tags), 0
        while lo <= hi:
            mid = (lo + hi) // 2
            trial_tags = tags[:mid]
            if grapheme_len(_assemble(text, use_action=True, tag_list=trial_tags).build_text()) <= limit:
                best_n = mid
                lo = mid + 1
            else:
                hi = mid - 1

        if best_n > 0:
            print(f"Caption too long → kept {best_n}/{len(tags)} hashtags to fit limit.")
            return _assemble(text, use_action=True, tag_list=tags[:best_n])

    # 3. Drop action line, keep as many hashtags as possible
    if tags:
        lo, hi, best_n = 0, len(tags), 0
        while lo <= hi:
            mid = (lo + hi) // 2
            trial_tags = tags[:mid]
            if grapheme_len(_assemble(text, use_action=False, tag_list=trial_tags).build_text()) <= limit:
                best_n = mid
                lo = mid + 1
            else:
                hi = mid - 1

        if best_n > 0:
            print(f"Caption too long → dropped action line, kept {best_n}/{len(tags)} hashtags.")
            return _assemble(text, use_action=False, tag_list=tags[:best_n])

    # 4. No hashtags + no action line
    tb = _assemble(text, use_action=False, tag_list=[])
    if grapheme_len(tb.build_text()) <= limit:
        print("Caption too long → dropped action line and all hashtags.")
        return tb

    # 5. Last resort: trim body caption
    print(f"Caption still too long even after dropping hashtags/action "
          f"({grapheme_len(tb.build_text())} graphemes). Trimming body caption…")

    lo, hi, best_text = 0, len(text), ""
    while lo <= hi:
        mid = (lo + hi) // 2
        trial = text[:mid].rstrip()
        if mid < len(text):
            trial += "…"
        if grapheme_len(_assemble(trial, use_action=False, tag_list=[]).build_text()) <= limit:
            best_text = trial
            lo = mid + 1
        else:
            hi = mid - 1

    return _assemble(best_text, use_action=False, tag_list=[])

_SAFE_MP4_BRANDS = {b"isom", b"iso2", b"mp41", b"mp42", b"avc1"}


def _normalize_mp4_brand(data):
    """Bluesky's video service sniffs the MIME type from the file's 'ftyp' brand.
    Brands like 'M4V ' are detected as video/x-m4v and rejected
    (Expected "video/mp4" (got "video/x-m4v")). Rewriting the 4-byte major
    brand to 'mp42' makes it detected as video/mp4 without re-encoding."""
    if len(data) > 12 and data[4:8] == b"ftyp" and data[8:12] not in _SAFE_MP4_BRANDS:
        print(f"  Video brand {data[8:12]!r} -> b'mp42' (so it is detected as video/mp4)")
        return data[:8] + b"mp42" + data[12:]
    return data


def post_to_bluesky(client, media_name, local_path, kind, caption, tags, add_link):
    body_caption, action_line, link_mode, rich_display = choose_caption_and_link_style(caption, add_link)
    tb = build_post_from_caption(
        body_caption, action_line, tags,
        link_mode=link_mode, rich_display=rich_display,
    )
    if kind == "video":
        with open(local_path, "rb") as f:
            client.send_video(text=tb, video=_normalize_mp4_brand(f.read()), video_alt=media_name)
    else:
        with open(local_path, "rb") as f:
            client.send_image(text=tb, image=f.read(), image_alt=media_name)

    link_info = "no"
    if link_mode == "rich":
        link_info = f"rich[{rich_display}]"
    elif link_mode == "plain":
        link_info = "plain-url"
    print(f"✓ Posted {kind}: {body_caption!r}")
    if action_line:
        print(f"  Action: {action_line} → {link_info}")
    if tags:
        print(f"  Tags: {' '.join('#'+t for t in tags)}")



def post_album_images_to_bluesky(client, items, caption, tags, add_link):
    """Publish 1–4 images together as a single Bluesky post."""
    body_caption, action_line, link_mode, rich_display = choose_caption_and_link_style(caption, add_link)
    tb = build_post_from_caption(body_caption, action_line, tags, link_mode=link_mode, rich_display=rich_display)
    image_bytes = []
    alts = []
    for item in items:
        path = compress_image_under_limit(item["local_path"])
        with open(path, "rb") as stream:
            image_bytes.append(stream.read())
        alts.append(os.path.basename(item["filename"]))
    client.send_images(text=tb, images=image_bytes, image_alts=alts)
    print(f"✓ Posted one album post with {len(items)} image(s): {items[0]['folder']}")


# ═══════════════════════════════════════════════════════════════════════════
#  PROFILE SETUP (Profiledata tab) + PINNED PREVIEW POST
# ═══════════════════════════════════════════════════════════════════════════
# Profiledata tab columns: image_filename | bio | fullname   (+ ASSIGNED_TO,
# added automatically; it records which account already uses that row so two
# accounts never get the same profile).
#
# PROFILE_SETUP_ENABLED=true  -> on login, if the account has NO profile
#   picture, claim a free Profiledata row, download image_filename from the
#   Mega folder PROFILE_IMAGES_FOLDER (searched on every Mega remote) and set
#   avatar + display name + bio.
#   PROFILE_COVER_ENABLED=true also sets the same image as the cover/banner.
#   PROFILE_PRONOUNS_ENABLED / PROFILE_PRONOUNS add "she/her".
#   PROFILE_LINK_ENABLED=true adds the account's LINK_URL to the bio.
#
# PIN_PREVIEW_ENABLED=true -> if the account has no pinned post yet, publish
#   a link-preview post (card to LINK_URL, thumbnail = image from Mega folder
#   PIN_PREVIEW_FOLDER) BEFORE any normal post, then pin it to the profile.

BIO_MAX_GRAPHEMES  = 256
NAME_MAX_GRAPHEMES = 64


def _resolve_tab_title(name):
    want = (name or "").strip().lower()
    for t in sheets_existing_titles():
        if str(t).strip().lower() == want:
            return t
    return None


def _write_creds_cell(header_name, value):
    """Write one value into this account's Credentials row (column must exist)."""
    global _account_config
    core = load_core_data()
    col = hmap(core["creds"]).get(header_name.upper())
    if col is None:
        print(f"Warning: Credentials has no '{header_name}' column — value not saved.")
        return False
    excel_row = ACCOUNT_ROW + 1
    sheets_update(qrange(CREDS_TAB, f"{col_letter(col)}{excel_row}"), [[value]])
    return True


def _prep_image_bytes(path, max_bytes=900 * 1024):
    with open(path, "rb") as f:
        data = f.read()
    if len(data) <= max_bytes:
        return data
    return _compress_link_thumb(data, max_bytes)


def _download_mega_image(folder, wanted_name=None, claim=False):
    """Find an image in a Mega folder and download it. Every Mega remote is
    searched in order (mega1, mega2, ...) until one has a match.
    wanted_name given -> match it (case-insensitive, extension optional).
    wanted_name None  -> first unclaimed image (random order per remote).
    Returns (local_path, original_name, claimed_name_or_None, remote_name)
    or (None,)*4."""
    tmp_dir = tempfile.mkdtemp(prefix="bsky_img_")
    for remote in get_mega_remotes():
        remote_folder = f"{remote}:{folder}"
        files = [f for f in rclone_list_files(remote_folder)
                 if not f.startswith(CLAIM_PREFIX) and _kind_from_filename(f) == "image"]
        if wanted_name:
            w = wanted_name.strip().lower()
            files = [f for f in files
                     if f.lower() == w or os.path.splitext(f.lower())[0] == os.path.splitext(w)[0]]
        else:
            random.shuffle(files)

        for name in files:
            source_name = name
            claimed = None
            if claim:
                claimed = rclone_claim(remote_folder, name)
                if claimed is None:
                    continue
                source_name = claimed
            local = os.path.join(tmp_dir, name)
            if rclone_download(remote_folder, source_name, local):
                return local, name, claimed, remote
            if claimed:
                rclone_move(f"{remote_folder}/{claimed}", f"{remote_folder}/{name}")
    return None, None, None, None


# ── Profiledata row assignment ────────────────────────────────────────────

def _norm_name(n):
    """Case/space/accent-insensitive name key for exact fullname matching."""
    import unicodedata
    n = unicodedata.normalize("NFKD", str(n or ""))
    n = "".join(c for c in n if not unicodedata.combining(c))
    return re.sub(r"\s+", " ", re.sub(r"[^\w\s]", "", n)).strip().lower()


def claim_profile_row(handle, cfg):
    tab = _resolve_tab_title(cfg["profiledata_sheet_name"])
    if not tab:
        print(f"Warning: tab '{cfg['profiledata_sheet_name']}' not found — profile setup skipped.")
        return None
    ensure_extra_columns(tab, ["ASSIGNED_TO"])

    values = sheets_get(qrange(tab, "A:ZZ")).get("values", [])
    header = hmap(values)
    img_c  = header.get("IMAGE_FILENAME") or header.get("IMAGE FILENAME")
    bio_c  = header.get("BIO") or header.get("CAPTION") or header.get("DESCRIPTION")
    name_c = header.get("FULLNAME") or header.get("FULL_NAME") or header.get("FULL NAME")
    asg_c  = header.get("ASSIGNED_TO")
    if img_c is None or asg_c is None:
        print(f"Warning: '{tab}' needs an 'image_filename' column — profile setup skipped.")
        return None

    def row_dict(r, new=False):
        return {
            "new": new,   # True = this account had NO assigned row until now
            "tab": tab, "row": r, "asg_col": asg_c,
            "image": cell(values, r, img_c),
            "bio":   cell(values, r, bio_c) if bio_c else "",
            "name":  cell(values, r, name_c) if name_c else "",
        }

    me = _normalize_handle(handle)

    # ── Strict mode: the Profiledata row MUST belong to this account's
    #    BSKY_HANDLE. No random rows. ──
    if cfg.get("profile_match_fullname", True):
        hcol = header.get("BSKY_HANDLE") or header.get("HANDLE")
        # 1) Profiledata row that lists THIS handle → use exactly that row.
        if hcol:
            # An exact BSKY_HANDLE row is authoritative even when IMAGE_FILENAME
            # is blank. Bio/name/pronouns can still be updated without an avatar.
            hrows = [r for r in range(2, len(values) + 1)
                     if _normalize_handle(cell(values, r, hcol)) == me]
            # Backward compatibility for older rows that were assigned before
            # BSKY_HANDLE was introduced; never require an image to match them.
            if not hrows:
                hrows = [r for r in range(2, len(values) + 1)
                         if _normalize_handle(cell(values, r, asg_c)) == me]
            if hrows:
                r = hrows[0]
                owner = _normalize_handle(cell(values, r, asg_c))
                if owner != me:
                    sheets_update(qrange(tab, f"{col_letter(asg_c)}{r}"), [[handle.lstrip("@")]])
                print(f"[profile-debug] {handle} → Profiledata row {r} (exact BSKY_HANDLE match, "
                      f"image={cell(values, r, img_c)!r}, name={cell(values, r, name_c)!r}).")
                # A handle-matched row is a first-time setup only when this
                # account has not already claimed it. Once ASSIGNED_TO matches,
                # leave the profile untouched on later posting runs.
                return row_dict(r, new=(owner != me))
        if not hcol:
            print(f"Warning: '{tab}' has no BSKY_HANDLE column — profile setup skipped. "
                  f"Add BSKY_HANDLE next to image_filename / bio / fullname.")
            return None
        print(f"Warning: no row in '{tab}' lists BSKY_HANDLE = {handle} (with an image_filename) "
              f"— profile setup skipped for this account.")
        return None

    # Row already assigned to this account (e.g. previous attempt failed) → reuse.
    for r in range(2, len(values) + 1):
        if _normalize_handle(cell(values, r, asg_c)) == me and cell(values, r, img_c):
            return row_dict(r)

    for r in range(2, len(values) + 1):
        if cell(values, r, asg_c) or not cell(values, r, img_c):
            continue
        rng = qrange(tab, f"{col_letter(asg_c)}{r}")
        fresh = sheets_get(rng).get("values", [])
        if fresh and fresh[0] and str(fresh[0][0]).strip():
            continue  # someone else just took it
        sheets_update(rng, [[handle.lstrip("@")]])
        print(f"[profile-debug] {handle} had no ASSIGNED_TO row — assigned Profiledata row {r}.")
        return row_dict(r, new=True)

    print(f"No free rows left in '{tab}' (all already assigned) — profile setup skipped.")
    return None


def release_profile_row(entry):
    if not entry.get("new"):
        return   # an earlier, successful assignment — keep it
    try:
        sheets_update(qrange(entry["tab"], f"{col_letter(entry['asg_col'])}{entry['row']}"), [[""]])
    except Exception as exc:
        print(f"Warning: could not release Profiledata row {entry['row']}: {exc}")

def _personalize_profile_preview_text(value, handle, link_url):
    """Personalize profile text for the account currently signed in.

    Any @mention/username in imported FULLNAME or BIO becomes this account's
    actual Bluesky handle. Any external URL or bare domain becomes this
    account's Credentials LINK_URL. Run domain replacement before inserting
    the Bluesky handle so its .bsky.social suffix is never mistaken for a URL.
    """
    text = str(value or "")
    bare_handle = str(handle or "").strip().lstrip("@")
    account_handle = "@" + bare_handle if bare_handle else ""

    account_link = str(link_url or "").strip()
    if account_link and not re.match(r"(?i)^https?://", account_link):
        account_link = "https://" + account_link.lstrip("/")

    # Replace web addresses and bare domains, but not domains inside @mentions.
    if account_link:
        domain_re = re.compile(
            r"(?i)(?<![@\w.-])(?:https?://|www\.)?"
            r"(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]{2,}"
            r"(?::[0-9]{2,5})?(?:/[^\s<>\"']*)?"
        )
        text = domain_re.sub(account_link, text)

    # Replace explicit placeholders and every @username/@handle mention.
    text = re.sub(
        r"(?i)\{(?:username|bsky_username|bsky_handle|handle)\}",
        bare_handle, text,
    )
    text = re.sub(
        r"(?i)\{(?:link|url)\}",
        account_link, text,
    )
    if account_handle:
        text = re.sub(
            r"(?<![\w.+-])@[A-Za-z0-9][A-Za-z0-9._-]*",
            account_handle, text,
        )
    return text.strip()

def load_profile_preview_data(handle, cfg):
    """Read the exact Profiledata row for this Bluesky handle.

    Existing ASSIGNED_TO rows remain reusable; assignment means profile ownership,
    not that the pinned preview has already been published.
    """
    tab = _resolve_tab_title(cfg.get("profiledata_sheet_name") or "Profiledata")
    if not tab:
        print(f"[pin-preview] Profiledata tab '{cfg.get('profiledata_sheet_name')}' not found.")
        return None

    ensure_extra_columns(tab, ["PIN_PREVIEW_STATUS", "PIN_PREVIEW_POST_URI"])
    values = sheets_get(qrange(tab, "A:ZZ")).get("values", [])
    header = hmap(values)
    image_col = header.get("IMAGE_FILENAME") or header.get("IMAGE FILENAME")
    # Profiledata caption is the preview card description; prefer it over BIO.
    bio_col = header.get("CAPTION") or header.get("BIO") or header.get("DESCRIPTION")
    name_col = header.get("FULLNAME") or header.get("FULL_NAME") or header.get("FULL NAME")
    handle_col = header.get("BSKY_HANDLE") or header.get("HANDLE")
    assigned_col = header.get("ASSIGNED_TO")
    preview_status_col = header.get("PIN_PREVIEW_STATUS")
    preview_uri_col = header.get("PIN_PREVIEW_POST_URI")

    if image_col is None:
        print(f"[pin-preview] '{tab}' has no image_filename column.")
        return None

    wanted = _normalize_handle(handle)
    exact_rows, assigned_rows = [], []
    for row_num in range(2, len(values) + 1):
        image_name = cell(values, row_num, image_col)
        if not image_name:
            continue
        row_handle = _normalize_handle(cell(values, row_num, handle_col)) if handle_col else ""
        assigned_to = _normalize_handle(cell(values, row_num, assigned_col)) if assigned_col else ""
        if row_handle == wanted:
            exact_rows.append(row_num)
        elif assigned_to == wanted:
            assigned_rows.append(row_num)

    matches = exact_rows or assigned_rows
    if not matches:
        print(f"[pin-preview] no Profiledata row with image_filename matched {handle}.")
        return None
    if len(matches) > 1:
        print(f"[pin-preview] {len(matches)} Profiledata rows match {handle}; "
              "selecting the first row not already posted.")

    def _profile_row_state(row_num):
        status_values = [
            cell(values, row_num, preview_status_col),
            cell(values, row_num, header.get("PREVIEW_STATUS")),
            cell(values, row_num, header.get("POST_STATUS")),
            cell(values, row_num, header.get("STATUS")),
            cell(values, row_num, header.get("IS_POSTED")),
            cell(values, row_num, header.get("POSTED")),
        ]
        states = [str(value).strip().lower() for value in status_values if value]
        posted = any(state in {
            "posted", "published", "complete", "completed", "done", "success",
            "already posted", "true", "yes", "1",
        } for state in states)
        uncertain = any(
            state.startswith("uncertain") or state.startswith("claimed")
            for state in states
        )
        return posted, uncertain, next((state for state in states if state), "")

    row_states = [(row_num, *_profile_row_state(row_num)) for row_num in matches]
    pending = [item for item in row_states if not item[1] and not item[2]]
    selected = pending[0] if pending else row_states[0]
    row_num, already_posted, blocked, row_status = selected
    if not pending and blocked:
        print(f"[pin-preview] matching Profiledata row {row_num} has state "
              f"{row_status!r}; refusing an automatic retry.")
    return {
        "tab": tab,
        "row": row_num,
        "image": cell(values, row_num, image_col),
        "bio": cell(values, row_num, bio_col) if bio_col else "",
        "name": cell(values, row_num, name_col) if name_col else "",
        "already_posted": already_posted,
        "blocked": blocked,
        "status": row_status,
        "status_col": preview_status_col,
        "uri_col": preview_uri_col,
    }


def mark_profile_preview_state(entry, status, post_uri=""):
    if not entry:
        return
    updates = [
        {"range": qrange(entry["tab"], f"{col_letter(entry['status_col'])}{entry['row']}"),
         "values": [[status]]}
    ]
    if post_uri:
        updates.append({
            "range": qrange(entry["tab"], f"{col_letter(entry['uri_col'])}{entry['row']}"),
            "values": [[post_uri]],
        })
    sheets_batch_update_values(updates)


def build_profiledata_preview_embed(client, handle, link_url, cfg, entry):
    """Build an external card using this account's Profiledata image/name/bio."""
    local = None
    try:
        local, actual_name, _claimed, remote = _download_mega_image(
            cfg["profile_images_folder"], entry["image"], claim=False
        )
        if not local or not os.path.isfile(local) or os.path.getsize(local) == 0:
            raise RuntimeError(
                f"Profiledata image '{entry['image']}' was not found in Mega folder "
                f"'{cfg['profile_images_folder']}' (searched all Mega remotes)."
            )
        data = _prep_image_bytes(local, cfg["max_thumb_bytes"])
        if not data:
            raise RuntimeError(f"Could not prepare Profiledata image '{entry['image']}'.")
        thumb = client.upload_blob(data).blob
        title = _personalize_profile_preview_text(entry["name"], handle, link_url) or handle.lstrip("@")
        description = _personalize_profile_preview_text(entry["bio"], handle, link_url) or title
        preview = {"final_url": link_url, "title": title[:300], "description": description[:1000]}
        print(f"[pin-preview] custom card from Profiledata row {entry['row']}: "
              f"image={actual_name!r}, remote={remote!r}, title={title!r}")
        return _external_embed(link_url, preview, thumb)
    finally:
        if local:
            try:
                os.remove(local)
            except OSError:
                pass


# ── Profile record writing ────────────────────────────────────────────────

def _profile_supports(field):
    try:
        return field in models.AppBskyActorProfile.Record.model_fields
    except Exception:
        return False


def _apply_profile_updates(client, updates, attempts=5):
    """Update the profile record the same way as the standalone avatar
    script: fetch the current record, set fields on it, put_record with
    swap_record, retry up to `attempts` times with backoff."""
    did = client.me.did
    last = None
    for attempt in range(1, attempts + 1):
        try:
            current = client.app.bsky.actor.profile.get(did, "self")
            record = current.value
            for k, v in updates.items():
                setattr(record, k, v)
            client.com.atproto.repo.put_record(
                models.ComAtprotoRepoPutRecord.Data(
                    repo=did,
                    collection=models.ids.AppBskyActorProfile,
                    rkey="self",
                    swap_record=current.cid,
                    record=record,
                )
            )
            return
        except Exception as exc:
            last = exc
            print(f"[profile-debug] profile write attempt {attempt}/{attempts} failed: "
                  f"{type(exc).__name__}: {exc}")
            if "RecordNotFound" in str(exc) or "Could not locate record" in str(exc):
                # no profile record yet → create it
                client.com.atproto.repo.put_record(
                    models.ComAtprotoRepoPutRecord.Data(
                        repo=did, collection=models.ids.AppBskyActorProfile, rkey="self",
                        record=models.AppBskyActorProfile.Record(**updates),
                    )
                )
                return
            if attempt < attempts:
                time.sleep(5 * attempt)
    raise last


def _record_avatar_cid(client):
    try:
        got = client.app.bsky.actor.profile.get(client.me.did, "self")
        return _blob_cid(getattr(got.value, "avatar", None))
    except Exception:
        return ""


def _remove_avatar(client):
    """Step 1: clear the existing avatar so the new one cannot be skipped
    or shadowed by a broken/old blob."""
    try:
        _apply_profile_updates(client, {"avatar": None})
    except Exception as exc:
        print(f"[profile-debug] clearing avatar failed: {type(exc).__name__}: {exc}")
    for _ in range(3):
        if not _record_avatar_cid(client):
            print("[profile-debug] old avatar removed from profile record.")
            return True
        time.sleep(2)
    print("[profile-debug] WARNING: avatar still present after clear attempt.")
    return False


def _recreate_profile_record(client, extra_updates):
    """Last resort: delete the profile record entirely and write a fresh one
    (keeps name/bio/banner/pinned post that we can still read)."""
    did = client.me.did
    keep = {}
    try:
        got = client.app.bsky.actor.profile.get(did, "self")
        for f in ("display_name", "description", "banner", "pinned_post",
                  "pronouns", "website", "joined_via_starter_pack", "labels"):
            v = getattr(got.value, f, None)
            if v:
                keep[f] = v
    except Exception:
        pass
    keep.update(extra_updates)
    try:
        client.com.atproto.repo.delete_record(
            models.ComAtprotoRepoDeleteRecord.Data(
                repo=did, collection="app.bsky.actor.profile", rkey="self")
        )
    except Exception as exc:
        print(f"[profile-debug] delete_record: {type(exc).__name__}: {exc}")
    keep = {k: v for k, v in keep.items() if k in models.AppBskyActorProfile.Record.model_fields}
    client.com.atproto.repo.put_record(
        models.ComAtprotoRepoPutRecord.Data(
            repo=did, collection="app.bsky.actor.profile", rkey="self",
            record=models.AppBskyActorProfile.Record(**keep),
        )
    )
    print("[profile-debug] profile record recreated from scratch.")


def _fit_bio(bio, extras):
    """Bio body + extra lines (pronouns/link), trimmed so the total fits 256."""
    extras = [e for e in extras if e]
    tail = ("\n" + "\n".join(extras)) if extras else ""
    body = (bio or "").strip()
    if grapheme_len(body + tail) <= BIO_MAX_GRAPHEMES:
        return body + tail
    budget = BIO_MAX_GRAPHEMES - grapheme_len(tail) - 1
    while body and grapheme_len(body) > budget:
        body = body[:-1]
    return (body.rstrip() + "…" + tail) if body else tail.strip()

def _blob_cid(blob):
    """Best-effort CID string of a BlobRef (works for model or dict)."""
    if blob is None:
        return ""
    ref = getattr(blob, "ref", None)
    if ref is None and isinstance(blob, dict):
        ref = blob.get("ref")
    link = getattr(ref, "link", None)
    if link is None and isinstance(ref, dict):
        link = ref.get("$link")
    return str(link or ref or "")


def _square_avatar_bytes(path, size=800):
    """Center-crop to a square, resize, and save as JPEG (<900 KB)."""
    from PIL import Image, ImageOps
    img = Image.open(path)
    img = ImageOps.exif_transpose(img)
    if img.mode != "RGB":
        img = img.convert("RGB")
    w, h = img.size
    side = min(w, h)
    left, top = (w - side) // 2, (h - side) // 2
    img = img.crop((left, top, left + side, top + side))
    if side != size:
        img = img.resize((size, size), Image.LANCZOS)
    for q in (92, 85, 75, 65, 55):
        buf = io.BytesIO()
        img.save(buf, format="JPEG", quality=q, optimize=True)
        if buf.tell() <= 900 * 1024:
            return buf.getvalue()
    return buf.getvalue()


def _avatar_url_is_healthy(url):
    """True only if the CDN URL returns a real, non-blank image."""
    if not url:
        return False
    try:
        r = requests.get(url, headers=REQUEST_HEADERS, timeout=20)
        if r.status_code != 200 or "image" not in r.headers.get("Content-Type", ""):
            print(f"[profile-debug] avatar URL check: HTTP {r.status_code}, "
                  f"type={r.headers.get('Content-Type')!r}")
            return False
        from PIL import Image, ImageStat
        img = Image.open(io.BytesIO(r.content)).convert("RGB")
        if min(img.size) < 100:
            print(f"[profile-debug] avatar is tiny: {img.size}")
            return False
        stddev = max(ImageStat.Stat(img).stddev)
        if stddev < 3:
            print(f"[profile-debug] avatar looks blank (stddev={stddev:.2f}).")
            return False
        return True
    except Exception as exc:
        print(f"[profile-debug] avatar URL check failed: {type(exc).__name__}: {exc}")
        return False


def _verify_avatar_saved(client, handle, expected_cid, attempts=6, wait=5):
    """Wait until the profile record holds the new avatar AND the CDN
    serves a valid image for it."""
    for i in range(1, attempts + 1):
        time.sleep(wait)
        try:
            got = client.app.bsky.actor.profile.get(client.me.did, "self")
            rec_cid = _blob_cid(getattr(got.value, "avatar", None))
            view = client.get_profile(actor=handle)
            url = getattr(view, "avatar", None) or ""
            rec_ok = (rec_cid == expected_cid)
            cdn_ok = bool(url) and expected_cid in url and _avatar_url_is_healthy(url)
            print(f"[profile-debug] verify {i}/{attempts}: record_has_new_avatar={rec_ok} "
                  f"cdn_ok={cdn_ok}")
            if rec_ok and cdn_ok:
                return True
        except Exception as exc:
            print(f"[profile-debug] verify {i}/{attempts} error: {type(exc).__name__}: {exc}")
    return False
_AVATAR_REPLACED = set()


def run_profile_setup(client, handle, cfg):
    profile = client.get_profile(actor=handle)

    view_avatar = getattr(profile, "avatar", None)
    view_desc   = getattr(profile, "description", None)
    view_name   = getattr(profile, "display_name", None)

    rec_avatar, rec_desc, rec_name, record_ok = None, None, None, False
    try:
        got = client.app.bsky.actor.profile.get(client.me.did, "self")
        rec_avatar = getattr(got.value, "avatar", None)
        rec_desc   = getattr(got.value, "description", None)
        rec_name   = getattr(got.value, "display_name", None)
        record_ok  = True
    except Exception as exc:
        print(f"[profile-debug] No profile record yet: {type(exc).__name__}: {exc}")

    has_avatar_record = bool(rec_avatar) if record_ok else bool(view_avatar)
    # An avatar record only counts if the image behind it is really valid.
    avatar_healthy = has_avatar_record and _avatar_url_is_healthy(view_avatar)
    has_name = bool(((rec_name if record_ok else view_name) or "").strip())
    has_desc = bool(((rec_desc if record_ok else view_desc) or "").strip())
    force    = cfg.get("profile_force_setup", False)

    # Avatar is ALWAYS replaced when profile setup is enabled (once per run,
    # so a looping account doesn't re-upload every cycle). Name / bio /
    # pronouns are only written when missing (or PROFILE_FORCE_SETUP=true).
    global _AVATAR_REPLACED
    need_avatar = handle not in _AVATAR_REPLACED
    need_name   = force or not has_name
    need_desc   = force or not has_desc
    print(f"[profile-debug] avatar_record={has_avatar_record} avatar_healthy={avatar_healthy} "
          f"name={has_name} bio={has_desc} force={force} -> need avatar={need_avatar}, "
          f"name={need_name}, bio={need_desc}")

    need_banner = cfg["profile_cover_enabled"] and not getattr(profile, "banner", None)
    if not (need_avatar or need_name or need_desc or need_banner):
        print("Profile setup: avatar, name and bio are all present and valid — skipping.")
        return

    entry = claim_profile_row(handle, cfg)
    if entry is None:
        print("Profile setup: no Profiledata row available (see warning above).")
        return
    if not entry.get("new"):
        # Already in ASSIGNED_TO → skip EVERYTHING (picture, name, bio,
        # pronouns, cover), even when PROFILE_FORCE_SETUP=true.
        print(f"Profile setup: {handle} is already in ASSIGNED_TO (Profiledata row "
              f"{entry['row']}) — skipping profile setup completely.")
        return
    if entry.get("new"):
        # Account was not in ASSIGNED_TO yet → full profile setup:
        # picture + name + bio + pronouns (+ link/cover if enabled).
        need_avatar = need_name = need_desc = True
        need_banner = bool(cfg["profile_cover_enabled"])
        print("[profile-debug] first-time profile setup → updating avatar, name, bio, pronouns.")
    profile_name = _personalize_profile_preview_text(entry["name"], handle, cfg.get("link_url", ""))
    profile_bio = _personalize_profile_preview_text(entry["bio"], handle, cfg.get("link_url", ""))
    print(f"[profile-debug] Using Profiledata row {entry['row']}: "
          f"image={entry['image']!r} name={profile_name!r} bio={profile_bio[:60]!r}")

    # A missing image must not block text profile updates. The avatar is
    # changed only when this matching Profiledata row names an image.
    if not str(entry.get("image") or "").strip():
        if need_avatar or need_banner:
            print(f"[profile-debug] no IMAGE_FILENAME for {handle}; updating text fields only.")
        need_avatar = False
        need_banner = False

    local = None
    try:
        updates = {}
        new_cid = ""
        img_bytes = None

        if need_avatar or need_banner:
            local, _name, _claimed, _remote = _download_mega_image(
                cfg["profile_images_folder"], entry["image"])
            if not local or not os.path.exists(local) or os.path.getsize(local) == 0:
                print(f"[profile-debug] WARNING: image '{entry['image']}' not found/empty in "
                      f"Mega folder '{cfg['profile_images_folder']}' (searched all Mega remotes); "
                      "continuing with bio/name/pronouns.")
                need_avatar = False
                need_banner = False
            else:
                print(f"[profile-debug] downloaded {local} ({os.path.getsize(local)/1024:.0f} KB) "
                      f"from remote '{_remote}'")
                with open(local, "rb") as _f:
                    img_bytes = _f.read()
                if len(img_bytes) > 950 * 1024:
                    print(f"[profile-debug] image is {len(img_bytes)/1024:.0f} KB — shrinking to fit.")
                    img_bytes = _square_avatar_bytes(local)
                print(f"[profile-debug] avatar bytes ready: {len(img_bytes)/1024:.0f} KB")

            if need_avatar:
                # Upload, then replace record.avatar (same as standalone script).
                blob = client.upload_blob(img_bytes).blob
                new_cid = _blob_cid(blob)
                print(f"[profile-debug] avatar blob uploaded: cid={new_cid} "
                      f"size={getattr(blob, 'size', '?')} mime={getattr(blob, 'mime_type', '?')}")
                updates["avatar"] = blob
            if need_banner:
                updates["banner"] = client.upload_blob(img_bytes).blob

        if need_name and profile_name:
            updates["display_name"] = profile_name[:NAME_MAX_GRAPHEMES]

        extras = []
        pron = cfg["profile_pronouns"].strip()
        if cfg["profile_pronouns_enabled"] and pron and (need_name or need_desc):
            if _profile_supports("pronouns"):
                updates["pronouns"] = pron
            else:
                extras.append(pron)
        if cfg["profile_link_enabled"]:
            extras.append(cfg["link_url"])
        if need_desc:
            resolved_bio = _fit_bio(profile_bio, extras)
            if resolved_bio:
                updates["description"] = resolved_bio
            else:
                print(f"[profile-debug] Profiledata row {entry['row']} has an empty BIO; "
                      "preserving the account's existing Bluesky description.")

        if not updates:
            print("Profile setup: nothing to update.")
            return

        _apply_profile_updates(client, updates)
        print(f"Profile record written: fields={sorted(updates.keys())}")

        # ── Wait for the avatar to be really saved before moving on ──
        if need_avatar:
            ok = _verify_avatar_saved(client, handle, new_cid)
            retries = 0
            while not ok and retries < 2:
                retries += 1
                print(f"[profile-debug] avatar not confirmed — re-uploading (retry {retries}/2)…")
                blob = client.upload_blob(img_bytes).blob
                new_cid = _blob_cid(blob)
                _apply_profile_updates(client, {"avatar": blob})
                ok = _verify_avatar_saved(client, handle, new_cid)
            if not ok:
                print("[profile-debug] normal update failed — removing avatar and recreating record…")
                try:
                    _remove_avatar(client)
                    blob = client.upload_blob(img_bytes).blob
                    new_cid = _blob_cid(blob)
                    _recreate_profile_record(client, {"avatar": blob, **{
                        k: v for k, v in updates.items() if k != "avatar"}})
                    ok = _verify_avatar_saved(client, handle, new_cid)
                except Exception as exc:
                    print(f"[profile-debug] recreate failed: {type(exc).__name__}: {exc}")
            _AVATAR_REPLACED.add(handle)
            if ok:
                print(f"✓ Profile picture saved and verified for {handle}.")
            else:
                print(f"⚠ WARNING: profile picture for {handle} could NOT be verified after "
                      f"retries. Check the image in Mega ({entry['image']}) and the profile.")
        print(f"✓ Profile updated for {handle}: fields={sorted(updates.keys())}")
    except Exception:
        release_profile_row(entry)
        raise
    finally:
        if local:
            try:
                os.remove(local)
            except OSError:
                pass

# ── Pinned preview post ───────────────────────────────────────────────────

def run_pin_preview(client, handle, cfg):
    if (cfg.get("pinned_post_uri") or "").strip():
        return False  # Already pinned on an earlier cycle; normal posting may proceed.
    profile = client.get_profile(actor=handle)
    if getattr(profile, "pinned_post", None):
        print("Pinned preview: account already has a pinned post — skipping.")
        return False  # Existing pin; this is not a new preview attempt.
    if not _profile_supports("pinned_post"):
        raise RuntimeError("Installed atproto SDK has no pinned_post support — "
                           "run: pip install -U atproto")

    link_url = cfg["link_url"]
    if not link_url:
        print("[pin-preview] no account LINK_URL is configured; skipping.")
        return False
    mode = pick_preview_mode(cfg["pin_preview_mode"], cfg["link_preview_custom_pct"])
    print(f"[pin-preview] preview source: {mode}")
    profile_entry = None
    try:
        embed = None
        if mode == "custom":
            profile_entry = load_profile_preview_data(handle, cfg)
            if profile_entry and (profile_entry["already_posted"] or profile_entry["blocked"]):
                print(f"[pin-preview] Profiledata row {profile_entry['row']} is already "
                      f"{profile_entry['status'] or 'posted/claimed'}; skipping duplicate preview.")
                return True
            if not profile_entry:
                raise LinkPreviewNotReady(
                    f"No account-matched Profiledata image is available for {handle}."
                )
            embed = build_profiledata_preview_embed(client, handle, link_url, cfg, profile_entry)

        if mode == "og":
            # Initial OG lookup plus a small, configurable retry budget (default: 2 retries).
            max_checks = max(1, cfg.get("pin_preview_og_retries", 2) + 1)
            preview, thumb = wait_for_og_preview(client, link_url, cfg, max_checks=max_checks)
            has_title = bool(preview and preview.get("title") and
                             preview["title"].strip() != link_url.strip())
            if has_title and thumb:
                embed = _external_embed(link_url, preview, thumb)
                print(f"[pin-preview] OG card is ready after up to {max_checks} checks.")
            else:
                print(f"[pin-preview] OG card incomplete after {max_checks} checks; "
                      "falling back to this account's Profiledata image/name/bio.")
                profile_entry = load_profile_preview_data(handle, cfg)
                if not profile_entry:
                    raise LinkPreviewNotReady(
                        f"OG preview unavailable and no Profiledata row matched {handle}."
                    )
                if profile_entry["already_posted"] or profile_entry["blocked"]:
                    print(f"[pin-preview] Profiledata row {profile_entry['row']} is already "
                          f"{profile_entry['status'] or 'posted/claimed'}; "
                          "not publishing a duplicate custom preview.")
                    return True
                embed = build_profiledata_preview_embed(
                    client, handle, link_url, cfg, profile_entry
                )

        tags = get_account_hashtags() if cfg["hashtags_enabled_link"] else []
        caption = resolve_body_caption("")
        # Pinned previews are link posts too: when link auto-captioning is on,
        # do not let an empty sheet caption suppress the preview's useful text.
        if not caption and cfg.get("caption_enabled", True) and cfg.get("auto_caption_enabled_link", True):
            caption = ""
            if profile_entry:
                caption = (profile_entry.get("bio") or profile_entry.get("name") or "").strip()
            if not caption and mode == "og" and preview:
                caption = "\n".join(
                    part.strip() for part in
                    (preview.get("title", ""), preview.get("description", "")) if part and part.strip()
                )
            if not caption:
                caption = generate_body_caption()
            print("[pin-preview] auto-caption enabled; using Profiledata/preview text fallback.")
        tb = build_link_caption_text(caption, tags,
                                     fallback_url=(link_url if embed is None else None))
        resp = client.send_post(text=tb, embed=embed)
    except LinkPreviewNotReady as exc:
        print(f"[pin-preview] {exc} Pinned post skipped for now; will retry next run.")
        return True  # Reserve this cycle for the preview; do not send media too.
    except Exception as exc:
        if profile_entry and _is_ambiguous_publish_timeout(exc):
            try:
                mark_profile_preview_state(profile_entry, "UNCERTAIN")
            except Exception as state_exc:
                print(f"[pin-preview] WARNING: could not save UNCERTAIN state: {state_exc}")
        raise

    print(f"✓ Preview post published: {resp.uri}")
    if profile_entry:
        try:
            mark_profile_preview_state(profile_entry, "posted", resp.uri)
        except Exception as exc:
            print(f"WARNING: preview was published but Profiledata status could not be saved: {exc}")
    try:
        _write_creds_cell("PINNED_POST_URI", resp.uri)
    except Exception as exc:
        print(f"Warning: could not save PINNED_POST_URI: {exc}")

    ref = models.ComAtprotoRepoStrongRef.Main(uri=resp.uri, cid=resp.cid)
    pinned = False
    for attempt in range(1, 4):
        try:
            _apply_profile_updates(client, {"pinned_post": ref})
            print("✓ Preview post pinned to profile.")
            pinned = True
            break
        except Exception as exc:
            print(f"  pin attempt {attempt}/3 failed: {exc}")
            time.sleep(2 * attempt)
    if not pinned:
        print("[pin-preview] Preview was published but pinning failed; stopping this cycle to avoid a second post.")
    return True  # Publishing the preview consumes this cycle.


# ═══════════════════════════════════════════════════════════════════════════
#  DISCOVER MODE (GitHub Actions: which rows should this repo run)
# ═══════════════════════════════════════════════════════════════════════════

def run_discover():
    """Discover which account rows THIS repo should run (sticky
    ASSIGNED_REPO assignment, capped by MAX_ACCOUNTS_PER_RUN). This is
    unrelated to the removed per-cycle account lock; Colab --rows runs
    never use it."""
    ensure_required_tabs()
    ensure_extra_columns(CREDS_TAB, [
        "ASSIGNED_REPO", "ASSIGNED_STATUS", "ASSIGNED_AT",
        "VIDEO_COUNT_TODAY", "VIDEO_COUNT_DATE",
    ])

    core = load_core_data(force=True)
    creds_values = core["creds"]
    if not creds_values:
        print(f"::error::'{CREDS_TAB}' tab not found or empty in the spreadsheet.")
        sys.exit(1)
    header = hmap(creds_values)

    def hidx(*names):
        for n in names:
            if n.upper() in header:
                return header[n.upper()]
        return None

    handle_col = hidx("BSKY_HANDLE")
    status_col = hidx("ACCOUNT_STATUS")
    repo_col   = hidx("ASSIGNED_REPO")
    astatus_col = hidx("ASSIGNED_STATUS")
    at_col     = hidx("ASSIGNED_AT")

    if handle_col is None:
        print(f"::error::'{CREDS_TAB}' needs a 'BSKY_HANDLE' column.")
        sys.exit(1)

    force_row = get_env("FORCE_ACCOUNT_ROW", required=False)
    if force_row:
        try:
            eligible = [max(1, int(force_row))]
        except ValueError:
            print(f"::error::FORCE_ACCOUNT_ROW={force_row!r} is not a valid row number.")
            sys.exit(1)
        print(f"FORCE_ACCOUNT_ROW set — running only row {eligible[0]} "
              f"(eligibility filter, assignment and MAX_ACCOUNTS_PER_RUN cap skipped).")
    else:
        owned = []
        free  = []

        for excel_row in range(2, len(creds_values) + 1):
            handle = cell(creds_values, excel_row, handle_col)
            if not handle:
                continue
            acct_status = cell(creds_values, excel_row, status_col).lower() if status_col else ""
            if any(marker in acct_status for marker in SKIP_STATUS_MARKERS):
                print(f"Skipping row {excel_row - 1} ({handle}) — status: {acct_status!r}")
                continue

            assigned_repo = cell(creds_values, excel_row, repo_col) if repo_col else ""
            assigned_status = cell(creds_values, excel_row, astatus_col) if astatus_col else ""

            data_idx = excel_row - 1
            if assigned_repo == CURRENT_REPO:
                owned.append(data_idx)
                print(f"  Owned by us: row {data_idx} ({handle})")
            elif assigned_repo and assigned_status.lower() == ASSIGN_STATUS_IN_USE.lower():
                print(f"  Locked by other repo '{assigned_repo}': row {data_idx} ({handle}) — skipped")
            else:
                free.append((data_idx, excel_row, handle))

        def _claim(data_idx, excel_row, handle):
            now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            data = []
            if repo_col is not None:
                data.append({"range": qrange(CREDS_TAB, f"{col_letter(repo_col)}{excel_row}"),
                             "values": [[CURRENT_REPO]]})
            if astatus_col is not None:
                data.append({"range": qrange(CREDS_TAB, f"{col_letter(astatus_col)}{excel_row}"),
                             "values": [[ASSIGN_STATUS_IN_USE]]})
            if at_col is not None:
                data.append({"range": qrange(CREDS_TAB, f"{col_letter(at_col)}{excel_row}"),
                             "values": [[now]]})
            if data:
                sheets_batch_update_values(data)
            print(f"  Claimed free row {data_idx} ({handle}) for repo '{CURRENT_REPO}'.")
            owned.append(data_idx)

        limit_raw = get_env("MAX_ACCOUNTS_PER_RUN", required=False)
        if not limit_raw:
            limit_raw = core["settings"].get("MAX_ACCOUNTS_PER_RUN", "")

        limit = None
        if limit_raw:
            try:
                limit = max(1, int(limit_raw))
            except ValueError:
                print(f"Warning: MAX_ACCOUNTS_PER_RUN={limit_raw!r} is not a valid number — no hard cap.")

        if limit is not None:
            print(f"MAX_ACCOUNTS_PER_RUN={limit} — this repo may run at most {limit} account(s).")
            if len(owned) > limit:
                print(f"Note: this repo already owns {len(owned)} accounts (more than the current "
                      f"limit of {limit}). Continuing with all owned accounts; no new claims.")
            else:
                slots_left = limit - len(owned)
                for data_idx, excel_row, handle in free[:slots_left]:
                    _claim(data_idx, excel_row, handle)
        else:
            for data_idx, excel_row, handle in free:
                _claim(data_idx, excel_row, handle)
        eligible = owned

        if not eligible:
            print(f"::error::No eligible account rows for repo '{CURRENT_REPO}' in '{CREDS_TAB}'. "
                  f"Either all accounts are banned/suspended, or they are already assigned to "
                  f"other repositories and this repo has none of its own.")
            sys.exit(1)

    print(f"Account rows for this workflow run (repo={CURRENT_REPO}): {eligible}")
    rows_csv = ",".join(str(r) for r in eligible)

    gh_output = os.environ.get("GITHUB_OUTPUT")
    if gh_output:
        with open(gh_output, "a") as f:
            f.write(f"rows={rows_csv}\n")
            f.write(f"count={len(eligible)}\n")
    else:
        print("\n(Running outside GitHub Actions — no GITHUB_OUTPUT file)")
        print(f"Discovered rows : {rows_csv}")
        print(f"Count           : {len(eligible)}")
        print("You can now run them with:")
        print(f"  python bsky_poster.py --rows {eligible[0]}-{eligible[-1]}")


# ═══════════════════════════════════════════════════════════════════════════
#  MAIN CYCLE
# ═══════════════════════════════════════════════════════════════════════════

def run_once():
    cfg = refresh_account_config()
    handle = cfg["handle"]

    # Get (or keep) a live proxy for this account before doing anything else.
    proxy_url = ensure_account_proxy(cfg)
    cfg = _cfg()   # pick up any proxy_ip/proxy_port just written to the cache

    print_target_account(handle)
    try:
        client = build_bsky_client(proxy_url)
    except ProxyClientBuildError as exc:
        # Never fall back to an unproxied client when a proxy is required.
        raise NoProxyAvailableError(str(exc)) from exc

    try:
        client.login(handle, cfg["app_pw"])
    except Exception as exc:
        err = str(exc)
        if proxy_url and _looks_like_proxy_error(exc):
            ip, port = cfg.get("proxy_ip", ""), cfg.get("proxy_port", "")
            if ip and port:
                release_or_kill_proxy(ip, port, alive=False)
                _clear_account_proxy()
            print(f"Login failed through proxy {proxy_url} — marked dead; "
                  f"a new proxy will be picked next cycle: {exc}")
            raise
        if "AccountTakedown" in err or "AccountSuspended" in err:
            raise AccountTakenDownError(f"Account {handle} taken down/suspended.") from exc
        if "AuthenticationRequired" in err or "Invalid identifier or password" in err:
            raise AccountTakenDownError(
                f"Auth failed for {handle} — check BSKY_HANDLE / BSKY_APP_PW in Credentials row {ACCOUNT_ROW}."
            ) from exc
        raise

    _write_account_status("Active")

    # ── Profile setup (only if account has no profile picture) ──
    if cfg.get("profile_setup_enabled"):
        try:
            run_profile_setup(client, handle, cfg)
        except Exception as exc:
            print(f"Warning: profile setup failed: {type(exc).__name__}: {exc}")
            traceback.print_exc()

    # ── Preview-image post, published first and pinned ──
    if cfg.get("pin_preview_enabled"):
        try:
            preview_cycle = run_pin_preview(client, handle, cfg)
            cfg = _cfg()
            if preview_cycle:
                print("[pin-preview] Preview attempt handled; skipping all regular posts in this cycle. Regular posting can begin on the next run after the preview is pinned.")
                return
        except Exception as exc:
            print(f"Warning: pinned preview post failed: {type(exc).__name__}: {exc}")
            traceback.print_exc()
            # Do not send a second post after any failed/ambiguous preview attempt.
            print("[pin-preview] Stopping this cycle after preview error; no regular post will be sent.")
            return

    if cfg["enable_report"]:
        run_report(client, handle, cfg)

    preferred = choose_media_kind()
    print(f"Post-type chosen for this cycle: {preferred}")

    # ── previewLink path ────────────────────────────────────────────────
    if preferred == "previewLink":
        entry = pick_next_url()
        if entry is None:
            print("No unposted rows left in LinkPlan — falling back to image/video this cycle.")
            preferred = random.choice(["image", "video"])
        else:
            if not claim_url_row(entry):
                print("Lost claim race on this LinkPlan row; will try again next cycle.")
                return

            # LinkPlan 'hashtags' column wins; else account hashtags (if enabled for link posts)
            tags = resolve_hashtags("previewLink", entry.get("hashtags", ""))
            try:
                post_link_card(
                    client, entry["url"], entry["caption"], tags,
                    cfg["preview_timeout"], cfg["max_thumb_bytes"],
                    auto_caption_enabled=cfg["auto_caption_enabled_link"],
                )
            except LinkPreviewNotReady as exc:
                release_url_claim(entry)
                release_active_hashtag_set()
                print(f"{exc} Row released — it will be retried on a later cycle.")
                return
            except Exception as exc:
                err = str(exc)
                release_url_claim(entry)
                release_active_hashtag_set(uncertain=_is_ambiguous_publish_timeout(exc))
                if "AccountTakedown" in err or "AccountSuspended" in err:
                    raise AccountTakenDownError(f"Account {handle} taken down mid-cycle.") from exc
                print(f"previewLink post failed for {entry['url']} — claim released: {exc}")
                raise

            finish_active_hashtag_set("posted")
            mark_url_posted(entry)
            return

    # ── image/video path (Mega remotes are used in order: mega1, mega2 ...) ──
    images_values = load_plan_data(get_post_plan_tab_name(), get_link_plan_tab_name()).get("by_tab", {}).get("Images", [])
    album_mode = len(images_values) > 1 and any(str(v).strip().casefold() == "folder" for v in images_values[0])
    album_items = fetch_album_images_across_remotes() if preferred == "image" and album_mode else []

    if album_items:
        caption = album_items[0].get("caption", "")
        tags_raw = album_items[0].get("hashtags", "")
        try:
            tags = resolve_hashtags("image", tags_raw)
            add_link = should_add_link("image")
            post_album_images_to_bluesky(client, album_items, caption, tags, add_link)
        except Exception as exc:
            err = str(exc)
            if "AccountTakedown" in err or "AccountSuspended" in err:
                release_album_image_files(album_items)
                raise AccountTakenDownError(f"Account {handle} taken down mid-cycle.") from exc
            if _is_ambiguous_publish_timeout(exc):
                try:
                    release_active_hashtag_set(uncertain=True)
                except Exception:
                    pass
                # Keep claimed files out of circulation: the publish may have succeeded.
                for item in album_items:
                    try: os.remove(item["local_path"])
                    except OSError: pass
                raise RuntimeError("Uncertain album image publish; claimed files retained for manual reconciliation.") from exc
            release_active_hashtag_set()
            release_album_image_files(album_items)
            raise
        finish_active_hashtag_set("posted")
        mark_album_images_posted(album_items)
        finish_album_image_files(album_items)
        return

    plan = load_post_plan()
    if not plan and not album_mode:
        raise NoMediaFoundError("Post-plan sheet has no usable rows.")

    # Album mode owns all image posts. Legacy PostPlan remains the video source.
    # If this account has no image pending in its assigned album, try a video only.
    if album_mode and preferred == "image":
        file, path, kind, caption, row_num, sheet_tags_raw = fetch_media_across_remotes("video", plan, allow_fallback=False)
    else:
        file, path, kind, caption, row_num, sheet_tags_raw = fetch_media_across_remotes(preferred, plan, allow_fallback=not album_mode)

    if not file:
        raise NoMediaFoundError(
            "No pending assigned album image or matching PostPlan video on configured MEGA remotes."
            if album_mode else
            "No unposted Mega file matching the post-plan sheet on any Mega remote "
            f"({', '.join(get_mega_remotes())})."
        )

    original_name = file["original_name"]
    claimed_name  = file["claimed_name"]
    remote_name   = file["remote"]
    print(f"Posting '{original_name}' from Mega remote '{remote_name}'.")

    try:
        if kind == "image":
            path = compress_image_under_limit(path)
        cfg = _cfg()
        tags = resolve_hashtags(kind, sheet_tags_raw)
        add_link = should_add_link(kind)
        post_to_bluesky(client, original_name, path, kind, caption, tags, add_link)
    except Exception as exc:
        err = str(exc)
        if "AccountTakedown" in err or "AccountSuspended" in err:
            release_claim(claimed_name, original_name, remote_name)
            raise AccountTakenDownError(f"Account {handle} taken down mid-cycle.") from exc
        if _is_ambiguous_publish_timeout(exc):
            try:
                release_active_hashtag_set(uncertain=True)
                mark_post_uncertain(original_name, row_num)
            except Exception as status_exc:
                print(f"WARNING: could not persist UNCERTAIN status: {status_exc}")
            try: os.remove(path)
            except OSError: pass
            raise RuntimeError(f"Uncertain Bluesky publish outcome for {original_name}; automatic retry blocked.") from exc
        release_active_hashtag_set()
        release_claim(claimed_name, original_name, remote_name)
        raise
    finish_active_hashtag_set("posted")
    mark_posted(original_name, row_num)
    move_file_to_processed(claimed_name, original_name, remote_name)
    if kind == "video":
        increment_video_count()
    try: os.remove(path)
    except OSError: pass


def _handle_account_banned(exc):
    """Shared handler: record status, free the proxy, write marker file."""
    handle  = (_account_config or {}).get("handle", "unknown")
    err_str = str(exc)
    reason  = ("🔑 AUTH FAILED — check handle/app-password in sheet"
               if "Auth failed" in err_str or "app password" in err_str
               else "⛔ ACCOUNT TAKEN DOWN / BANNED")
    print(f"\n{'='*60}\n{err_str}\n→ {reason}\n{'='*60}\n")
    _write_account_status(reason)
    log_account_problem(handle, status=reason)
    ip, port = (_account_config or {}).get("proxy_ip", ""), (_account_config or {}).get("proxy_port", "")
    if ip and port:
        release_or_kill_proxy(ip, port, alive=True)
        _clear_account_proxy()
    with open("ACCOUNT_BANNED", "w") as f:
        f.write(f"{handle}: {reason}\n")


def _startup_checks():
    global ACCOUNT_ROW
    if get_bool_env("SKIP_STARTUP_CHECKS", False):
        # Tabs/columns/default settings were already verified once by
        # `--setup` in this batch: skip those ~8 Sheets calls per row.
        get_mega_remotes()
        ACCOUNT_ROW = resolve_account_row()
        load_account_config()
        return
    ensure_required_tabs()
    ensure_extra_columns(CREDS_TAB, [
        "PROXY_IP", "PROXY_PORT", "PROXY_ASSIGNED_AT",
        "VIDEO_COUNT_TODAY", "VIDEO_COUNT_DATE", "PINNED_POST_URI",
    ])
    ensure_extra_columns(PROXIES_TAB, PROXY_TRACKING_COLUMNS)
    ensure_settings_defaults()
    ensure_report_header()
    get_mega_remotes()
    ACCOUNT_ROW = resolve_account_row()
    load_account_config()


def main():
    if START_JITTER_MAX_SECONDS > 0:
        delay = random.uniform(0, START_JITTER_MAX_SECONDS)
        print(f"Startup jitter: sleeping {delay:.1f}s to spread out Sheets API bursts "
              f"across parallel account jobs…")
        time.sleep(delay)

    try:
        _startup_checks()
    except Exception as exc:
        print(f"\n{'='*60}\nFATAL: {exc}\n{'='*60}\n")
        sys.exit(1)

    print_config_summary()
    print(f"Starting loop. Loop interval and post-type mix are read from the "
          f"Settings tab of the Google Sheet and re-checked at the start of "
          f"every cycle — edit them there any time, no redeploy needed.")

    while True:
        cycle_start = time.time()
        try:
            run_once()
        except NoProxyAvailableError as exc:
            print(f"\n{'='*60}\n{exc}\nSkipping this cycle — schedule keeps running.\n{'='*60}\n")
            sys.exit(0)
        except NoMediaFoundError as exc:
            print(f"\n{'='*60}\nNO MEDIA: {exc}\nStopping — schedule keeps running.\n{'='*60}\n")
            sys.exit(0)
        except AccountTakenDownError as exc:
            _handle_account_banned(exc)
            sys.exit(1)
        except Exception as exc:
            # A bad cycle (quota, network blip, etc.) costs one cycle, not the account.
            print(f"Error during cycle: {type(exc).__name__}: {exc}")
            traceback.print_exc()

        loop_interval = (_account_config or {}).get("loop_interval_seconds", DEFAULT_LOOP_INTERVAL_SECONDS)
        loop_interval = loop_interval + random.uniform(0, min(30, loop_interval * 0.05))
        elapsed   = time.time() - cycle_start
        sleep_for = max(0, loop_interval - elapsed)
        print(f"Cycle done in {elapsed:.1f}s. Sleeping {sleep_for:.1f}s "
              f"(interval={loop_interval:.0f}s from Settings tab, plus jitter)…")
        time.sleep(sleep_for)


def run_once_entrypoint():
    """Run a single posting cycle then exit (good for Colab / testing)."""
    if START_JITTER_MAX_SECONDS > 0:
        delay = random.uniform(0, min(15, START_JITTER_MAX_SECONDS))
        print(f"Startup jitter: sleeping {delay:.1f}s…")
        time.sleep(delay)

    try:
        _startup_checks()
    except Exception as exc:
        print(f"\n{'='*60}\nFATAL: {exc}\n{'='*60}\n")
        sys.exit(1)

    print_config_summary()
    print("Running ONE cycle only (--once mode)…\n")

    try:
        run_once()
        print("\n✅ Single cycle finished successfully.")
    except NoProxyAvailableError as exc:
        print(f"\n{exc}\nSkipping.")
        sys.exit(0)
    except NoMediaFoundError as exc:
        print(f"\nNO MEDIA: {exc}")
        sys.exit(0)
    except AccountTakenDownError as exc:
        _handle_account_banned(exc)
        print("⏭️ Account is banned/suspended or authentication is invalid; skipping this row.")
        sys.exit(0)
    except Exception as exc:
        print(f"Error during cycle: {type(exc).__name__}: {exc}")
        traceback.print_exc()
        sys.exit(1)


def run_sequential_rows(start_row: int, end_row: int, minutes_per_account: int = 0):
    """
    Run multiple account rows one after another (Colab-friendly).
    If minutes_per_account > 0, each account runs for that many minutes
    then moves to the next. If 0, each account runs only one cycle.
    """
    global ACCOUNT_ROW
    global _account_config, _core_cache, _plan_cache, _post_plan_cache

    print(f"\n{'='*60}")
    print(f"SEQUENTIAL MODE: rows {start_row} → {end_row}")
    print(f"{'='*60}\n")

    for row in range(start_row, end_row + 1):
        print(f"\n{'#'*60}")
        print(f"#  Starting ACCOUNT_ROW = {row}")
        print(f"{'#'*60}\n")

        os.environ["ACCOUNT_ROW"] = str(row)
        ACCOUNT_ROW = row

        # Clear caches so the new row is loaded fresh
        _account_config = None
        _core_cache = None
        _plan_cache = None
        _post_plan_cache = None

        if minutes_per_account <= 0:
            try:
                run_once_entrypoint()
            except SystemExit:
                pass
        else:
            deadline = time.time() + (minutes_per_account * 60)
            try:
                _startup_checks()
                print_config_summary()

                while time.time() < deadline:
                    try:
                        run_once()
                    except (NoProxyAvailableError, NoMediaFoundError) as exc:
                        print(f"{exc} — moving to next account.")
                        break
                    except AccountTakenDownError as exc:
                        print(f"Account problem: {exc}")
                        _handle_account_banned(exc)
                        break
                    except Exception as exc:
                        print(f"Error: {exc}")
                        traceback.print_exc()

                    loop_interval = (_account_config or {}).get(
                        "loop_interval_seconds", DEFAULT_LOOP_INTERVAL_SECONDS
                    )
                    remaining = deadline - time.time()
                    if remaining <= 0:
                        break
                    sleep_for = min(loop_interval, remaining)
                    print(f"Sleeping {sleep_for:.0f}s before next cycle (or next account)…")
                    time.sleep(sleep_for)
            except Exception as exc:
                print(f"Fatal for row {row}: {exc}")
                traceback.print_exc()

        print(f"\nFinished row {row}. Moving on…\n")
        time.sleep(3)

    print(f"\n{'='*60}")
    print(f"All rows {start_row}→{end_row} finished.")
    print(f"{'='*60}")


if __name__ == "__main__":
    args = sys.argv[1:]

    if "--setup" in args:
        # One-time sheet preparation (tabs, columns, default settings, report
        # header). Run once per batch/workflow, then run rows with
        # SKIP_STARTUP_CHECKS=1.
        os.environ.pop("SKIP_STARTUP_CHECKS", None)
        ensure_required_tabs()
        ensure_extra_columns(CREDS_TAB, [
            "PROXY_IP", "PROXY_PORT", "PROXY_ASSIGNED_AT",
            "VIDEO_COUNT_TODAY", "VIDEO_COUNT_DATE", "PINNED_POST_URI",
        ])
        ensure_extra_columns(PROXIES_TAB, PROXY_TRACKING_COLUMNS)
        ensure_settings_defaults()
        ensure_report_header()
        print("Setup finished.")
    elif "--discover" in args:
        run_discover()
    elif "--once" in args:
        run_once_entrypoint()
    elif "--rows" in args:
        # Usage: python bsky_poster.py --rows 23-31
        #        python bsky_poster.py --rows 23-31 --minutes 20
        try:
            idx = args.index("--rows")
            range_str = args[idx + 1]
            if "-" in range_str:
                start_s, end_s = range_str.split("-", 1)
                start_row = int(start_s.strip())
                end_row = int(end_s.strip())
            else:
                start_row = end_row = int(range_str.strip())

            minutes = 0
            if "--minutes" in args:
                midx = args.index("--minutes")
                minutes = int(args[midx + 1])

            run_sequential_rows(start_row, end_row, minutes_per_account=minutes)
        except (IndexError, ValueError) as e:
            print("Usage: python bsky_poster.py --rows 23-31")
            print("       python bsky_poster.py --rows 23-31 --minutes 25")
            print(f"Error: {e}")
            sys.exit(1)
    else:
        main()