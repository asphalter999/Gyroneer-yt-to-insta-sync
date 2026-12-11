import os
import re
import json
import sys
import time
import random
import subprocess
import urllib.request
import urllib.parse
from datetime import datetime, timedelta, timezone, date
from pathlib import Path

from apify_client import ApifyClient
import gspread
from google.oauth2.credentials import Credentials
from google.auth.transport.requests import Request
from googleapiclient.discovery import build
from googleapiclient.errors import HttpError
from googleapiclient.http import MediaFileUpload

print("=" * 65)
print("          GYRONEER YT CHANNEL AUTOMATION")
print("=" * 65)

# ------------------------------------------------
# 1. CONFIGURATION & CREDENTIALS
# ------------------------------------------------
SPREADSHEET_ID = os.environ.get(
    "SPREADSHEET_ID",
    "1sC7GjpUDwu1umWos_C7chJ3ejP1ZR5gIwvmmn7lnK0U"
).strip()
TARGET_WORKSHEET_NAME = os.environ.get("TARGET_WORKSHEET_NAME", "Gyroneer yt").strip()
FALLBACK_DRIVE_FOLDER_ID = os.environ.get("FALLBACK_DRIVE_FOLDER_ID", "").strip()

CHANNEL_URL = os.environ.get("GYRONEER_CHANNEL_URL", "").strip()
APIFY_TOKEN = os.environ.get("APIFY_TOKEN", "").strip()
GOOGLE_TOKEN_JSON = os.environ.get("GOOGLE_TOKEN_JSON", "").strip()

if not CHANNEL_URL:
    raise RuntimeError("Missing required environment variable: GYRONEER_CHANNEL_URL")
if not APIFY_TOKEN:
    raise RuntimeError("Missing required environment variable: APIFY_TOKEN")
if not GOOGLE_TOKEN_JSON:
    raise RuntimeError("Missing required environment variable: GOOGLE_TOKEN_JSON")

MAIN_ACTOR = "hydedata/youtube-scraper"
TRANSCRIPT_ACTOR = "ytapi/youtube-transcript-scraper"
DOWNLOADER_ACTOR = "memo23/youtube-video-downloader"

MAX_VIDEOS_PER_TAB = int(os.environ.get("MAX_VIDEOS_PER_TAB", "100"))
MAX_TRANSCRIPT_VIDEOS = int(os.environ.get("MAX_TRANSCRIPT_VIDEOS", "100"))
MAX_DOWNLOADS_PER_RUN = int(os.environ.get("MAX_DOWNLOADS_PER_RUN", "5"))

EXACT_SHEET_HEADERS = [
    "File Name",
    "Title",
    "Description",
    "Drive Folder ID",
    "YouTube Video ID",
    "YouTube Video URL",
    "YouTube Published Date",
    "YouTube Duration",
    "YouTube Type",
    "YouTube Tags",
    "YouTube Hashtags",
    "YouTube Thumbnail URL",
    "YouTube Transcript",
    "YouTube Drive File ID",
    "YouTube Download Status"
]

SCOPES = [
    "https://www.googleapis.com/auth/spreadsheets",
    "https://www.googleapis.com/auth/drive"
]


# ------------------------------------------------
# 2. DATE & RECORD PARSING HELPERS
# ------------------------------------------------
def parse_publish_date(raw_val) -> datetime | None:
    if not raw_val:
        return None
    s = str(raw_val).strip()
    if not s:
        return None

    now_utc = datetime.now(timezone.utc)
    s_low = s.lower()

    if "just now" in s_low or "today" in s_low:
        return now_utc
    if "yesterday" in s_low:
        return now_utc - timedelta(days=1)

    rel_match = re.search(
        r"(\d+)\s*(second|minute|hour|day|week|month|year)s?\s*ago",
        s_low
    )
    if rel_match:
        qty = int(rel_match.group(1))
        unit = rel_match.group(2)
        if unit == "second":
            return now_utc - timedelta(seconds=qty)
        if unit == "minute":
            return now_utc - timedelta(minutes=qty)
        if unit == "hour":
            return now_utc - timedelta(hours=qty)
        if unit == "day":
            return now_utc - timedelta(days=qty)
        if unit == "week":
            return now_utc - timedelta(weeks=qty)
        if unit == "month":
            return now_utc - timedelta(days=qty * 30)
        if unit == "year":
            return now_utc - timedelta(days=qty * 365)

    try:
        iso_clean = s.replace("Z", "+00:00")
        dt = datetime.fromisoformat(iso_clean)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except ValueError:
        pass

    for fmt in (
        "%Y-%m-%d",
        "%d.%m.%Y",
        "%Y/%m/%d",
        "%d-%m-%Y",
        "%m/%d/%Y",
        "%b %d, %Y",
        "%B %d, %Y",
    ):
        try:
            return datetime.strptime(s[:20], fmt).replace(tzinfo=timezone.utc)
        except ValueError:
            continue
    return None


def is_short_record(rec: dict) -> bool:
    rec_type = str(rec.get("type") or "").strip().lower()
    if rec_type in ("short", "shorts"):
        return True
    if rec.get("isShort") is True:
        return True
    url = str(rec.get("url") or rec.get("videoUrl") or "").lower()
    if "/shorts/" in url:
        return True
    if rec_type in ("video", "live", "stream"):
        return False
    return True


def extract_video_id(val: str) -> str | None:
    if not val:
        return None
    s = str(val).strip()
    if re.fullmatch(r"[A-Za-z0-9_-]{11}", s):
        return s
    m = re.search(r"(?:v=|shorts/|youtu\.be/|embed/)([A-Za-z0-9_-]{11})", s)
    return m.group(1) if m else None


def get_actor_input_properties(actor_id: str) -> dict:
    api_actor_id = actor_id.replace("/", "~")
    url = f"https://api.apify.com/v2/acts/{api_actor_id}/builds/default"
    req = urllib.request.Request(url, headers={"Authorization": f"Bearer {APIFY_TOKEN}"})
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
        data = payload.get("data", {})
        raw_schema = data.get("inputSchema") or data.get("actorDefinition", {}).get("input") or {}
        if isinstance(raw_schema, str):
            raw_schema = json.loads(raw_schema)
        return raw_schema.get("properties", {}) if isinstance(raw_schema, dict) else {}
    except Exception:
        return {}


def get_run_attr(run_obj, attr_snake: str, attr_camel: str):
    if run_obj is None:
        return None
    if isinstance(run_obj, dict):
        return run_obj.get(attr_camel) or run_obj.get(attr_snake)
    return getattr(run_obj, attr_snake, None)


# ------------------------------------------------
# 3. CONNECT TO GOOGLE SHEETS & DRIVE FIRST
# ------------------------------------------------
print("\n[1/6] Connecting to Google Sheets & Drive...")
token_info = json.loads(GOOGLE_TOKEN_JSON)
google_creds = Credentials.from_authorized_user_info(token_info, SCOPES)
if not google_creds.valid:
    if google_creds.expired and google_creds.refresh_token:
        google_creds.refresh(Request())
    else:
        raise RuntimeError("Google OAuth token expired and has no refresh_token.")

gc = gspread.authorize(google_creds)
drive_service = build("drive", "v3", credentials=google_creds)
sheets_service = build("sheets", "v4", credentials=google_creds)


def drive_execute_with_retry(request, max_retries: int = 6):
    for attempt in range(max_retries):
        try:
            return request.execute()
        except HttpError as e:
            status = getattr(e.resp, "status", None)
            err_text = str(e)
            is_rate_limit = status in (403, 429) and (
                "rateLimitExceeded" in err_text
                or "userRateLimitExceeded" in err_text
                or "Quota exceeded" in err_text
                or status == 429
            )
            is_transient = status in (500, 502, 503, 504)
            if (is_rate_limit or is_transient) and attempt < max_retries - 1:
                wait_secs = min(65, (2 ** attempt) * 5 + random.uniform(1, 4))
                print(f"Drive API rate limit hit; waiting {wait_secs:.1f}s before retry ({attempt + 1}/{max_retries - 1})...")
                time.sleep(wait_secs)
                continue
            raise


spreadsheet = gc.open_by_key(SPREADSHEET_ID)
worksheet = next(
    (ws for ws in spreadsheet.worksheets()
     if ws.title.strip().lower() == TARGET_WORKSHEET_NAME.strip().lower()),
    None
)
if worksheet is None:
    raise RuntimeError(
        f"Worksheet '{TARGET_WORKSHEET_NAME}' not found. "
        f"Available: {[w.title for w in spreadsheet.worksheets()]}"
    )

print(f"Connected to spreadsheet: {spreadsheet.title} -> {worksheet.title}")

sheet_grid_meta = sheets_service.spreadsheets().get(
    spreadsheetId=SPREADSHEET_ID,
    ranges=[f"'{worksheet.title}'"],
    includeGridData=True
).execute()
target_grid = sheet_grid_meta["sheets"][0]["data"][0]
saved_col_widths = [
    col_meta.get("pixelSize", 140)
    for col_meta in target_grid.get("columnMetadata", [])
]
row_meta_list = target_grid.get("rowMetadata", [])
standard_row_height = (
    row_meta_list[1].get("pixelSize", 21)
    if len(row_meta_list) > 1
    else (row_meta_list[0].get("pixelSize", 21) if row_meta_list else 21)
)

# ------------------------------------------------
# 4. SCAN SHEET FOR LATEST k{N}.mp4, UPLOAD DATE & DRIVE FOLDER ID
# ------------------------------------------------
print("\n[2/6] Scanning Google Sheet for latest file name, upload date, and Drive folder...")
raw_sheet_values = worksheet.get_all_values()
raw_headers = list(raw_sheet_values[0]) if raw_sheet_values else []
data_rows = raw_sheet_values[1:] if len(raw_sheet_values) > 1 else []

raw_header_lower_map = {}
for idx, h in enumerate(raw_headers):
    h_clean = h.strip().lower()
    if h_clean and h_clean not in raw_header_lower_map:
        raw_header_lower_map[h_clean] = idx

headers = list(EXACT_SHEET_HEADERS)
col_index = {name: i for i, name in enumerate(headers)}
source_col_indices = [raw_header_lower_map.get(h.lower()) for h in headers]

sheet_values = [headers]
for old_row in data_rows:
    sheet_values.append([
        old_row[idx] if (idx is not None and idx < len(old_row)) else ""
        for idx in source_col_indices
    ])

fn_col_idx = col_index["File Name"]
pub_col_idx = col_index["YouTube Published Date"]
folder_col_idx = col_index["Drive Folder ID"]
yt_id_col_idx = col_index["YouTube Video ID"]

k_pattern = re.compile(r"^k[-_]?(\d+)(?:\.[^.]+)?$", re.IGNORECASE)

max_k_in_sheet = 0
highest_k_row_idx = 0
latest_k_filename = ""
latest_k_raw_date = ""
latest_k_folder_id = ""
fallback_sheet_folder_id = ""
latest_parsed_dt = None
existing_ids = set()

for row_idx, row in enumerate(sheet_values[1:], start=1):
    vid = row[yt_id_col_idx].strip()
    if vid:
        existing_ids.add(vid)

    f_id = row[folder_col_idx].strip()
    if f_id and not fallback_sheet_folder_id:
        fallback_sheet_folder_id = f_id

    fname = row[fn_col_idx].strip()
    raw_pub = row[pub_col_idx].strip()
    parsed_pub = parse_publish_date(raw_pub)
    if parsed_pub and (latest_parsed_dt is None or parsed_pub > latest_parsed_dt):
        latest_parsed_dt = parsed_pub

    if fname:
        m = k_pattern.match(fname)
        if m:
            k_val = int(m.group(1))
            if k_val >= max_k_in_sheet:
                max_k_in_sheet = k_val
                highest_k_row_idx = row_idx
                latest_k_filename = fname
                latest_k_raw_date = raw_pub
                latest_k_folder_id = f_id
        elif highest_k_row_idx == 0:
            highest_k_row_idx = row_idx

DRIVE_FOLDER_ID = latest_k_folder_id or fallback_sheet_folder_id or FALLBACK_DRIVE_FOLDER_ID
if not DRIVE_FOLDER_ID:
    raise RuntimeError(
        "No Drive Folder ID found in 'Gyroneer yt' column D ('Drive Folder ID') or FALLBACK_DRIVE_FOLDER_ID."
    )

effective_dt = parse_publish_date(latest_k_raw_date) or latest_parsed_dt
cutoff_date: date = effective_dt.date() if effective_dt else date.min

print(f"Latest file in sheet:        {latest_k_filename or '(none yet)'} (sheet row {highest_k_row_idx + 1})")
print(f"Latest upload date in sheet: {latest_k_raw_date or '(none yet)'} -> cutoff >= {cutoff_date.isoformat()}")
print(f"Drive Folder ID from sheet:  {DRIVE_FOLDER_ID}")
print(f"Existing YouTube IDs count:  {len(existing_ids)}")

existing_drive_yt_map = {}
max_k_in_drive = 0
yt_desc_pattern = re.compile(r"YouTube ID:\s*([A-Za-z0-9_-]+)", re.IGNORECASE)

page_token = None
while True:
    resp = drive_execute_with_retry(
        drive_service.files().list(
            q=f"'{DRIVE_FOLDER_ID}' in parents and trashed = false",
            fields="nextPageToken, files(id, name, description)",
            pageSize=1000,
            pageToken=page_token
        )
    )
    for f in resp.get("files", []):
        fname = f.get("name", "").strip()
        m = k_pattern.match(fname)
        if m:
            max_k_in_drive = max(max_k_in_drive, int(m.group(1)))
        desc = f.get("description") or ""
        dm = yt_desc_pattern.search(desc)
        if dm and not fname.lower().startswith("tk"):
            existing_drive_yt_map[dm.group(1)] = {"id": f.get("id", ""), "name": fname}
    page_token = resp.get("nextPageToken")
    if not page_token:
        break

current_k = max(max_k_in_sheet, max_k_in_drive)
print(f"Next new video will be named: k{current_k + 1}.mp4 (thumbnail: tk{current_k + 1}.<ext>)")

# ------------------------------------------------
# 5. SCRAPE SHORTS & FILTER FROM LATEST SHEET DATE ONWARD
# ------------------------------------------------
print("\n[3/6] Checking channel for new Shorts uploaded on or after", cutoff_date.isoformat(), "...")
apify = ApifyClient(APIFY_TOKEN)
main_props = get_actor_input_properties(MAIN_ACTOR)


def build_main_actor_input(tab_name: str) -> dict:
    if not main_props:
        return {
            "startUrls": [{"url": CHANNEL_URL}],
            "channelTabs": [tab_name.capitalize()],
            "maxVideosPerChannel": MAX_VIDEOS_PER_TAB,
            "maxVideosPerRun": MAX_VIDEOS_PER_TAB
        }
    payload = {}
    url_key = next((c for c in ["startUrls", "youtubeLinks", "urls", "links"] if c in main_props), None)
    if not url_key:
        url_key = next(
            (k for k, s in main_props.items()
             if s.get("type") == "array" and "search" not in k.lower() and "term" not in k.lower()),
            None
        )
    if url_key:
        if main_props[url_key].get("editor") == "requestListSources":
            payload[url_key] = [{"url": CHANNEL_URL}]
        else:
            payload[url_key] = [CHANNEL_URL]

    tabs_key = next((c for c in ["channelTabs", "tabs", "channelTab"] if c in main_props), None)
    if not tabs_key:
        tabs_key = next((k for k in main_props if "tab" in k.lower()), None)
    if tabs_key:
        spec = main_props[tabs_key]
        allowed = spec.get("items", {}).get("enum") or spec.get("enum") or []
        val = next((v for v in allowed if str(v).lower() == tab_name.lower()), tab_name.capitalize())
        payload[tabs_key] = [val] if spec.get("type") == "array" else val

    for k, spec in main_props.items():
        if spec.get("type") == "integer" and "max" in k.lower() and "video" in k.lower():
            payload[k] = MAX_VIDEOS_PER_TAB
    return payload


all_records = []
actor_run = apify.actor(MAIN_ACTOR).call(run_input=build_main_actor_input("shorts"))
dataset_id = get_run_attr(actor_run, "default_dataset_id", "defaultDatasetId")
if dataset_id:
    all_records = list(apify.dataset(dataset_id).iterate_items())
print(f"Scraped {len(all_records)} raw items from Shorts tab.")

records_by_id = {}
skipped_non_short = 0
skipped_before_cutoff = 0
skipped_duplicates = 0

for rec in all_records:
    if not (isinstance(rec, dict) and rec.get("status") in (None, "", "ok", "OK")):
        continue
    vid = rec.get("videoId") or rec.get("id")
    if not vid:
        continue
    vid_str = str(vid).strip()

    if not is_short_record(rec):
        skipped_non_short += 1
        continue

    raw_pub = rec.get("publishedDate") or rec.get("publishedAt") or rec.get("uploadDate") or rec.get("date")
    pub_dt = parse_publish_date(raw_pub)
    if pub_dt is None:
        print(f"  -> Skipping {vid_str}: unparseable publish date ({raw_pub}).")
        continue

    if pub_dt.date() < cutoff_date:
        skipped_before_cutoff += 1
        continue

    if vid_str in existing_ids or vid_str in records_by_id:
        skipped_duplicates += 1
        continue

    records_by_id[vid_str] = rec

new_records = list(records_by_id.values())
new_records.sort(
    key=lambda r: parse_publish_date(
        r.get("publishedDate") or r.get("publishedAt") or r.get("uploadDate") or r.get("date")
    ) or datetime.min.replace(tzinfo=timezone.utc)
)

print(
    f"New Shorts on/after {cutoff_date.isoformat()}: {len(new_records)} "
    f"(skipped: {skipped_before_cutoff} before {cutoff_date.isoformat()}, "
    f"{skipped_duplicates} duplicates, {skipped_non_short} non-shorts)"
)

if not new_records:
    print("\n" + "=" * 65)
    print("   NO NEW SHORTS PUBLISHED ON/AFTER", cutoff_date.isoformat(), "— NOTHING TO DO")
    print("=" * 65)
    sys.exit(0)

# ------------------------------------------------
# 6. FETCH PUBLIC TRANSCRIPTS ONLY FOR NEW SHORTS
# ------------------------------------------------
print("\n[4/6] Fetching public transcripts for new Shorts...")
transcript_by_id = {}
transcript_urls = []

for r in [rec for rec in new_records if not rec.get("transcript")][:MAX_TRANSCRIPT_VIDEOS]:
    vid = r.get("videoId") or r.get("id")
    url = r.get("url") or (f"https://www.youtube.com/watch?v={vid}" if vid else None)
    if url:
        transcript_urls.append(url)

if transcript_urls:
    t_props = get_actor_input_properties(TRANSCRIPT_ACTOR)
    t_input = {}
    t_url_key = next((c for c in ["startUrls", "urls", "videoUrls", "youtubeLinks", "links"] if c in t_props), "startUrls")
    if t_props.get(t_url_key, {}).get("editor") == "requestListSources":
        t_input[t_url_key] = [{"url": u} for u in transcript_urls]
    else:
        t_input[t_url_key] = transcript_urls
    if "format" in t_props:
        t_input["format"] = "text"
    if "language" in t_props and t_props["language"].get("type") == "string":
        t_input["language"] = "en"
    elif "languages" in t_props:
        t_input["languages"] = ["en"] if t_props["languages"].get("type") == "array" else "en,*"

    try:
        t_run = apify.actor(TRANSCRIPT_ACTOR).call(run_input=t_input)
        t_ds_id = get_run_attr(t_run, "default_dataset_id", "defaultDatasetId")
        if t_ds_id:
            for item in apify.dataset(t_ds_id).iterate_items():
                item_url = item.get("url") or item.get("videoUrl") or item.get("input") or ""
                item_id = item.get("videoId") or item.get("id")
                if not item_id:
                    item_id = extract_video_id(item_url)
                if item_id:
                    transcript_by_id[str(item_id)] = item
        print(f"Transcripts matched: {len(transcript_by_id)}")
    except Exception as e:
        print(f"Transcript actor warning (continuing): {e}")

# ------------------------------------------------
# 7. DOWNLOAD & UPLOAD VIDEO (k{N}.mp4) + THUMBNAIL (tk{N}.{ext}) VIA APIFY
# ------------------------------------------------
print("\n[5/6] Downloading and uploading new Shorts to Google Drive...")
folder_info = drive_execute_with_retry(
    drive_service.files().get(fileId=DRIVE_FOLDER_ID, fields="id,name,mimeType")
)
if folder_info.get("mimeType") != "application/vnd.google-apps.folder":
    raise ValueError("Supplied Drive ID is not a folder.")
drive_folder_name = folder_info.get("name", DRIVE_FOLDER_ID)
print(f"Target Drive folder: {drive_folder_name}")


def is_direct_media_url(url: str) -> bool:
    if not url or not isinstance(url, str):
        return False
    u = url.strip()
    if not u.startswith(("http://", "https://")):
        return False
    u_low = u.lower()
    if any(page in u_low for page in ("youtube.com/watch", "youtube.com/shorts", "youtu.be/")):
        return False
    return True


def http_download_to_file(url: str, dest_path: Path, use_apify_auth: bool = False) -> bool:
    if not is_direct_media_url(url):
        return False
    headers = {"User-Agent": "Mozilla/5.0"}
    if use_apify_auth and "apify.com" in url:
        headers["Authorization"] = f"Bearer {APIFY_TOKEN}"
    try:
        req = urllib.request.Request(url, headers=headers)
        with urllib.request.urlopen(req, timeout=180) as resp:
            ctype = str(resp.headers.get("Content-Type", "")).lower()
            if "text/html" in ctype:
                return False
            with open(dest_path, "wb") as f:
                while True:
                    chunk = resp.read(1024 * 256)
                    if not chunk:
                        break
                    f.write(chunk)
        if not dest_path.exists() or dest_path.stat().st_size <= 10240:
            dest_path.unlink(missing_ok=True)
            return False
        with open(dest_path, "rb") as check_f:
            head = check_f.read(64).lstrip()
            if head.startswith((b"<!DOCTYPE", b"<html", b"<HTML")):
                dest_path.unlink(missing_ok=True)
                return False
        return True
    except Exception as e:
        print(f"  -> HTTP download attempt failed ({url[:70]}...): {e}")
        dest_path.unlink(missing_ok=True)
        return False


def download_thumbnail_fallback(record: dict, dl_item: dict, video_path: Path, output_dir: Path, base_name: str):
    vid = str(record.get("videoId") or record.get("id") or "")
    urls = []
    for src in (dl_item, record):
        if not isinstance(src, dict):
            continue
        raw_thumb = src.get("thumbnailUrl") or src.get("thumbnail")
        if isinstance(raw_thumb, str) and raw_thumb.startswith("http"):
            urls.append(raw_thumb)
        elif isinstance(raw_thumb, dict) and str(raw_thumb.get("url", "")).startswith("http"):
            urls.append(raw_thumb["url"])
    if vid:
        urls.extend([
            f"https://i.ytimg.com/vi/{vid}/maxresdefault.jpg",
            f"https://i.ytimg.com/vi/{vid}/sddefault.jpg",
            f"https://i.ytimg.com/vi/{vid}/hqdefault.jpg"
        ])
    for u in urls:
        try:
            req = urllib.request.Request(u, headers={"User-Agent": "Mozilla/5.0"})
            with urllib.request.urlopen(req, timeout=20) as resp:
                data = resp.read()
                ctype = resp.headers.get("Content-Type", "").lower()
                if len(data) < 1024:
                    continue
                ext = ".webp" if ("webp" in ctype or u.lower().endswith(".webp")) else (
                    ".png" if ("png" in ctype or u.lower().endswith(".png")) else ".jpg"
                )
                p = output_dir / f"{base_name}_thumb{ext}"
                p.write_bytes(data)
                return p
        except Exception:
            continue

    if video_path and video_path.exists():
        frame_path = output_dir / f"{base_name}_thumb.jpg"
        res = subprocess.run(
            ["ffmpeg", "-y", "-ss", "00:00:00.5", "-i", str(video_path), "-vframes", "1", "-q:v", "2", str(frame_path)],
            capture_output=True,
            text=True
        )
        if res.returncode == 0 and frame_path.exists() and frame_path.stat().st_size > 1024:
            return frame_path
    return None


def fetch_videos_via_apify(records_to_download: list[dict]) -> tuple[dict[str, dict], str | None]:
    if not records_to_download:
        return {}, None

    target_urls = [
        f"https://www.youtube.com/shorts/{rec.get('videoId') or rec.get('id')}"
        for rec in records_to_download
    ]
    dl_props = get_actor_input_properties(DOWNLOADER_ACTOR)
    dl_input = {}

    if dl_props:
        url_key = next(
            (c for c in ["videoUrls", "startUrls", "urls", "youtubeLinks", "links"] if c in dl_props),
            None
        )
        if not url_key:
            url_key = next((k for k, s in dl_props.items() if s.get("type") == "array"), "videoUrls")

        spec = dl_props.get(url_key, {})
        if spec.get("editor") == "requestListSources" or spec.get("items", {}).get("type") == "object":
            dl_input[url_key] = [{"url": u} for u in target_urls]
        else:
            dl_input[url_key] = target_urls

        if "maxVideos" in dl_props:
            dl_input["maxVideos"] = len(target_urls)
        if "preferredContainer" in dl_props:
            dl_input["preferredContainer"] = "mp4"
        if "preferredQuality" in dl_props:
            q_enum = dl_props["preferredQuality"].get("enum") or []
            if not q_enum or "best" in q_enum:
                dl_input["preferredQuality"] = "best"
            else:
                dl_input["preferredQuality"] = next(
                    (q for q in ["1080p", "720p", "highest"] if q in q_enum),
                    q_enum[0]
                )
    else:
        dl_input = {"videoUrls": target_urls}

    print(f"Running {DOWNLOADER_ACTOR} for {len(target_urls)} video(s)...")
    dl_run = apify.actor(DOWNLOADER_ACTOR).call(run_input=dl_input)
    dl_ds_id = get_run_attr(dl_run, "default_dataset_id", "defaultDatasetId")
    dl_kv_id = get_run_attr(dl_run, "default_key_value_store_id", "defaultKeyValueStoreId")

    items_by_vid = {}
    if dl_ds_id:
        for item in apify.dataset(dl_ds_id).iterate_items():
            if not isinstance(item, dict):
                continue
            vid = (
                extract_video_id(item.get("videoId"))
                or extract_video_id(item.get("id"))
                or extract_video_id(item.get("url"))
                or extract_video_id(item.get("videoUrl"))
                or extract_video_id(item.get("originalUrl"))
                or extract_video_id(item.get("inputUrl"))
                or extract_video_id(item.get("requestedUrl"))
            )
            if vid:
                items_by_vid[vid] = item
    print(f"Downloader actor returned {len(items_by_vid)} item(s).")
    return items_by_vid, dl_kv_id


def save_apify_video_to_disk(dl_item: dict, kv_store_id: str | None, output_dir: Path, base_name: str) -> Path:
    final_mp4 = output_dir / f"{base_name}.mp4"
    status = str(dl_item.get("status") or "").lower()
    if status == "error" or dl_item.get("error"):
        raise RuntimeError(f"Apify downloader reported error: {dl_item.get('error') or dl_item.get('message') or dl_item}")

    for url_key in ("downloadUrl", "mp4Url", "mediaUrl", "fileUrl", "videoUrl", "url"):
        candidate_url = dl_item.get(url_key)
        if is_direct_media_url(candidate_url):
            if http_download_to_file(str(candidate_url), final_mp4, use_apify_auth=True):
                return final_mp4

    selected = dl_item.get("selectedDownload")
    if isinstance(selected, dict):
        for url_key in ("downloadUrl", "url", "publicUrl", "fileUrl", "keyValueStoreUrl"):
            candidate_url = selected.get(url_key)
            if candidate_url and http_download_to_file(str(candidate_url), final_mp4, use_apify_auth=True):
                return final_mp4

        rec_key = selected.get("key") or selected.get("recordKey") or selected.get("fileName")
        store_id = selected.get("keyValueStoreId") or kv_store_id
        if rec_key and store_id:
            kv_url = (
                f"https://api.apify.com/v2/key-value-stores/{store_id}/records/"
                f"{urllib.parse.quote(str(rec_key), safe='')}?token={APIFY_TOKEN}"
            )
            if http_download_to_file(kv_url, final_mp4, use_apify_auth=True):
                return final_mp4

    formats = dl_item.get("formats") or []
    if isinstance(formats, list):
        prog_formats = [
            f for f in formats
            if isinstance(f, dict)
            and (f.get("downloadUrl") or f.get("url"))
            and (
                str(f.get("streamType") or "").lower() == "progressive"
                or (f.get("hasAudio") and f.get("hasVideo"))
                or f.get("itag") in (22, 18)
            )
        ]
        prog_formats.sort(
            key=lambda f: (
                1 if str(f.get("container") or f.get("ext") or "").lower() == "mp4" else 0,
                int(f.get("height") or 0),
                int(f.get("bitrate") or 0)
            ),
            reverse=True
        )
        for fmt in prog_formats:
            fmt_url = fmt.get("downloadUrl") or fmt.get("url")
            raw_ext = str(fmt.get("container") or fmt.get("ext") or "mp4").lower().lstrip(".")
            tmp_path = output_dir / f"{base_name}_prog.{raw_ext}"
            if http_download_to_file(str(fmt_url), tmp_path, use_apify_auth=False):
                if tmp_path.suffix.lower() == ".mp4":
                    tmp_path.rename(final_mp4)
                    return final_mp4
                res = subprocess.run(
                    ["ffmpeg", "-y", "-i", str(tmp_path), "-c", "copy", str(final_mp4)],
                    capture_output=True,
                    text=True
                )
                tmp_path.unlink(missing_ok=True)
                if res.returncode == 0 and final_mp4.exists():
                    return final_mp4

        video_streams = [
            f for f in formats
            if isinstance(f, dict)
            and (f.get("downloadUrl") or f.get("url"))
            and ("video" in str(f.get("streamType") or f.get("mimeType") or "").lower() or f.get("height"))
            and not f.get("hasAudio")
        ]
        audio_streams = [
            f for f in formats
            if isinstance(f, dict)
            and (f.get("downloadUrl") or f.get("url"))
            and ("audio" in str(f.get("streamType") or f.get("mimeType") or "").lower())
            and not f.get("height")
        ]
        video_streams.sort(
            key=lambda f: (
                1 if str(f.get("container") or f.get("ext") or "").lower() == "mp4" else 0,
                int(f.get("height") or 0),
                int(f.get("bitrate") or 0)
            ),
            reverse=True
        )
        audio_streams.sort(
            key=lambda f: (
                1 if str(f.get("container") or f.get("ext") or "").lower() in ("m4a", "mp4") else 0,
                int(f.get("audioBitrate") or f.get("bitrate") or 0)
            ),
            reverse=True
        )
        if video_streams and audio_streams:
            v_tmp = output_dir / f"{base_name}_v.mp4"
            a_tmp = output_dir / f"{base_name}_a.m4a"
            v_ok = http_download_to_file(str(video_streams[0].get("downloadUrl") or video_streams[0].get("url")), v_tmp)
            a_ok = http_download_to_file(str(audio_streams[0].get("downloadUrl") or audio_streams[0].get("url")), a_tmp)
            if v_ok and a_ok:
                res = subprocess.run(
                    ["ffmpeg", "-y", "-i", str(v_tmp), "-i", str(a_tmp), "-c", "copy", str(final_mp4)],
                    capture_output=True,
                    text=True
                )
                v_tmp.unlink(missing_ok=True)
                a_tmp.unlink(missing_ok=True)
                if res.returncode == 0 and final_mp4.exists():
                    return final_mp4

    raise RuntimeError(f"Could not download video stream from Apify result (keys: {list(dl_item.keys())}).")


def download_and_upload_media(
    record: dict,
    dl_item: dict | None,
    kv_store_id: str | None,
    k_num: int
) -> dict | None:
    vid = str(record.get("videoId") or record.get("id"))
    base_name = f"k{k_num}"
    video_drive_name = f"{base_name}.mp4"

    output_dir = Path("youtube_downloads")
    output_dir.mkdir(parents=True, exist_ok=True)
    for stale in output_dir.glob(f"{base_name}*"):
        stale.unlink(missing_ok=True)

    try:
        if not dl_item:
            raise RuntimeError(f"Apify downloader returned no item for {vid}.")

        video_file = save_apify_video_to_disk(dl_item, kv_store_id, output_dir, base_name)

        uploaded_video = drive_execute_with_retry(
            drive_service.files().create(
                body={"name": video_drive_name, "parents": [DRIVE_FOLDER_ID], "description": f"YouTube ID: {vid}"},
                media_body=MediaFileUpload(str(video_file), resumable=True),
                fields="id,name"
            )
        )
        print(f"Uploaded video:     {uploaded_video['name']}")

        thumb_file = download_thumbnail_fallback(record, dl_item, video_file, output_dir, base_name)
        if thumb_file and thumb_file.exists():
            thumb_drive_name = f"t{base_name}{thumb_file.suffix.lower()}"
            uploaded_thumb = drive_execute_with_retry(
                drive_service.files().create(
                    body={"name": thumb_drive_name, "parents": [DRIVE_FOLDER_ID], "description": f"Thumbnail for {video_drive_name}"},
                    media_body=MediaFileUpload(str(thumb_file), resumable=True),
                    fields="id,name"
                )
            )
            print(f"Uploaded thumbnail: {uploaded_thumb['name']}")
            status_msg = f"Uploaded: {video_drive_name} + {thumb_drive_name}"
        else:
            status_msg = f"Uploaded: {video_drive_name} (no thumbnail found)"

        return {"filename": video_drive_name, "file_id": uploaded_video["id"], "status": status_msg}

    except Exception as e:
        print(f"ERROR processing {vid}: {e}")
        return None
    finally:
        for temp_f in output_dir.glob(f"{base_name}*"):
            temp_f.unlink(missing_ok=True)


download_results = {}
records_needing_download = []

for rec in new_records:
    vid = str(rec.get("videoId") or rec.get("id"))
    if vid in existing_drive_yt_map:
        existing_file = existing_drive_yt_map[vid]
        print(f"Video {vid} already in Drive as {existing_file['name']}; linking to sheet.")
        download_results[vid] = {
            "filename": existing_file["name"],
            "file_id": existing_file["id"],
            "status": f"Already in Drive: {existing_file['name']}"
        }
    else:
        records_needing_download.append(rec)

if len(records_needing_download) > MAX_DOWNLOADS_PER_RUN:
    print(
        f"Capping Apify download batch to {MAX_DOWNLOADS_PER_RUN} video(s) "
        f"({len(records_needing_download) - MAX_DOWNLOADS_PER_RUN} remaining will process on next run)."
    )
    records_needing_download = records_needing_download[:MAX_DOWNLOADS_PER_RUN]

apify_dl_items, apify_dl_kv_id = fetch_videos_via_apify(records_needing_download)

for rec in records_needing_download:
    vid = str(rec.get("videoId") or rec.get("id"))
    next_k = current_k + 1
    result = download_and_upload_media(rec, apify_dl_items.get(vid), apify_dl_kv_id, next_k)
    if result is not None and result.get("filename"):
        current_k = next_k
        download_results[vid] = result
    else:
        print(f"Skipping sheet row insertion for {vid} so it can be retried cleanly on next run.")

# ------------------------------------------------
# 8. WRITE COMPLETED ROWS TO GOOGLE SHEETS
# ------------------------------------------------
print("\n[6/6] Updating Google Sheets...")


def safe_text(val) -> str:
    if val is None:
        return ""
    if isinstance(val, (list, dict)):
        return json.dumps(val, ensure_ascii=False)
    return str(val)


def build_row_values(record: dict, dl_info: dict) -> dict:
    vid = str(record.get("videoId") or record.get("id") or "")
    t_rec = transcript_by_id.get(vid, {})
    transcript = str(
        record.get("transcript") or t_rec.get("transcript") or t_rec.get("text") or t_rec.get("fullText") or ""
    )[:45000]

    raw_pub = record.get("publishedDate") or record.get("publishedAt") or record.get("uploadDate") or record.get("date")
    pub_dt = parse_publish_date(raw_pub)
    formatted_pub_date = pub_dt.strftime("%Y-%m-%d") if pub_dt else safe_text(raw_pub)

    values = {
        "File Name": dl_info["filename"],
        "Title": record.get("title"),
        "Description": record.get("description") or record.get("text"),
        "Drive Folder ID": DRIVE_FOLDER_ID,
        "YouTube Video ID": vid,
        "YouTube Video URL": record.get("url") or record.get("videoUrl") or f"https://www.youtube.com/shorts/{vid}",
        "YouTube Published Date": formatted_pub_date,
        "YouTube Duration": record.get("durationText") or record.get("duration") or record.get("durationSeconds"),
        "YouTube Type": record.get("type") or "short",
        "YouTube Tags": record.get("tags"),
        "YouTube Hashtags": record.get("hashtags"),
        "YouTube Thumbnail URL": record.get("thumbnailUrl") or record.get("thumbnail"),
        "YouTube Transcript": transcript,
        "YouTube Drive File ID": dl_info.get("file_id") or "",
        "YouTube Download Status": dl_info.get("status") or ""
    }
    return {k: safe_text(v) for k, v in values.items()}


rows_to_insert = []
for rec in new_records:
    vid = str(rec.get("videoId") or rec.get("id") or "")
    dl_info = download_results.get(vid)
    if not vid or vid in existing_ids or not dl_info or not dl_info.get("filename"):
        continue

    row_dict = build_row_values(rec, dl_info)
    row = [row_dict[h] for h in headers]
    rows_to_insert.append(row)
    existing_ids.add(vid)

new_rows_count = len(rows_to_insert)
if rows_to_insert:
    insert_pos = highest_k_row_idx + 1
    for offset, new_row in enumerate(rows_to_insert):
        target_idx = insert_pos + offset
        if target_idx < len(sheet_values) and all(cell.strip() == "" for cell in sheet_values[target_idx]):
            sheet_values[target_idx] = new_row
        else:
            sheet_values.insert(target_idx, new_row)

    worksheet.resize(rows=max(len(sheet_values), 1), cols=len(headers))
    update_resp = worksheet.update(values=sheet_values, range_name="A1", value_input_option="USER_ENTERED")
    print(f"Google Sheets API updated range: {update_resp.get('updatedRange', 'A1')} ({update_resp.get('updatedRows', len(sheet_values))} rows)")

    format_requests = [
        {
            "repeatCell": {
                "range": {
                    "sheetId": worksheet.id,
                    "startRowIndex": 1,
                    "endRowIndex": max(len(sheet_values), 2),
                    "startColumnIndex": 0,
                    "endColumnIndex": len(headers)
                },
                "cell": {
                    "userEnteredFormat": {
                        "wrapStrategy": "CLIP"
                    }
                },
                "fields": "userEnteredFormat.wrapStrategy"
            }
        },
        {
            "updateDimensionProperties": {
                "range": {
                    "sheetId": worksheet.id,
                    "dimension": "ROWS",
                    "startIndex": 1,
                    "endIndex": max(len(sheet_values), 2)
                },
                "properties": {
                    "pixelSize": standard_row_height
                },
                "fields": "pixelSize"
            }
        }
    ]

    for c_idx in range(len(headers)):
        width_px = saved_col_widths[c_idx] if c_idx < len(saved_col_widths) else 150
        format_requests.append({
            "updateDimensionProperties": {
                "range": {
                    "sheetId": worksheet.id,
                    "dimension": "COLUMNS",
                    "startIndex": c_idx,
                    "endIndex": c_idx + 1
                },
                "properties": {
                    "pixelSize": width_px
                },
                "fields": "pixelSize"
            }
        })

    sheets_service.spreadsheets().batchUpdate(
        spreadsheetId=SPREADSHEET_ID,
        body={"requests": format_requests}
    ).execute()
    print("Row heights and column widths locked to original dimensions (CLIP wrapping applied).")

print("\n" + "=" * 65)
print("                 AUTOMATION COMPLETE")
print("=" * 65)
print(f"Cutoff date used:          >= {cutoff_date.isoformat()} (from {latest_k_filename or 'start'})")
print(f"New Shorts on/after cutoff:{len(new_records)}")
print(f"New rows inserted:         {new_rows_count}")
print(f"Videos uploaded to Drive:  {sum(1 for x in download_results.values() if x.get('file_id') and not str(x.get('status', '')).startswith('Already'))}")
print(f"Transcript results:        {len(transcript_by_id)}")
print("=" * 65)
