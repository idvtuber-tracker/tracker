"""
YouTube Livestream Analytics Tracker
Monitors specified channels for live streams and collects real-time analytics.
"""
import sys
import io

# Force UTF-8 output on Windows to support emoji and special characters
sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding='utf-8', errors='replace')
sys.stderr = io.TextIOWrapper(sys.stderr.buffer, encoding='utf-8', errors='replace')

import os
import time
import csv
import json
import logging
import signal
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from typing import Optional

import psycopg2
import psycopg2.extras
import requests
from googleapiclient.discovery import build
from googleapiclient.errors import HttpError

# ── logging ───────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler(), logging.FileHandler("tracker.log")],
)
log = logging.getLogger(__name__)

# ── config from env ────────────────────────────────────────────────────────────
# A single YouTube Data API key from the one consolidated Google Cloud project.
YOUTUBE_API_KEY = os.environ.get("YOUTUBE_API_KEY", "").strip()
if not YOUTUBE_API_KEY:
    raise RuntimeError("No YouTube API key found. Set YOUTUBE_API_KEY.")

CHANNEL_IDS          = [c.strip() for c in os.environ["CHANNEL_IDS"].split(",")]
AIVEN_DATABASE_URL   = os.environ.get("AIVEN_DATABASE_URL")          # postgres DSN
CSV_OUTPUT_PATH      = os.environ.get("CSV_OUTPUT_PATH", "analytics.csv")
POLL_INTERVAL_SEC          = int(os.environ.get("POLL_INTERVAL_SEC", "60"))
STREAM_POLL_SEC            = int(os.environ.get("STREAM_POLL_SEC", "30"))
SLOW_CYCLE_THRESHOLD_SEC   = int(os.environ.get("SLOW_CYCLE_THRESHOLD_SEC", "60"))
DISCORD_WEBHOOK            = os.environ.get("DISCORD_WEBHOOK", "")
MAX_HISTORY_POINTS         = int(os.environ.get("MAX_HISTORY_POINTS", "60"))   # chart window
# How many consecutive cycles a live stream can return no analytics at all
# (deleted, private, transient API gap) before we give up on it without
# writing a closing row. A stream that ends normally is detected via
# actualEndTime instead and writes its closing "vod" row immediately,
# regardless of this tolerance — this constant only covers the genuinely
# ambiguous "no data returned" case.
ANALYTICS_MISS_TOLERANCE   = int(os.environ.get("ANALYTICS_MISS_TOLERANCE", "3"))
# How close to its scheduled start time an upcoming stream must be before
# it enters the fast-poll cycle (check_upcoming_went_live every 30s).
# Streams outside this window are left to the normal activities.list scan.
# Default: 600s (10 minutes). Lower = tighter detection, more API calls.
UPCOMING_POLL_WINDOW_SEC   = int(os.environ.get("UPCOMING_POLL_WINDOW_SEC", "600"))

# ── Fast channel scan ──────────────────────────────────────────────────────────
# Number of threads used for the activities.list channel scan. Each thread gets
# its own API client (httplib2 is not thread-safe). 8 is a safe default; raise
# to 12-16 if the "Channel scan completed" log line is still slow, but watch
# for rate-limit errors.
SCAN_WORKERS               = int(os.environ.get("SCAN_WORKERS", "8"))

# ── Overlapping handoff between consecutive workflow runs ─────────────────────
# Each run lives for MAX_RUNTIME_SEC, then hands over to a successor that was
# started HANDOFF_LEAD_SEC earlier and has already warmed up in standby. The
# two runs coordinate through a file lock + a "ready" marker in
# PERSISTENT_STATE_DIR, so BOTH runner services must see the same directory
# (set PERSISTENT_STATE_DIR explicitly in tracker.yml, e.g. C:\idvt-state).
# Two-runner handoff is OFF by default (HANDOFF_ENABLED=0): the tracker then
# behaves like the original single-runner loop (runs until the runner stops
# it; the workflow restarts it). Set HANDOFF_ENABLED=1 only when two runner
# services are confirmed working.
HANDOFF_ENABLED            = os.environ.get("HANDOFF_ENABLED", "0").strip() == "1"
# Known-stream state is saved every cycle and restored on startup (if fresher
# than STATE_MAX_AGE_SEC) so analytics for already-live streams resume in the
# very first cycle after a restart, before the channel scan even runs.
STATE_MAX_AGE_SEC          = int(os.environ.get("STATE_MAX_AGE_SEC", "900"))
MAX_RUNTIME_SEC            = int(os.environ.get("MAX_RUNTIME_SEC", "5400"))
HANDOFF_LEAD_SEC           = int(os.environ.get("HANDOFF_LEAD_SEC", "420"))
# If the successor never reports ready (e.g. second runner offline), keep
# tracking for up to this long past MAX_RUNTIME_SEC instead of leaving a hole.
HANDOFF_GRACE_SEC          = int(os.environ.get("HANDOFF_GRACE_SEC", "600"))
STANDBY_TIMEOUT_SEC        = int(os.environ.get("STANDBY_TIMEOUT_SEC", "1800"))
STATE_DIR = os.environ.get("PERSISTENT_STATE_DIR") or os.path.dirname(os.path.abspath(__file__))
os.makedirs(STATE_DIR, exist_ok=True)
LOCK_FILE  = os.path.join(STATE_DIR, "tracker.lock")
READY_FILE = os.path.join(STATE_DIR, "successor_ready")
STATE_FILE = os.path.join(STATE_DIR, "known_streams.json")
if not os.environ.get("PERSISTENT_STATE_DIR"):
    log.warning("PERSISTENT_STATE_DIR not set — using %s, which the workflow's "
                "checkout wipes every run, so restart-restore of live streams "
                "will not work. Set it to a folder outside the workspace.", STATE_DIR)


# ── YouTube API client ─────────────────────────────────────────────────────────
youtube = build("youtube", "v3", developerKey=YOUTUBE_API_KEY)
log.info("YouTube API client initialised.")

_tls = threading.local()


def _client():
    """Per-thread API client (httplib2 connections must not be shared)."""
    yt = getattr(_tls, "yt", None)
    if yt is None:
        yt = build("youtube", "v3", developerKey=YOUTUBE_API_KEY)
        _tls.yt = yt
    return yt

# ── timezone helpers ──────────────────────────────────────────────────────────
from datetime import timedelta
from zoneinfo import ZoneInfo

# YouTube API quota resets at midnight Pacific time.
# ZoneInfo handles DST automatically (PST=UTC-8 in winter, PDT=UTC-7 in summer).
_PACIFIC_TZ = ZoneInfo("America/Los_Angeles")
# Display timezone — Indonesia does not observe DST so this is always UTC+7.
_LOCAL_TZ   = ZoneInfo("Asia/Jakarta")


def _now_local() -> datetime:
    """Current time in local display timezone (WIB / UTC+7)."""
    return datetime.now(_LOCAL_TZ)

def _now_pacific() -> datetime:
    """Current time in Pacific timezone, DST-aware."""
    return datetime.now(_PACIFIC_TZ)

# ── quota handling ─────────────────────────────────────────────────────────────
# When the daily quota is exhausted the tracker pauses all YouTube API
# calls until the quota resets (midnight Pacific, plus a small buffer) 
# and then resumes automatically.
_quota_paused_until: Optional[datetime] = None


def _is_quota_error(e: HttpError) -> bool:
    """True only for a genuine daily-quota 403 (not other 403s / rate limits)."""
    if getattr(e.resp, "status", None) != 403:
        return False
    try:
        content = e.content.decode("utf-8", "replace")
    except Exception:
        content = str(e)
    return "quotaExceeded" in content or "dailyLimitExceeded" in content


def _handle_quota_error() -> None:
    """Pause API usage until the next quota reset (00:05 Pacific)."""
    global _quota_paused_until
    reset = (_now_pacific() + timedelta(days=1)).replace(
        hour=0, minute=5, second=0, microsecond=0
    )
    _quota_paused_until = reset
    log.error(
        "YouTube API quota exhausted. Pausing API calls until %s (%s).",
        reset.strftime("%Y-%m-%d %H:%M %Z"),
        reset.astimezone(_LOCAL_TZ).strftime("%Y-%m-%d %H:%M WIB"),
    )


def _quota_paused() -> bool:
    """True while we are waiting for the daily quota to reset."""
    global _quota_paused_until
    if _quota_paused_until is None:
        return False
    if _now_pacific() >= _quota_paused_until:
        _quota_paused_until = None
        log.info("Quota reset reached — resuming YouTube API calls.")
        return False
    return True


# ── in-memory history for charts ───────────────────────────────────────────────
history: dict[str, list] = {}   # video_id -> list of (ts, viewers, likes, comments)


# ══════════════════════════════════════════════════════════════════════════════
# DATABASE
# ══════════════════════════════════════════════════════════════════════════════

def _new_conn() -> Optional[psycopg2.extensions.connection]:
    """Open and return a fresh DB connection, or None on failure."""
    if not AIVEN_DATABASE_URL:
        return None
    try:
        return psycopg2.connect(
            AIVEN_DATABASE_URL,
            sslmode="require",
            connect_timeout=10,
            options="-c search_path=public -c statement_timeout=30000",
        )
    except Exception as e:
        log.error("DB connection failed: %s", e)
        return None


def ping_db() -> bool:
    """Lightweight connectivity check. Returns True if DB is reachable."""
    conn = _new_conn()
    if conn is None:
        return False
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT 1")
        return True
    except Exception as e:
        log.warning("DB ping failed: %s", e)
        return False
    finally:
        try:
            conn.close()
        except Exception:
            pass


def get_table_name(channel_name: str) -> str:
    """Convert a channel name to a safe PostgreSQL table name."""
    import re
    # lowercase, replace spaces and special chars with underscores
    safe = re.sub(r"[^a-z0-9]", "_", channel_name.lower())
    # collapse multiple underscores, strip leading/trailing
    safe = re.sub(r"_+", "_", safe).strip("_")
    return f"stream_{safe}"


def init_db() -> None:
    """Create channels registry table if it does not exist."""
    conn = _new_conn()
    if conn is None:
        return
    try:
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS channels (
                    channel_id      TEXT PRIMARY KEY,
                    channel_name    TEXT NOT NULL,
                    table_name      TEXT NOT NULL,
                    added_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
            """)
        log.info("Database initialised.")
    except Exception as e:
        log.error("DB init failed: %s", e)
    finally:
        try:
            conn.close()
        except Exception:
            pass


def init_channel_table(channel_id: str, channel_name: str) -> Optional[str]:
    """
    Register channel and create its analytics table if needed.
    Opens a fresh connection, runs DDL, closes immediately.
    Returns the table name, or None on failure.
    """
    table = get_table_name(channel_name)
    conn = _new_conn()
    if conn is None:
        return None
    try:
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO channels (channel_id, channel_name, table_name)
                VALUES (%s, %s, %s)
                ON CONFLICT (channel_id) DO UPDATE
                    SET channel_name = EXCLUDED.channel_name
            """, (channel_id, channel_name, table))
            cur.execute(f"""
                CREATE TABLE IF NOT EXISTS {table} (
                    id                 SERIAL PRIMARY KEY,
                    collected_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    channel_id         TEXT NOT NULL,
                    channel_name       TEXT,
                    video_id           TEXT NOT NULL,
                    video_title        TEXT,
                    concurrent_viewers BIGINT,
                    view_count         BIGINT,
                    like_count         BIGINT,
                    comment_count      BIGINT,
                    stream_status      TEXT,
                    scheduled_start    TIMESTAMPTZ,
                    actual_start       TIMESTAMPTZ
                )
            """)
            cur.execute(f"""
                ALTER TABLE {table} ADD COLUMN IF NOT EXISTS view_count BIGINT
            """)
            cur.execute(f"""
                CREATE INDEX IF NOT EXISTS idx_{table}_video_id
                    ON {table}(video_id)
            """)
            cur.execute(f"""
                CREATE INDEX IF NOT EXISTS idx_{table}_collected_at
                    ON {table}(collected_at)
            """)
        log.info("Table '%s' ready for channel '%s'.", table, channel_name)
        return table
    except Exception as e:
        log.error("DB init_channel_table failed: %s", e)
        return None
    finally:
        try:
            conn.close()
        except Exception:
            pass
    
def save_to_db(row: dict, table: str) -> None:
    """Open a fresh connection, insert one analytics row, close immediately.
    For bulk saves across multiple streams use save_many_to_db() instead."""
    conn = _new_conn()
    if conn is None:
        return
    try:
        sql = f"""
            INSERT INTO {table}
                (collected_at, channel_id, channel_name, video_id, video_title,
                 concurrent_viewers, view_count, like_count, comment_count, stream_status,
                 scheduled_start, actual_start)
            VALUES
                (%(collected_at)s, %(channel_id)s, %(channel_name)s, %(video_id)s, %(video_title)s,
                 %(concurrent_viewers)s, %(view_count)s, %(like_count)s, %(comment_count)s, %(stream_status)s,
                 %(scheduled_start)s, %(actual_start)s)
        """
        with conn.cursor() as cur:
            cur.execute(sql, row)
        conn.commit()
    except Exception as e:
        log.error("DB save failed: %s", e)
        try:
            conn.rollback()
        except Exception:
            pass
    finally:
        try:
            conn.close()
        except Exception:
            pass


def save_many_to_db(rows: list[tuple[dict, str]]) -> None:
    """Insert analytics rows for multiple streams in a single DB connection.

    Each element of rows is (row_dict, table_name). All inserts are sent in
    one round-trip, paying the TCP + SSL handshake cost only once per cycle
    instead of once per live stream.
    """
    if not rows:
        return
    conn = _new_conn()
    if conn is None:
        return
    try:
        with conn.cursor() as cur:
            for row, table in rows:
                sql = f"""
                    INSERT INTO {table}
                        (collected_at, channel_id, channel_name, video_id, video_title,
                         concurrent_viewers, view_count, like_count, comment_count,
                         stream_status, scheduled_start, actual_start)
                    VALUES
                        (%(collected_at)s, %(channel_id)s, %(channel_name)s, %(video_id)s,
                         %(video_title)s, %(concurrent_viewers)s, %(view_count)s,
                         %(like_count)s, %(comment_count)s, %(stream_status)s,
                         %(scheduled_start)s, %(actual_start)s)
                """
                cur.execute(sql, row)
        conn.commit()
        log.info("DB: inserted %d row(s) in one connection.", len(rows))
    except Exception as e:
        log.error("DB batch save failed: %s", e)
        try:
            conn.rollback()
        except Exception:
            pass
    finally:
        try:
            conn.close()
        except Exception:
            pass

# ══════════════════════════════════════════════════════════════════════════════
# DASHBOARD DEPLOY TRIGGER
# ══════════════════════════════════════════════════════════════════════════════
# NOTE: tracker.py no longer runs generate_dashboard.py locally. Previously
# this module ran a full local regeneration (regenerate_dashboard(), removed)
# every REGEN_INTERVAL_SEC, then separately pushed the pre-rendered output to
# the dashboard repo and dispatched a Pages deploy that regenerated everything
# AGAIN on the ubuntu runner. That meant every live cycle paid for two full
# dashboard builds. Generation now happens exactly once, inside the dashboard
# repo's own GitHub Actions workflows (generate_live.py / generate_backfill.py
# via deploy_dashboard_live.yml / deploy_dashboard_backfill.yml). tracker.py's
# only remaining job is to fire the repository_dispatch trigger below.

import subprocess


def _notify_slow_cycle(elapsed: float, cycle_num: int) -> None:
    """Post a Discord warning when a single poll cycle exceeds SLOW_CYCLE_THRESHOLD_SEC.

    Called from run() immediately after the cycle timing log line so it
    fires during the 6-hour run, not at the end of it. The webhook URL is
    read from DISCORD_WEBHOOK env var (same secret used by tracker.yml).
    Silently skips if the webhook URL is not configured.
    """
    if not DISCORD_WEBHOOK:
        return
    try:
        body = {
            "content": "@here",
            "embeds": [{
                "title": "[SLOW] Cycle exceeded threshold",
                "description": (
                    f"A poll cycle took **{elapsed:.1f}s** "
                    f"(threshold: {SLOW_CYCLE_THRESHOLD_SEC}s). "
                    "This may indicate network latency, DB slowness, "
                    "or dashboard generation taking longer than expected."
                ),
                "color": 16776960,   # yellow (#FFFF00)
                "fields": [
                    {"name": "Elapsed",   "value": f"{elapsed:.1f}s",          "inline": True},
                    {"name": "Threshold", "value": f"{SLOW_CYCLE_THRESHOLD_SEC}s", "inline": True},
                    {"name": "Cycle #",   "value": str(cycle_num),             "inline": True},
                ],
                "footer": {"text": "IDVTuber Tracker"},
            }],
        }
        requests.post(
            DISCORD_WEBHOOK,
            json=body,
            timeout=10,
        )
        log.warning(
            "Slow cycle alert sent to Discord: %.1fs elapsed (threshold %ds).",
            elapsed, SLOW_CYCLE_THRESHOLD_SEC,
        )
    except Exception as e:
        log.warning("Could not send slow-cycle Discord notification: %s", e)


def deploy_dashboard() -> None:
    """
    Fire a repository_dispatch event on DASHBOARD_REPO to trigger the live-loop
    GitHub Actions workflow (deploy_dashboard_live.yml), which now does ALL
    dashboard generation and deployment itself by running generate_live.py
    directly against the database on the ubuntu runner.

    Previously this function also cloned the dashboard repo, copied tracker's
    own locally pre-rendered dashboard/ folder into it, committed, and pushed
    before dispatching. That meant the dashboard was fully generated twice per
    deploy cycle — once here on the Windows self-hosted runner (via the now-
    removed regenerate_dashboard()), and again inside the GH Actions workflow
    itself. Removing the local generation entirely and leaving this function
    as a thin trigger eliminates that duplicated work; the workflow's own
    generate_live.py is now the single source of truth for dashboard output.
    """
    pat            = os.environ.get("GH_PAT", "")
    # DASHBOARD_REPO is the slug of the separate repo that hosts GitHub Pages,
    # e.g. "idvtuber-tracker/dashboard".
    dashboard_repo = os.environ.get("DASHBOARD_REPO", "").strip()

    if not pat:
        log.error("GH_PAT is not set — cannot dispatch dashboard deploy.")
        return
    if not dashboard_repo:
        log.error("DASHBOARD_REPO is not set — cannot dispatch dashboard deploy.")
        return

    headers = {
        "Authorization":        f"Bearer {pat}",
        "Accept":               "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
        "Content-Type":         "application/json",
    }
    payload = json.dumps({
        "event_type": "deploy-dashboard",
        "client_payload": {"triggered_by": "tracker"}
    })
    try:
        resp = requests.post(
            f"https://api.github.com/repos/{dashboard_repo}/dispatches",
            headers=headers,
            data=payload,
            timeout=10,
        )
        if resp.status_code == 204:
            log.info("Deploy event fired on %s successfully.", dashboard_repo)
        else:
            log.error(
                "Deploy event on %s failed: %s %s",
                dashboard_repo, resp.status_code, resp.text
            )
    except requests.exceptions.ConnectionError as e:
        log.error("Deploy dispatch failed (network error): %s", e)
    except requests.exceptions.Timeout:
        log.error("Deploy dispatch timed out.")

# ══════════════════════════════════════════════════════════════════════════════
# CSV
# ══════════════════════════════════════════════════════════════════════════════

CSV_FIELDS = [
    "collected_at", "channel_id", "channel_name", "video_id", "video_title",
    "concurrent_viewers", "like_count", "comment_count", "stream_status",
    "scheduled_start", "actual_start",
]


def save_to_csv(row: dict) -> None:
    write_header = not os.path.exists(CSV_OUTPUT_PATH)
    with open(CSV_OUTPUT_PATH, "a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=CSV_FIELDS)
        if write_header:
            writer.writeheader()
        writer.writerow({k: row.get(k) for k in CSV_FIELDS})


# ══════════════════════════════════════════════════════════════════════════════
# YOUTUBE API HELPERS
# ══════════════════════════════════════════════════════════════════════════════

# Video IDs already seen as neither live nor upcoming. A video that has become
# a normal upload / finished VOD never goes live again, so there is no point
# re-fetching it on every 15-minute scan.
_not_live_cache: set[str] = set()


def list_recent_video_ids(channel_id: str) -> Optional[list[str]]:
    """
    activities.list (1 unit) for one channel. Returns the recent upload video
    IDs, or None if the call failed / quota is exhausted (so the caller can
    tell "no videos" apart from "could not check").
    Safe to call from worker threads.
    """
    if _quota_paused():
        return None
    try:
        resp = _client().activities().list(
            part="contentDetails",
            channelId=channel_id,
            maxResults=10,
        ).execute()
        ids = []
        for item in resp.get("items", []):
            vid = item.get("contentDetails", {}).get("upload", {}).get("videoId")
            if vid:
                ids.append(vid)
        return ids
    except HttpError as e:
        if _is_quota_error(e):
            _handle_quota_error()
        else:
            log.error("activities API error for %s: %s", channel_id, e)
        return None
    except Exception as e:
        log.error("activities unexpected error for %s: %s", channel_id, e)
        return None


def _fetch_state_batch(batch: list[str]) -> Optional[dict]:
    if _quota_paused():
        return None
    try:
        resp = _client().videos().list(
            part="snippet,liveStreamingDetails",
            id=",".join(batch),
        ).execute()
        return {item["id"]: item for item in resp.get("items", [])}
    except HttpError as e:
        if _is_quota_error(e):
            _handle_quota_error()
        else:
            log.error("videos.list error during scan: %s", e)
        return None
    except Exception as e:
        log.error("videos.list unexpected error during scan: %s", e)
        return None


def fetch_video_states(video_ids: list[str]) -> Optional[dict]:
    """Batched (50/call), parallel videos.list. None if any batch failed."""
    batches = [video_ids[i:i + 50] for i in range(0, len(video_ids), 50)]
    out: dict = {}
    with ThreadPoolExecutor(max_workers=SCAN_WORKERS) as pool:
        for res in pool.map(_fetch_state_batch, batches):
            if res is None:
                return None
            out.update(res)
    return out


def discover_all() -> tuple[dict[str, dict], int]:
    """
    Scan every tracked channel for live/upcoming streams.

    Replaces the old sequential per-channel find_live_videos() loop, which made
    one activities.list call per channel plus up to 10 single-video
    videos.list calls per channel. Now:
      1. activities.list runs in parallel across channels (1 unit each);
      2. every candidate video ID is de-duplicated, minus the known-not-live
         cache, and checked with batched videos.list calls (50 IDs / call).

    Returns (discovered {video_id: stream_dict}, failed_call_count). A non-zero
    failed count means the result may be incomplete — callers must not treat
    streams missing from it as ended.
    """
    ch_to_ids: dict[str, list[str]] = {}
    failed = 0
    with ThreadPoolExecutor(max_workers=SCAN_WORKERS) as pool:
        for ch, ids in zip(CHANNEL_IDS, pool.map(list_recent_video_ids, CHANNEL_IDS)):
            if ids is None:
                failed += 1
            else:
                ch_to_ids[ch] = ids

    wanted = sorted({v for ids in ch_to_ids.values() for v in ids} - _not_live_cache)
    states = fetch_video_states(wanted) if wanted else {}
    if states is None:
        return {}, failed + 1

    discovered: dict[str, dict] = {}
    for ch, ids in ch_to_ids.items():
        for vid in ids:
            if vid in _not_live_cache:
                continue
            item = states.get(vid)
            if item is None:                      # deleted / private
                _not_live_cache.add(vid)
                continue
            snippet = item.get("snippet", {})
            status  = snippet.get("liveBroadcastContent")
            if status not in ("live", "upcoming"):
                _not_live_cache.add(vid)
                continue
            discovered[vid] = {
                "video_id":        vid,
                "channel_id":      ch,
                "channel_name":    snippet.get("channelTitle", ""),
                "video_title":     snippet.get("title", ""),
                "stream_status":   status,
                "scheduled_start": item.get("liveStreamingDetails", {}).get("scheduledStartTime"),
            }
    return discovered, failed


# ══════════════════════════════════════════════════════════════════════════════
# RUN HANDOFF (overlapping consecutive workflow runs)
# ══════════════════════════════════════════════════════════════════════════════

class HandoffLock:
    """
    Cross-process exclusive lock on a file. Only the run holding it writes to
    the DB. The OS releases it automatically if the process dies, so a crashed
    run can never leave the lock stuck. Works on Windows (msvcrt) and POSIX.
    """
    def __init__(self, path: str):
        self.path = path
        self.f = None

    def try_acquire(self) -> bool:
        if self.f is None:
            self.f = open(self.path, "a+b")
            if os.fstat(self.f.fileno()).st_size == 0:
                self.f.write(b"x")
                self.f.flush()
        try:
            self.f.seek(0)
            if os.name == "nt":
                import msvcrt
                msvcrt.locking(self.f.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(self.f.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            return True
        except OSError:
            return False

    def release(self) -> None:
        try:
            if self.f:
                self.f.close()
                self.f = None
        except Exception:
            pass


def _touch(path: str) -> None:
    try:
        with open(path, "w") as f:
            f.write(str(time.time()))
    except OSError as e:
        log.warning("Could not touch %s: %s", path, e)


def _remove(path: str) -> None:
    try:
        os.remove(path)
    except OSError:
        pass


def _save_state(streams: dict) -> None:
    try:
        tmp = STATE_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({"saved_at": time.time(), "streams": streams}, f, default=str)
        os.replace(tmp, STATE_FILE)
    except Exception as e:
        log.warning("Could not save known-stream state: %s", e)


def _load_state() -> dict:
    try:
        with open(STATE_FILE, encoding="utf-8") as f:
            data = json.load(f)
        age = time.time() - float(data.get("saved_at", 0))
        if age > STATE_MAX_AGE_SEC:
            log.info("Saved stream state is %.0fs old (> %ds) — ignoring.", age, STATE_MAX_AGE_SEC)
            return {}
        streams = data.get("streams", {})
        log.info("Restored %d known stream(s) from state saved %.0fs ago.", len(streams), age)
        return streams
    except FileNotFoundError:
        return {}
    except Exception as e:
        log.warning("Could not load known-stream state: %s", e)
        return {}


def successor_ready() -> bool:
    """True if a standby successor has refreshed the ready marker recently."""
    try:
        return time.time() - os.path.getmtime(READY_FILE) < 30
    except OSError:
        return False


def dispatch_successor() -> bool:
    """Start the next tracker.yml run (workflow_dispatch). True on success."""
    pat  = os.environ.get("GH_PAT", "")
    repo = os.environ.get("GITHUB_REPOSITORY", "")
    if not pat or not repo:
        log.error("GH_PAT / GITHUB_REPOSITORY missing — cannot dispatch successor.")
        return False
    try:
        r = requests.post(
            f"https://api.github.com/repos/{repo}/actions/workflows/tracker.yml/dispatches",
            headers={
                "Authorization":        f"Bearer {pat}",
                "Accept":               "application/vnd.github+json",
                "X-GitHub-Api-Version": "2022-11-28",
            },
            json={"ref": os.environ.get("TRACKER_REF", "main")},
            timeout=15,
        )
        if r.status_code == 204:
            return True
        log.error("Successor dispatch failed: %s %s", r.status_code, r.text)
    except Exception as e:
        log.warning("Successor dispatch error: %s", e)
    return False


def check_upcoming_went_live(video_ids: list[str]) -> dict[str, str]:
    """
    Fix A — Scheduled stream fast detection.

    For every video_id currently tracked as 'upcoming', call videos.list
    to check whether it has transitioned to 'live'. This costs 1 unit per
    call and runs every cycle, so a scheduled stream is detected within
    the next 30s cycle rather than waiting up to POLL_INTERVAL_SEC.

    Returns a dict of {video_id: new_status} for any that changed.
    """
    if not video_ids or _quota_paused():
        return {}
    changed: dict[str, str] = {}
    # videos.list accepts up to 50 IDs per call
    for i in range(0, len(video_ids), 50):
        batch = video_ids[i:i + 50]
        try:
            resp = youtube.videos().list(
                part="snippet",
                id=",".join(batch),
            ).execute()
            for item in resp.get("items", []):
                vid    = item["id"]
                status = item.get("snippet", {}).get("liveBroadcastContent")
                if status in ("live", "none"):
                    changed[vid] = status
        except HttpError as e:
            if _is_quota_error(e):
                _handle_quota_error()
                return changed
            log.error("check_upcoming_went_live error: %s", e)
    return changed


def get_video_analytics(video_id: str) -> Optional[dict]:
    """
    Fetch liveStreamingDetails + statistics for a single video.

    NOTE: Prefer get_bulk_video_analytics() when fetching multiple streams
    in the same cycle — it batches up to 50 IDs per API call instead of
    issuing one call per stream.
    """
    result = get_bulk_video_analytics([video_id])
    return result.get(video_id)


def get_bulk_video_analytics(video_ids: list[str]) -> dict[str, dict]:
    """
    Fetch liveStreamingDetails + statistics for up to N videos in batches
    of 50 (the videos.list API maximum).

    Returns a dict of {video_id: analytics_dict}. Missing IDs (deleted,
    private, quota exhausted, or returned no items) are simply absent from
    the result.

    Replaces the old per-stream get_video_analytics() loop in run() —
    100 live streams → 2 API calls instead of 100.
    If the daily quota is exhausted, API calls are paused until it resets.
    """
    if not video_ids or _quota_paused():
        return {}
    results: dict[str, dict] = {}
    for i in range(0, len(video_ids), 50):
        batch = video_ids[i:i + 50]
        try:
            resp = youtube.videos().list(
                part="liveStreamingDetails,statistics,snippet",
                id=",".join(batch),
            ).execute()
            for item in resp.get("items", []):
                vid   = item["id"]
                stats = item.get("statistics", {})
                live  = item.get("liveStreamingDetails", {})
                results[vid] = {
                    "concurrent_viewers": int(live.get("concurrentViewers", 0) or 0),
                    "view_count":         int(stats.get("viewCount", 0) or 0),
                    "like_count":         int(stats.get("likeCount", 0) or 0),
                    "comment_count":      int(stats.get("commentCount", 0) or 0),
                    "scheduled_start":    live.get("scheduledStartTime"),
                    "actual_start":       live.get("actualStartTime"),
                    # actualEndTime is set by YouTube the moment a livestream
                    # ends — this is the reliable signal for "stream finished
                    # normally", used below to write a closing vod row instead
                    # of silently dropping the stream with no final status.
                    "actual_end":         live.get("actualEndTime"),
                }
        except HttpError as e:
            if _is_quota_error(e):
                _handle_quota_error()
                return results   # return what we have
            log.error("videos API error in bulk fetch: %s", e)
    return results


# ══════════════════════════════════════════════════════════════════════════════
# VISUALIZATION
# ══════════════════════════════════════════════════════════════════════════════

def log_active_streams(active_streams: list[dict]) -> None:
    """Log a simple summary of currently active streams."""
    if not active_streams:
        log.info("No live or upcoming streams.")
        return
    log.info("Active streams (%d):", len(active_streams))
    for s in active_streams:
        log.info(
            "  [%s] %s — %s | viewers: %s, likes: %s, comments: %s",
            s["stream_status"].upper(),
            s.get("channel_name", ""),
            s.get("video_title", "")[:50],
            f'{s.get("concurrent_viewers", 0):,}',
            f'{s.get("like_count", 0):,}',
            f'{s.get("comment_count", 0):,}',
        )


# ══════════════════════════════════════════════════════════════════════════════
# CORE LOOP
# ══════════════════════════════════════════════════════════════════════════════

_running = True

def _handle_signal(sig, frame):
    global _running
    log.info("Shutdown signal received, exiting gracefully…")
    _running = False

signal.signal(signal.SIGINT,  _handle_signal)
signal.signal(signal.SIGTERM, _handle_signal)


def collect_and_store(stream: dict, table: str, analytics: dict) -> None:
    """Apply pre-fetched analytics for one live stream and persist to CSV + history.

    analytics must be a dict as returned by get_bulk_video_analytics() for
    this stream's video_id.  The caller (run()) fetches analytics for all
    live streams in one batched API call before invoking this function, so
    no additional HTTP requests are made here.

    Dashboard regeneration and DB writes are intentionally NOT done here —
    they are handled once per cycle in run() after all streams are processed,
    paying those fixed costs only once regardless of how many streams are live.
    """
    video_id = stream["video_id"]

    stream.update(analytics)
    stream["collected_at"] = datetime.now(timezone.utc).isoformat()

    history.setdefault(video_id, []).append((
        stream["collected_at"],
        analytics["concurrent_viewers"],
        analytics["like_count"],
        analytics["comment_count"],
    ))
    if len(history[video_id]) > MAX_HISTORY_POINTS:
        history[video_id].pop(0)

    save_to_csv(stream)
    # DB write is handled in run() via save_many_to_db() so all streams
    # are flushed in a single connection per cycle rather than one per stream.


def load_channel_tables_from_db() -> dict[str, str]:
    """
    Pre-populate channel_tables from the DB channels registry.

    Called once at startup. Returns {channel_id: table_name} for every
    channel already registered in the DB. This restores the full mapping
    after a restart so no channel ever has a missing table entry just
    because it had no stream at startup time.
    """
    if not AIVEN_DATABASE_URL:
        return {}
    conn = _new_conn()
    if conn is None:
        return {}
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute("SELECT channel_id, table_name FROM channels")
            rows = cur.fetchall()
        result = {row["channel_id"]: row["table_name"] for row in rows}
        log.info("Loaded %d channel table mapping(s) from DB.", len(result))
        return result
    except Exception as e:
        log.error("Could not load channel tables from DB: %s", e)
        return {}
    finally:
        try:
            conn.close()
        except Exception:
            pass


def ensure_all_channel_tables(existing: dict[str, str]) -> dict[str, str]:
    """
    Ensure every tracked channel has a DB table and a channel_tables entry.

    Called once at startup after load_channel_tables_from_db(). For channels
    already in the DB, their entry is already in `existing` — skip them.
    For genuinely new channels (not yet in DB), fetch their names from the
    YouTube channels.list API (1 unit per 50 channels) and call
    init_channel_table() so the table and registry entry exist before any
    stream is ever detected.

    Returns the updated channel_tables dict (existing + newly created).
    """
    result = dict(existing)
    new_ids = [ch for ch in CHANNEL_IDS if ch not in result]
    if not new_ids:
        log.info("All %d channel(s) already have DB table entries.", len(CHANNEL_IDS))
        return result

    log.info("%d new channel(s) not yet in DB — fetching names from YouTube API.",
             len(new_ids))

    names: dict[str, str] = {}   # channel_id → channel_name
    for i in range(0, len(new_ids), 50):
        batch = new_ids[i:i + 50]
        try:
            resp = youtube.channels().list(
                part="snippet",
                id=",".join(batch),
                maxResults=50,
            ).execute()
            for item in resp.get("items", []):
                cid   = item["id"]
                title = item.get("snippet", {}).get("title", cid)
                names[cid] = title
        except HttpError as e:
            if _is_quota_error(e):
                _handle_quota_error()
                log.error("Quota exhausted — cannot fetch channel names.")
                return result
            log.error("channels.list error at startup: %s", e)

    for ch_id in new_ids:
        ch_name = names.get(ch_id)
        if not ch_name:
            log.warning(
                "Could not fetch name for channel %s — table will be created "
                "on first stream detection instead.", ch_id
            )
            continue
        table = init_channel_table(ch_id, ch_name)
        if table:
            result[ch_id] = table
            log.info("Pre-initialised table for '%s' (%s).", ch_name, ch_id)

    return result


# ── Background dashboard deploy trigger ───────────────────────────────────────
# deploy_dashboard() is now just an HTTP POST (repository_dispatch) — no
# subprocess, no git clone/push. It's still run in a daemon thread purely as
# a safety margin against network hangs, so a slow GitHub API response can
# never stall the main poll loop.
#
# _dashboard_lock prevents a second dispatch from starting while a previous
# one is still in-flight (e.g. if a request is hanging on a slow connection).
_dashboard_lock = threading.Lock()


def _run_dashboard_in_background() -> None:
    """
    Launch deploy_dashboard() in a daemon thread so the main poll loop is
    never blocked by network latency to the GitHub API.

    If the lock is already held (a previous dispatch is still in-flight),
    this cycle's request is skipped and a warning is logged rather than
    queuing up a second concurrent dispatch.
    """
    def _worker():
        if not _dashboard_lock.acquire(blocking=False):
            log.warning(
                "Dashboard deploy dispatch skipped — previous one still in progress."
            )
            return
        try:
            deploy_dashboard()
        finally:
            _dashboard_lock.release()

    t = threading.Thread(target=_worker, name="dashboard-worker", daemon=True)
    t.start()


def run() -> int:
    log.info("Tracker starting. Monitoring channels: %s", CHANNEL_IDS)
    if AIVEN_DATABASE_URL:
        init_db()
    else:
        log.warning("No DB connection – CSV-only mode.")

    known_streams: dict[str, dict] = {}

    # Pre-populate channel_tables from the DB, then ensure every tracked
    # channel has a table — even ones that have never had a stream detected.
    # This means a channel that went live before being picked up by
    # activities.list will have its table ready the moment it's first seen.
    if AIVEN_DATABASE_URL:
        _db_tables    = load_channel_tables_from_db()
        channel_tables = ensure_all_channel_tables(_db_tables)
    else:
        channel_tables: dict[str, str] = {}

    # ── Handoff: become the active tracker, or warm up in standby ─────────────
    # If a predecessor run still holds the lock we do NOT write anything yet.
    # Instead we run one full (fast) scan to prime caches and learn which
    # streams are live, keep refreshing a "ready" marker so the predecessor
    # knows it may exit, and block until the lock is released. Takeover then
    # happens within ~1s with analytics for known live streams in the very
    # first cycle.
    lock = HandoffLock(LOCK_FILE)
    first_cycle_after_takeover = False
    if not HANDOFF_ENABLED:
        # Single-runner mode: no lock, no standby. Just restore live streams
        # from the previous run so analytics resume immediately.
        restored = _load_state()
        if restored:
            known_streams = restored
            if AIVEN_DATABASE_URL:
                for s_ in known_streams.values():
                    ch_ = s_.get("channel_id")
                    if ch_ and ch_ not in channel_tables:
                        tbl_ = init_channel_table(ch_, s_.get("channel_name", ""))
                        if tbl_:
                            channel_tables[ch_] = tbl_
            first_cycle_after_takeover = True
    elif lock.try_acquire():
        _remove(READY_FILE)                  # clear any stale marker
    else:
        log.info("Standby: predecessor still tracking — warming up.")
        _touch(READY_FILE)
        try:
            warm, warm_failed = discover_all()
            if not warm_failed:
                known_streams = warm
            log.info("Warm-up scan done: %d stream(s) known.", len(warm))
        except Exception as e:
            log.warning("Warm-up scan failed: %s", e)
        standby_start = time.monotonic()
        while _running and not lock.try_acquire():
            _touch(READY_FILE)
            if time.monotonic() - standby_start > STANDBY_TIMEOUT_SEC:
                log.warning("Standby timed out after %ds — predecessor still holds "
                            "the lock; exiting without taking over.", STANDBY_TIMEOUT_SEC)
                return 0
            time.sleep(1)
        if not _running:
            lock.release()
            return 3
        _remove(READY_FILE)
        log.info("Lock acquired — taking over tracking (%d known stream(s)).", len(known_streams))
        # Make sure every channel with a known stream has a table before the
        # first analytics write.
        if AIVEN_DATABASE_URL:
            for s_ in known_streams.values():
                ch_ = s_["channel_id"]
                if ch_ not in channel_tables:
                    tbl_ = init_channel_table(ch_, s_["channel_name"])
                    if tbl_:
                        channel_tables[ch_] = tbl_
        if known_streams:
            # Skip the scan on the first iteration so analytics start at once,
            # then rescan immediately afterwards (see end of the cycle).
            first_cycle_after_takeover = True

    run_started          = time.monotonic()
    successor_dispatched = False
    # Single-runner mode keeps the original behaviour: a signal-driven stop
    # exits 0. In handoff mode a stop is non-zero so the fallback restarts.
    exit_code            = 3 if HANDOFF_ENABLED else 0

    last_deploy_time  = datetime.now(timezone.utc)
    # How often to fire the dashboard deploy dispatch (seconds). Default 900s
    # = 15 min, matching the dashboard's target update window. REGEN_INTERVAL_SEC
    # no longer exists — local pre-rendering was removed; generate_live.py
    # inside the dashboard repo's own GH Actions workflow is now the only
    # place dashboard generation happens, triggered by this dispatch.
    DEPLOY_INTERVAL_SEC = int(os.environ.get("DEPLOY_INTERVAL_SEC", "900"))
    channel_poll_counter = 1 if first_cycle_after_takeover else 0
    cycle_num = 0

    log.info("Scanning for streams…")

    while _running:
        # ── planned lifetime / handoff ────────────────────────────────────
        age = time.monotonic() - run_started
        if HANDOFF_ENABLED and not successor_dispatched and age >= MAX_RUNTIME_SEC - HANDOFF_LEAD_SEC:
            successor_dispatched = dispatch_successor()
            log.info("Successor dispatch %s.",
                     "sent" if successor_dispatched else "FAILED (will retry)")
        if HANDOFF_ENABLED and age >= MAX_RUNTIME_SEC and successor_dispatched and successor_ready():
            log.info("Successor is ready — handing off after %.0f min.", age / 60)
            exit_code = 0
            break
        if HANDOFF_ENABLED and age >= MAX_RUNTIME_SEC + HANDOFF_GRACE_SEC:
            if successor_dispatched:
                log.warning("Successor never became ready — exiting anyway; "
                            "workflow fallback will restart.")
            else:
                log.error("Could not dispatch a successor — exiting non-zero so "
                          "the workflow fallback restarts the tracker.")
            exit_code = 2
            break

        # Daily quota exhausted: wait for the reset instead of calling the API.
        if _quota_paused():
            channel_poll_counter = 0   # rescan channels as soon as we resume
            time.sleep(min(30, STREAM_POLL_SEC))
            continue

        try:
            # ── activities.list channel scan (every POLL_INTERVAL_SEC) ────
            # Timed separately from the rest of the cycle. The scan is a parallel
            # batched HTTP pass (seconds, previously minutes) and is
            # excluded from the slow-cycle elapsed window so the alert only
            # fires for problems in the analytics/DB/dashboard work, not for
            # the expected scan cost.
            if channel_poll_counter == 0:
                scan_start = datetime.now(timezone.utc)
                discovered, scan_failed = discover_all()
                for vid, s in discovered.items():
                    ch = s["channel_id"]
                    if AIVEN_DATABASE_URL and ch not in channel_tables:
                        tbl = init_channel_table(ch, s["channel_name"])
                        if tbl:
                            channel_tables[ch] = tbl
                    if vid not in known_streams:
                        log.info("New stream detected (activities): %s — %s [%s]",
                                 s["channel_name"], s["video_title"], s["stream_status"])
                # Streams present in known_streams but absent from this scan's
                # discovered set have stopped being reported as live/upcoming
                # by activities.list. This is the ONLY place such streams are
                # ever detected, since find_live_videos() structurally never
                # returns anything but "live"/"upcoming" — so a stream that
                # ends is invisible to Step 2's per-cycle analytics loop
                # entirely; it simply vanishes from `discovered` here first,
                # on whatever cadence POLL_INTERVAL_SEC happens to run.
                #
                # Previously this branch only logged "Stream ended" and let
                # `known_streams = discovered` (below) silently drop the
                # stream with NO closing database row ever written — leaving
                # its last DB row permanently stamped stream_status="live".
                # This is the actual root cause of streams staying stuck
                # "live" forever in the live table and every downstream
                # dashboard/archiver script that reads it.
                #
                # Fix: fetch final analytics for each dropped stream (one
                # more videos.list batch call) and write a proper closing
                # row with stream_status="vod" before discarding it.
                # If quota ran out mid-scan, `discovered` is incomplete — don't
                # treat missing streams as ended; keep the previous state.
                scan_incomplete = bool(scan_failed) or _quota_paused()
                if scan_failed:
                    log.warning("Channel scan had %d failed call(s) — keeping previously "
                                "known streams and only adding new ones.", scan_failed)
                ended_ids = [] if scan_incomplete else [vid for vid in known_streams if vid not in discovered
                             and known_streams[vid].get("stream_status") == "live"]
                if ended_ids:
                    final_analytics = get_bulk_video_analytics(ended_ids)
                    closing_batch: list[tuple[dict, str]] = []
                    for vid in ended_ids:
                        stream = known_streams[vid]
                        analytics = final_analytics.get(vid)
                        table = channel_tables.get(stream.get("channel_id"))
                        if not table:
                            log.info("Stream ended (no table, skip close): %s", vid)
                            continue
                        if analytics is not None:
                            stream.update(analytics)
                        else:
                            # Video deleted/private/unreachable — write the
                            # closing row anyway with whatever counts we last
                            # had, rather than leaving it permanently "live".
                            stream.setdefault("concurrent_viewers", 0)
                            stream.setdefault("view_count", 0)
                            stream.setdefault("like_count", 0)
                            stream.setdefault("comment_count", 0)
                        stream["stream_status"] = "vod"
                        stream["collected_at"]  = datetime.now(timezone.utc).isoformat()
                        closing_batch.append((dict(stream), table))
                        log.info("Stream ended: %s — %s (closing vod row written)",
                                 stream.get("channel_name", ""), vid)
                    if closing_batch:
                        save_many_to_db(closing_batch)

                for vid in list(known_streams):
                    if vid not in discovered and known_streams[vid].get("stream_status") != "live":
                        log.info("Stream ended (was not live, no row needed): %s", vid)
                if not scan_incomplete:
                    known_streams = discovered
                else:
                    for vid, s in discovered.items():
                        known_streams.setdefault(vid, s)
                scan_elapsed = (datetime.now(timezone.utc) - scan_start).total_seconds()
                log.info(
                    "Channel scan completed: %d channel(s), %d stream(s) found in %.1fs.",
                    len(CHANNEL_IDS), len(known_streams), scan_elapsed,
                )

            channel_poll_counter = (channel_poll_counter + 1) % max(1, POLL_INTERVAL_SEC // STREAM_POLL_SEC)

            # cycle_start is set AFTER the channel scan so that scan latency
            # (which is expected and unavoidable) does not count toward the
            # slow-cycle threshold. The scan timing is logged separately above.
            cycle_start = datetime.now(timezone.utc)

            # ── upcoming→live fast detection (every cycle, 1 unit/vid) ────
            # Only fast-poll streams whose scheduled start is within
            # UPCOMING_POLL_WINDOW_SEC of now. Streams scheduled hours away
            # are left to the normal activities.list scan — polling them
            # every 30s wastes API calls on guaranteed "still upcoming" results.
            # Streams with no known scheduled_start are always included as a
            # safe fallback (we don't know when they'll start).
            _now_utc = datetime.now(timezone.utc)
            _window  = timedelta(seconds=UPCOMING_POLL_WINDOW_SEC)
            upcoming_ids = []
            for vid, s in known_streams.items():
                if s.get("stream_status") != "upcoming":
                    continue
                sched = s.get("scheduled_start")
                if sched is None:
                    upcoming_ids.append(vid)
                    continue
                try:
                    sched_dt = datetime.fromisoformat(
                        sched.replace("Z", "+00:00")
                    )
                    if sched_dt - _now_utc <= _window:
                        upcoming_ids.append(vid)
                except (ValueError, TypeError):
                    upcoming_ids.append(vid)  # unparseable — include as fallback
            if upcoming_ids:
                status_changes = check_upcoming_went_live(upcoming_ids)
                for vid, new_status in status_changes.items():
                    if new_status == "live" and known_streams.get(vid, {}).get("stream_status") != "live":
                        known_streams[vid]["stream_status"] = "live"
                        ch_id   = known_streams[vid].get("channel_id", "")
                        ch_name = known_streams[vid].get("channel_name", "")
                        if AIVEN_DATABASE_URL and ch_id and ch_id not in channel_tables:
                            tbl = init_channel_table(ch_id, ch_name)
                            if tbl:
                                channel_tables[ch_id] = tbl
                        log.info("Stream went live (fast poll): %s — %s",
                                 ch_name or vid,
                                 known_streams[vid].get("video_title", ""))
                    elif new_status == "none":
                        # Stream ended or was cancelled without going live
                        log.info("Upcoming stream cancelled/ended: %s", vid)
                        known_streams.pop(vid, None)

        except Exception as e:
            log.error("Unexpected error in main loop: %s — continuing in %ds",
                      e, STREAM_POLL_SEC)
            time.sleep(STREAM_POLL_SEC)
            continue

        active_streams: list[dict] = list(known_streams.values())

        # ── Step 1: bulk-fetch analytics for all live streams in one go ───
        # get_bulk_video_analytics() batches up to 50 IDs per videos.list
        # call, so 100 live streams costs 2 API calls instead of 100.
        live_streams = [s for s in active_streams if s["stream_status"] == "live"]
        live_ids     = [s["video_id"] for s in live_streams]
        bulk_analytics: dict[str, dict] = {}
        if live_ids:
            bulk_analytics = get_bulk_video_analytics(live_ids)
            log.info(
                "Bulk analytics fetched: %d live stream(s), %d result(s) returned "
                "(%d API call(s)).",
                len(live_ids), len(bulk_analytics),
                (len(live_ids) + 49) // 50,
            )

        # ── Step 2: apply analytics, write CSV + history ──────────────────
        # A live stream can stop appearing as "live" for two different
        # reasons, and they must be handled differently:
        #   1. It genuinely ended — YouTube sets actualEndTime on
        #      liveStreamingDetails the moment broadcast stops. This is the
        #      reliable signal. We write ONE final row with
        #      stream_status="vod" so the stream's last DB row correctly
        #      reflects that it finished, instead of being silently
        #      abandoned mid-"live" forever (which previously caused every
        #      dashboard/archiver script reading this data to treat it as
        #      still live indefinitely).
        #   2. Analytics are simply missing this cycle (deleted, made
        #      private, transient API hiccup) — actualEndTime is also absent
        #      in this case. We tolerate a few consecutive misses (in case
        #      it's transient) before giving up and dropping the stream
        #      without writing a closing row, since we have no reliable way
        #      to know its final stats.
        db_batch: list[tuple[dict, str]] = []
        any_live = False
        ended_video_ids: list[str] = []

        for stream in active_streams:
            if stream["stream_status"] == "live":
                video_id  = stream["video_id"]
                analytics = bulk_analytics.get(video_id)

                if analytics is not None and analytics.get("actual_end"):
                    # Stream ended normally — write one final closing row
                    # with stream_status="vod" using whatever final stats
                    # YouTube returned in this same response, then stop
                    # tracking it. This is the row that was previously
                    # never written.
                    table = channel_tables.get(stream["channel_id"])
                    stream.update(analytics)
                    stream["stream_status"]   = "vod"
                    stream["collected_at"]    = datetime.now(timezone.utc).isoformat()
                    if table:
                        db_batch.append((dict(stream), table))
                    log.info(
                        "Stream ended: %s — %s (closing vod row written)",
                        stream.get("channel_name", ""), video_id,
                    )
                    ended_video_ids.append(video_id)
                    continue

                if analytics is None and _quota_paused():
                    # Missing because quota ran out, not because the stream
                    # vanished — don't count it as a miss.
                    continue

                if analytics is None:
                    # No data at all this cycle — could be deleted/private,
                    # or a transient API gap. Tolerate a few misses before
                    # giving up, in case it's transient.
                    miss_count = stream.get("_analytics_miss_count", 0) + 1
                    stream["_analytics_miss_count"] = miss_count
                    if miss_count < ANALYTICS_MISS_TOLERANCE:
                        log.warning(
                            "No analytics returned for live stream %s (%s) — "
                            "miss %d/%d, will retry.",
                            video_id, stream.get("channel_name", ""),
                            miss_count, ANALYTICS_MISS_TOLERANCE,
                        )
                        continue
                    # Exhausted tolerance — give up without a closing row,
                    # since we have no final stats to write. This stream's
                    # last DB row will remain "live"; the backfill loop's
                    # staleness handling (or a future archiver pass) is the
                    # backstop for this rarer case.
                    log.warning(
                        "No analytics for live stream %s (%s) after %d "
                        "consecutive misses — dropping without closing row.",
                        video_id, stream.get("channel_name", ""), miss_count,
                    )
                    ended_video_ids.append(video_id)
                    continue

                stream.pop("_analytics_miss_count", None)
                table = channel_tables.get(stream["channel_id"])
                collect_and_store(stream, table, analytics)
                if table:
                    db_batch.append((stream, table))
                any_live = True
            else:
                stream.setdefault("concurrent_viewers", 0)
                stream.setdefault("like_count", 0)
                stream.setdefault("comment_count", 0)

        for vid in ended_video_ids:
            known_streams.pop(vid, None)

        # ── Step 3: flush all DB rows in one connection ───────────────────
        if db_batch:
            save_many_to_db(db_batch)

        # ── Step 4: deploy dashboard trigger (non-blocking) ───────────────
        # deploy_dashboard() is now a single fast HTTP POST (repository_dispatch),
        # not a subprocess. Running it in a daemon thread is just a safety
        # margin against a slow network response. last_deploy_time is updated
        # immediately so a subsequent cycle never double-fires even if the
        # dispatch request hasn't completed yet.
        if any_live:
            now = datetime.now(timezone.utc)
            deploy_due = (now - last_deploy_time).total_seconds() >= DEPLOY_INTERVAL_SEC
            if deploy_due:
                last_deploy_time = now
                _run_dashboard_in_background()

        log_active_streams(active_streams)
        _save_state(known_streams)

        # ── Step 5: sleep only the remaining time ─────────────────────────
        # Subtract the time already spent on work so the total cycle length
        # stays close to STREAM_POLL_SEC regardless of how many streams are
        # live or how long the dashboard regeneration takes.
        elapsed   = (datetime.now(timezone.utc) - cycle_start).total_seconds()
        remaining = max(0.0, STREAM_POLL_SEC - elapsed)
        if first_cycle_after_takeover:
            # Analytics for the warm-up streams are in; now run the real scan
            # right away (no sleep) to catch anything that started/ended
            # while this run was in standby.
            first_cycle_after_takeover = False
            channel_poll_counter = 0
            remaining = 0.0
        cycle_num += 1
        log.info(
            "Cycle %d: %.1fs work + %.1fs sleep = %.1fs total | "
            "Next channel scan in %ds",
            cycle_num, elapsed, remaining, elapsed + remaining,
            (max(1, POLL_INTERVAL_SEC // STREAM_POLL_SEC) - channel_poll_counter)
            * STREAM_POLL_SEC,
        )
        if elapsed > SLOW_CYCLE_THRESHOLD_SEC and cycle_num > 1:
            _notify_slow_cycle(elapsed, cycle_num)
        time.sleep(remaining)

    lock.release()
    log.info("Tracker stopped (exit code %d).", exit_code)
    return exit_code


if __name__ == "__main__":
    sys.exit(run())
