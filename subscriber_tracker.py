import os, sys, logging
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo
import psycopg2, psycopg2.extras
from googleapiclient.discovery import build

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger(__name__)

API_KEY     = (os.environ.get("YOUTUBE_API_KEY") or "").strip()
CHANNEL_IDS = [c.strip() for c in os.environ.get("CHANNEL_IDS", "").split(",") if c.strip()]
DB_URL      = os.environ.get("AIVEN_DATABASE_URL", "")
if not (API_KEY and CHANNEL_IDS and DB_URL):
    sys.exit("ERROR: YOUTUBE_API_KEY, CHANNEL_IDS and AIVEN_DATABASE_URL must all be set.")

def fetch_stats(ids):
    yt, out = build("youtube", "v3", developerKey=API_KEY), {}
    for i in range(0, len(ids), 50):
        resp = yt.channels().list(part="statistics", id=",".join(ids[i:i+50]),
                                  maxResults=50).execute()
        for it in resp.get("items", []):
            s = it.get("statistics", {})
            hidden = s.get("hiddenSubscriberCount", False)
            out[it["id"]] = (
                None if hidden else int(s.get("subscriberCount", 0)),
                int(s.get("viewCount", 0)),
                int(s.get("videoCount", 0)),
            )
    return out

def main():
    today = datetime.now(ZoneInfo("Asia/Jakarta")).date()
    stats = fetch_stats(CHANNEL_IDS)
    missing = len(CHANNEL_IDS) - len(stats)
    if missing:
        log.warning("%d channel ID(s) returned nothing (deleted/terminated/typo).", missing)
    if not stats:
        sys.exit("ERROR: API returned no channels; nothing to save.")
    rows = [(cid, today, *v) for cid, v in stats.items()]

    conn = psycopg2.connect(DB_URL, sslmode="require")
    with conn, conn.cursor() as cur:
        cur.execute(Path("sql/channel_stats_daily.sql").read_text())
        psycopg2.extras.execute_values(cur, """
            INSERT INTO channel_stats_daily
                (channel_id, snapshot_date, subscriber_count, view_count, video_count)
            VALUES %s
            ON CONFLICT (channel_id, snapshot_date) DO UPDATE SET
                subscriber_count = EXCLUDED.subscriber_count,
                view_count       = EXCLUDED.view_count,
                video_count      = EXCLUDED.video_count,
                collected_at     = NOW()
        """, rows)
    conn.close()
    log.info("Saved %d/%d channel snapshots for %s", len(rows), len(CHANNEL_IDS), today)

if __name__ == "__main__":
    main()
