CREATE TABLE IF NOT EXISTS channel_stats_daily (
    channel_id       TEXT        NOT NULL,
    snapshot_date    DATE        NOT NULL,          -- WIB date
    collected_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    subscriber_count BIGINT,                        -- NULL = hidden
    view_count       BIGINT,
    video_count      BIGINT,
    PRIMARY KEY (channel_id, snapshot_date)
);
CREATE INDEX IF NOT EXISTS idx_csd_date ON channel_stats_daily(snapshot_date);
