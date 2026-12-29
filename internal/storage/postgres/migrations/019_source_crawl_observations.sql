-- A recovery crawl proves which messages still exist in its window. Offers
-- whose source message was not observed after a completed recovery are retired:
-- Telegram history never returns deleted messages, so absence is the only
-- durable deletion evidence available after a gap.
CREATE TABLE IF NOT EXISTS source_crawl_observations (
    crawl_id UUID NOT NULL REFERENCES source_crawls(id) ON DELETE CASCADE,
    source_message_id TEXT NOT NULL,
    observed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (crawl_id, source_message_id)
);
