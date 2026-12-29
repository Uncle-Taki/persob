-- A completed recovery crawl that proves a source message is absent from
-- Telegram history must leave a durable tombstone. Marking the offers expired
-- alone is not enough: an exact stale raw replay could reapply the old
-- revision and reactivate them. A newer revision or a later durable crawl
-- observation supersedes this fence.
CREATE TABLE IF NOT EXISTS source_message_retirements (
    source_message_id TEXT PRIMARY KEY,
    workspace_id UUID NOT NULL,
    retired_revision_at TIMESTAMPTZ NOT NULL,
    retired_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    reason TEXT NOT NULL,
    crawl_id UUID REFERENCES source_crawls(id) ON DELETE SET NULL
);
