-- Persistent Telegram update positions. Without these the collector restarts at
-- the newest point and silently loses edits/deletes that arrived while the
-- process was down. Channel pts values are independent of the account sequence.
CREATE TABLE IF NOT EXISTS telegram_update_states (
    telegram_account_id BIGINT PRIMARY KEY,
    pts INTEGER NOT NULL DEFAULT 0,
    qts INTEGER NOT NULL DEFAULT 0,
    date INTEGER NOT NULL DEFAULT 0,
    seq INTEGER NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS telegram_update_channel_states (
    telegram_account_id BIGINT NOT NULL,
    channel_id BIGINT NOT NULL,
    pts INTEGER NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY(telegram_account_id, channel_id)
);

CREATE TABLE IF NOT EXISTS telegram_update_channel_access (
    telegram_account_id BIGINT NOT NULL,
    channel_id BIGINT NOT NULL,
    access_hash BIGINT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY(telegram_account_id, channel_id)
);

-- A detected update gap can hide an edit, delete or retirement. Sending or
-- replying from stale listing terms is suspended until a history crawl covering
-- the gap has completed. Inactive sources never send, so only active ones are
-- flagged and queued for reconciliation.
ALTER TABLE telegram_sources
    ADD COLUMN IF NOT EXISTS reconciliation_required_at TIMESTAMPTZ;

CREATE INDEX IF NOT EXISTS idx_telegram_sources_reconciliation
    ON telegram_sources(reconciliation_required_at)
    WHERE reconciliation_required_at IS NOT NULL;
