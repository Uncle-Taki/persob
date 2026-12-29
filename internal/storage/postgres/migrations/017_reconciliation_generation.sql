-- A recovery crawl may only clear the fence for the generation of the gap it
-- was queued to cover. An unrelated dated crawl completes without proving
-- coverage of the gap that suspended sending.
ALTER TABLE telegram_sources
    ADD COLUMN IF NOT EXISTS reconciliation_generation BIGINT NOT NULL DEFAULT 0;

ALTER TABLE source_crawls
    ADD COLUMN IF NOT EXISTS reconciliation_generation BIGINT NOT NULL DEFAULT 0;

-- One operator crawl and one recovery crawl per gap generation may be
-- unfinished together. A running dated crawl must not suppress recovery.
DROP INDEX IF EXISTS source_crawls_one_unfinished;
CREATE UNIQUE INDEX IF NOT EXISTS source_crawls_one_unfinished_manual
    ON source_crawls(source_id)
    WHERE status IN ('queued','running','paused','waiting') AND reconciliation_generation=0;
CREATE UNIQUE INDEX IF NOT EXISTS source_crawls_one_unfinished_recovery
    ON source_crawls(source_id,reconciliation_generation)
    WHERE status IN ('queued','running','paused','waiting') AND reconciliation_generation>0;
