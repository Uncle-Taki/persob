ALTER TABLE telegram_sources
    ADD COLUMN history_scan_offset BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN history_scan_newest BIGINT NOT NULL DEFAULT 0;
