-- Bind the SQL listing watermark to the exact raw Telegram revision used by
-- the worker. Older rows retain an empty key and are conservatively replayed
-- or moved to review when their timestamp matches.
ALTER TABLE source_message_revisions
    ADD COLUMN IF NOT EXISTS raw_revision_key TEXT NOT NULL DEFAULT '';
