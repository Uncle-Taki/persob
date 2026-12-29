-- A linked discussion is a distinct peer with its own access hash and history
-- cursor. It must be resolved explicitly and traversed independently; a parent
-- checkpoint must never certify that linked replies were covered.
ALTER TABLE telegram_sources
    ADD COLUMN IF NOT EXISTS linked_discussion_access_hash BIGINT NOT NULL DEFAULT 0;

ALTER TABLE source_crawls
    ADD COLUMN IF NOT EXISTS linked_offset_id INTEGER NOT NULL DEFAULT 0 CHECK(linked_offset_id >= 0),
    ADD COLUMN IF NOT EXISTS parent_complete BOOLEAN NOT NULL DEFAULT false,
    ADD COLUMN IF NOT EXISTS linked_complete BOOLEAN NOT NULL DEFAULT false;
