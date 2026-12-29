-- A Telegram message is the revision boundary for every listing item it
-- contains. The watermark makes replay, out-of-order delivery and same-second
-- edits deterministic before any item, match, draft or retirement is written.
CREATE TABLE IF NOT EXISTS source_message_revisions (
    source_message_id TEXT PRIMARY KEY,
    workspace_id UUID NOT NULL,
    revision_at TIMESTAMPTZ NOT NULL,
    content_digest TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'applied'
        CHECK(status IN ('applied','review')),
    review_reason TEXT NOT NULL DEFAULT '',
    committed_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_source_message_revisions_review
    ON source_message_revisions(status) WHERE status='review';

-- An ambiguous or withdrawn revision is preserved for review but can never be
-- active, matched, ranked or contacted again.
ALTER TABLE offers
    ADD COLUMN IF NOT EXISTS review_required_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS review_reason TEXT NOT NULL DEFAULT '';

-- Match rows record the exact offer revision and requirement version they were
-- decided against. A read or action must present the same versions; legacy rows
-- without the binding are retained as evidence but never surface.
ALTER TABLE offer_match_results
    ADD COLUMN IF NOT EXISTS offer_revision_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS offer_content_hash TEXT,
    ADD COLUMN IF NOT EXISTS interest_version BIGINT,
    ADD COLUMN IF NOT EXISTS invalidated_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS invalidated_reason TEXT NOT NULL DEFAULT '';
CREATE INDEX IF NOT EXISTS idx_match_live_version
    ON offer_match_results(offer_id,user_id,offer_revision_at,interest_version)
    WHERE invalidated_at IS NULL;

-- A draft or approval derived from a superseded revision stays as historical
-- evidence, but its approval and queued private effect are invalidated.
ALTER TABLE conversations
    ADD COLUMN IF NOT EXISTS invalidated_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS invalidated_reason TEXT NOT NULL DEFAULT '';
