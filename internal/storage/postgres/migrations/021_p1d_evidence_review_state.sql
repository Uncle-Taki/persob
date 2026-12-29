-- P1-D: evidence review state binds the listing revision observed and uses a
-- monotonic version so a stale reviewer decision cannot overwrite a conflict.
ALTER TABLE seller_claims
    ADD COLUMN IF NOT EXISTS listing_revision TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS version BIGINT NOT NULL DEFAULT 1,
    ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW();
UPDATE seller_claims sc
SET listing_revision=o.source_revision_at
FROM conversations c JOIN offers o ON o.id=c.offer_id
WHERE c.id=sc.conversation_id AND sc.listing_revision IS NULL;
