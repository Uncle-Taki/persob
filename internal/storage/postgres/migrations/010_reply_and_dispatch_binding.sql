-- Bind private replies, approval and delivery to an authenticated Telegram
-- account, a verified peer and an exact durably sent prompt.
CREATE TABLE IF NOT EXISTS telegram_accounts (
    id BIGINT PRIMARY KEY,
    phone_number TEXT NOT NULL DEFAULT '',
    authorized_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

ALTER TABLE interests
    ADD COLUMN IF NOT EXISTS version BIGINT NOT NULL DEFAULT 1,
    ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW();

ALTER TABLE conversations
    ADD COLUMN IF NOT EXISTS interest_id UUID REFERENCES interests(id) ON DELETE SET NULL,
    ADD COLUMN IF NOT EXISTS purpose TEXT NOT NULL DEFAULT 'listing_intake',
    ADD COLUMN IF NOT EXISTS approval_offer_revision_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS approval_source_message_id TEXT,
    ADD COLUMN IF NOT EXISTS approval_source_item_key TEXT,
    ADD COLUMN IF NOT EXISTS approval_interest_version BIGINT,
    ADD COLUMN IF NOT EXISTS approval_expires_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS approval_purpose TEXT NOT NULL DEFAULT 'listing_intake',
    ADD COLUMN IF NOT EXISTS approval_policy_version TEXT NOT NULL DEFAULT 'purchasing-v1',
    ADD COLUMN IF NOT EXISTS approval_legacy BOOLEAN NOT NULL DEFAULT false;

-- Every approval that predates this migration was granted without an immutable
-- revision, requirement version, recipient and purpose binding. It must not be
-- retroactively filled from current rows: the approver never saw those terms.
-- Keep the historical record, but make it unusable until a fresh approval.
UPDATE conversations
SET approval_legacy = true,
    approval_expires_at = NULL
WHERE approved_at IS NOT NULL;

ALTER TABLE outbound_messages
    ADD COLUMN IF NOT EXISTS telegram_account_id BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS prompt_expires_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS responded_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS send_started_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS claimed_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS claim_generation BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS uncertain_reason TEXT,
    ADD COLUMN IF NOT EXISTS cancel_reason TEXT,
    ADD COLUMN IF NOT EXISTS resume_count INT NOT NULL DEFAULT 0;

ALTER TABLE outbound_messages DROP CONSTRAINT IF EXISTS outbound_messages_status_check;
ALTER TABLE outbound_messages ADD CONSTRAINT outbound_messages_status_check
    CHECK(status IN ('queued','sending','sent','failed','uncertain','exhausted','cancelled'));

-- Historical sent rows have no proven account identity and may contain many
-- unanswered rows for one seller. Treat them as closed exchanges so the active
-- exchange invariant can be enforced without inventing a sender or deleting
-- evidence. They remain visible as sent history and can never be reply-bound
-- because their account id is zero.
UPDATE outbound_messages
SET responded_at = COALESCE(sent_at, created_at)
WHERE status = 'sent' AND responded_at IS NULL;

-- Exactly one delivered prompt can be resolved for an account/peer/message.
-- Account zero is deliberately excluded: it identifies unbound legacy history,
-- not an authenticated sender.
CREATE UNIQUE INDEX IF NOT EXISTS uq_outbound_sent_prompt
    ON outbound_messages(telegram_account_id, seller_id, telegram_message_id)
    WHERE status='sent' AND telegram_account_id>0 AND telegram_message_id IS NOT NULL;
-- One unanswered exchange per authenticated account and peer, across buyers.
CREATE UNIQUE INDEX IF NOT EXISTS uq_outbound_active_exchange
    ON outbound_messages(telegram_account_id, seller_id)
    WHERE status='sent' AND telegram_account_id>0 AND responded_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_outbound_dispatch_claim
    ON outbound_messages(status, available_at, created_at);

CREATE TABLE IF NOT EXISTS outbound_exchanges (
    id UUID PRIMARY KEY,
    telegram_account_id BIGINT NOT NULL,
    peer_id BIGINT NOT NULL,
    outbound_id UUID NOT NULL UNIQUE REFERENCES outbound_messages(id) ON DELETE CASCADE,
    state TEXT NOT NULL CHECK(state IN ('sending','sent','replied','expired','failed','stopped','uncertain')),
    generation BIGINT NOT NULL DEFAULT 1,
    prompt_message_id BIGINT,
    lease_until TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE UNIQUE INDEX IF NOT EXISTS uq_outbound_exchange_active
    ON outbound_exchanges(telegram_account_id, peer_id)
    WHERE state IN ('sending','sent');
CREATE INDEX IF NOT EXISTS idx_outbound_exchange_lease
    ON outbound_exchanges(state, lease_until);

-- Peer access hashes belong to the authenticated account that observed them.
-- The gateway owns a single session today, but the binding is recorded so a
-- dispatch cannot use a hash cached under another account.
ALTER TABLE telegram_peer_cache
    ADD COLUMN IF NOT EXISTS telegram_account_id BIGINT NOT NULL DEFAULT 0;
CREATE INDEX IF NOT EXISTS idx_telegram_peer_cache_account
    ON telegram_peer_cache(telegram_account_id, peer_id);

-- A recognized stop is durable for the authenticated account and verified peer,
-- independent of any conversation state. Only metadata is retained here.
CREATE TABLE IF NOT EXISTS telegram_peer_stops (
    telegram_account_id BIGINT NOT NULL,
    peer_id BIGINT NOT NULL,
    reason TEXT NOT NULL DEFAULT 'seller_stop',
    stopped_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY(telegram_account_id, peer_id)
);

ALTER TABLE inbound_receipts
    ADD COLUMN IF NOT EXISTS telegram_account_id BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS reply_to_message_id BIGINT;
CREATE UNIQUE INDEX IF NOT EXISTS uq_inbound_account_receipt
    ON inbound_receipts(telegram_account_id, peer_id, message_id);

-- Ambiguous private input is quarantined by metadata and payload digest only.
CREATE TABLE IF NOT EXISTS inbound_quarantine (
    id UUID PRIMARY KEY,
    telegram_account_id BIGINT NOT NULL,
    peer_id BIGINT NOT NULL,
    message_id BIGINT NOT NULL,
    reply_to_message_id BIGINT,
    reason TEXT NOT NULL,
    payload_sha256 TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(telegram_account_id, peer_id, message_id)
);

-- Seller answers are conversation-scoped claims with provenance. They are not
-- shared listing attributes: two buyers may receive divergent statements from
-- the same seller, and a private statement is not verified pricing evidence.
CREATE TABLE IF NOT EXISTS conversation_claims (
    id UUID PRIMARY KEY,
    conversation_id UUID NOT NULL REFERENCES conversations(id) ON DELETE CASCADE,
    field TEXT NOT NULL,
    value JSONB NOT NULL,
    provenance TEXT NOT NULL DEFAULT 'seller_reply',
    telegram_account_id BIGINT NOT NULL,
    peer_id BIGINT NOT NULL,
    source_message_id BIGINT NOT NULL,
    prompt_message_id BIGINT,
    observed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    review_status TEXT NOT NULL DEFAULT 'unverified'
        CHECK(review_status IN ('unverified','accepted','rejected')),
    reviewed_by UUID REFERENCES users(id) ON DELETE SET NULL,
    reviewed_at TIMESTAMPTZ,
    UNIQUE(conversation_id, field, source_message_id)
);
CREATE INDEX IF NOT EXISTS idx_conversation_claims_review
    ON conversation_claims(conversation_id, review_status);

-- Source use and contact have separate, explicit, expiring permissions. No row
-- is backfilled: existing ingestion remains visible but cannot invoke external
-- processing or outreach until an administrator records the basis.
CREATE TABLE IF NOT EXISTS source_permissions (
    source_id UUID NOT NULL REFERENCES telegram_sources(id) ON DELETE CASCADE,
    purpose TEXT NOT NULL CHECK(purpose IN ('external_processing','contact')),
    retention_days INTEGER NOT NULL CHECK(retention_days > 0),
    contact_basis TEXT NOT NULL DEFAULT '',
    approved_by UUID NOT NULL REFERENCES users(id),
    approved_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at TIMESTAMPTZ NOT NULL,
    revoked_at TIMESTAMPTZ,
    PRIMARY KEY(source_id, purpose)
);

-- Typed match decisions distinguish a definitive exclusion from data that has
-- not yet been resolved. The API only exposes eligible rows.
ALTER TABLE offer_match_results
    ADD COLUMN IF NOT EXISTS decision TEXT NOT NULL DEFAULT 'eligible'
        CHECK(decision IN ('eligible','excluded','unknown')),
    ADD COLUMN IF NOT EXISTS decision_reason TEXT NOT NULL DEFAULT '';
CREATE INDEX IF NOT EXISTS idx_match_decision ON offer_match_results(user_id, decision);

-- Quantity zero means "not stated" so a buyer minimum is held for review
-- instead of being satisfied by a fabricated single unit.
ALTER TABLE offers ALTER COLUMN quantity SET DEFAULT 0;
ALTER TABLE offers DROP CONSTRAINT IF EXISTS offer_valid_quantity;
ALTER TABLE offers ADD CONSTRAINT offer_valid_quantity CHECK(quantity>=0);
