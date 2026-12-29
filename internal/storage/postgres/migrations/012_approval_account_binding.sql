-- Bind every approval to the authenticated Telegram account and peer that may
-- execute it, and snapshot the exact pricing terms the approver saw. Dispatch
-- and guarded reply intake compare these values; they are never inferred from
-- the gateway or current rows at effect time.

ALTER TABLE conversations
    ADD COLUMN IF NOT EXISTS approval_telegram_account_id BIGINT,
    ADD COLUMN IF NOT EXISTS approval_peer_id BIGINT,
    ADD COLUMN IF NOT EXISTS approval_price_amount BIGINT,
    ADD COLUMN IF NOT EXISTS approval_price_currency TEXT,
    ADD COLUMN IF NOT EXISTS approval_price_basis TEXT,
    ADD COLUMN IF NOT EXISTS approval_pack_size INTEGER,
    ADD COLUMN IF NOT EXISTS approval_quantity INTEGER;

-- An approval created before exact account binding cannot name its executor.
-- Keep the record and its sent history, but require a fresh approval. This also
-- catches approvals written by an intermediate build where 010 ran but the
-- account was still assigned at dispatch.
UPDATE conversations
SET approval_legacy = true,
    approval_expires_at = NULL
WHERE approved_at IS NOT NULL
  AND (approval_telegram_account_id IS NULL OR approval_telegram_account_id <= 0
       OR approval_peer_id IS NULL OR approval_peer_id <> seller_id);

-- Cancel queued work that a legacy approval can no longer authorize. Rows are
-- retained as evidence; sent history is deliberately untouched so replies and
-- delivery audits keep their original, unbound identity.
UPDATE outbound_messages m
SET status = 'cancelled',
    cancel_reason = 'legacy_approval',
    last_error = 'Fresh approval required'
FROM conversations c
WHERE m.conversation_id = c.id
  AND c.approval_legacy
  AND c.approved_at IS NOT NULL
  AND m.status IN ('queued', 'failed');

-- A listing that does not state a currency is an ambiguity for policy review,
-- not a Toman price. Keep historical rows as recorded, but stop manufacturing
-- a currency for new offers. The policy treats unknown/blank as DecisionUnknown
-- and never routes it to a supervised price question.
ALTER TABLE offers ALTER COLUMN price_currency SET DEFAULT 'unknown';
ALTER TABLE offers DROP CONSTRAINT IF EXISTS offer_valid_currency;
ALTER TABLE offers ADD CONSTRAINT offer_valid_currency
    CHECK(price_currency IN ('IRR_RIAL','IRR_TOMAN','unknown','')) NOT VALID;
