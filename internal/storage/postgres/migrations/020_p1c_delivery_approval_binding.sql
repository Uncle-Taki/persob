-- P1-C: exact owner approval and prompt content binding. Historical rows stay as
-- evidence; approvals created before this binding cannot authorize new effects.
ALTER TABLE action_approvals
    DROP CONSTRAINT IF EXISTS action_approvals_action_type_check,
    ADD COLUMN IF NOT EXISTS binding_version INT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS workspace_id UUID REFERENCES workspaces(id),
    ADD COLUMN IF NOT EXISTS action_purpose TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS telegram_account_id BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS peer_id BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS requirement_id UUID,
    ADD COLUMN IF NOT EXISTS requirement_version INT,
    ADD COLUMN IF NOT EXISTS offer_id UUID REFERENCES offers(id) ON DELETE SET NULL,
    ADD COLUMN IF NOT EXISTS listing_revision TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS quote_id UUID REFERENCES seller_quotes(id) ON DELETE SET NULL,
    ADD COLUMN IF NOT EXISTS quote_version INT,
    ADD COLUMN IF NOT EXISTS action_identity UUID,
    ADD COLUMN IF NOT EXISTS consumed_entity_type TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS consumed_entity_id UUID;

UPDATE action_approvals
SET status = 'revoked', revoked_at = COALESCE(revoked_at, NOW())
WHERE status IN ('pending', 'approved') AND binding_version = 0;

ALTER TABLE action_approvals
    ADD CONSTRAINT action_approvals_action_type_check
    CHECK(action_type IN ('contact','counter','disclosure','outcome','availability','purchase_commitment','commitment'));

CREATE UNIQUE INDEX IF NOT EXISTS uq_action_approval_identity
    ON action_approvals(action_identity) WHERE action_identity IS NOT NULL;

ALTER TABLE conversations
    ADD COLUMN IF NOT EXISTS approval_requirement_id UUID,
    ADD COLUMN IF NOT EXISTS approval_requirement_version INT,
    ADD COLUMN IF NOT EXISTS approval_action_digest TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS approval_action_id UUID REFERENCES action_approvals(id);

ALTER TABLE outbound_messages
    ADD COLUMN IF NOT EXISTS action_digest TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS content_digest TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS approval_id UUID REFERENCES action_approvals(id),
    ADD COLUMN IF NOT EXISTS recovery_count INT NOT NULL DEFAULT 0;

-- Work queued under an unbound approval cannot prove what the owner saw.
UPDATE outbound_messages
SET status = 'cancelled', cancel_reason = 'approval_binding_migrated',
    last_error = 'Fresh exact approval required'
WHERE status IN ('queued', 'failed') AND action_digest = '';
