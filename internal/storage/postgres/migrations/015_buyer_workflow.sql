-- Owner-authored requirements are versioned. A preview never activates a
-- purchasing interest; only an explicit confirmation of one immutable version
-- creates or replaces the owner's requirement. Exactly one version can be
-- confirmed at a time.
CREATE TABLE IF NOT EXISTS owner_requirements (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    owner_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    status TEXT NOT NULL DEFAULT 'draft'
        CHECK(status IN ('draft','confirmed','abandoned')),
    current_version INT NOT NULL DEFAULT 1,
    confirmed_version INT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_owner_requirements_owner
    ON owner_requirements(owner_id, updated_at DESC);

CREATE TABLE IF NOT EXISTS owner_requirement_versions (
    requirement_id UUID NOT NULL REFERENCES owner_requirements(id) ON DELETE CASCADE,
    version INT NOT NULL CHECK(version > 0),
    raw_text TEXT NOT NULL,
    product_id UUID REFERENCES products(id),
    product_candidates JSONB NOT NULL DEFAULT '[]'::jsonb,
    quantity INT,
    unit TEXT NOT NULL DEFAULT '',
    location TEXT NOT NULL DEFAULT '',
    deadline DATE,
    max_price_amount BIGINT,
    max_price_currency TEXT NOT NULL DEFAULT '',
    required_attributes JSONB NOT NULL DEFAULT '{}'::jsonb,
    clarifications JSONB NOT NULL DEFAULT '[]'::jsonb,
    digest TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'draft'
        CHECK(status IN ('draft','confirmed','superseded')),
    activated_interest_id UUID REFERENCES interests(id),
    activated_interest_version BIGINT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    confirmed_at TIMESTAMPTZ,
    PRIMARY KEY(requirement_id, version)
);
-- A request has at most one confirmed version. Confirmation supersedes the old
-- row before activating the new one in the same transaction.
CREATE UNIQUE INDEX IF NOT EXISTS uq_owner_requirement_confirmed
    ON owner_requirement_versions(requirement_id) WHERE status='confirmed';

-- The owner inbox is presentation only. Shortlist evidence lives in its own
-- immutable run row.
CREATE TABLE IF NOT EXISTS owner_inbox (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    owner_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    kind TEXT NOT NULL,
    subject TEXT NOT NULL DEFAULT '',
    body TEXT NOT NULL DEFAULT '',
    requirement_id UUID REFERENCES owner_requirements(id) ON DELETE SET NULL,
    read_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_owner_inbox_unread
    ON owner_inbox(owner_id, created_at DESC) WHERE read_at IS NULL;

CREATE TABLE IF NOT EXISTS shortlist_runs (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    owner_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    requirement_id UUID NOT NULL REFERENCES owner_requirements(id) ON DELETE CASCADE,
    requirement_version INT NOT NULL,
    cohort_key TEXT NOT NULL DEFAULT '',
    sample_size INT NOT NULL DEFAULT 0,
    abstained BOOLEAN NOT NULL DEFAULT false,
    reason TEXT NOT NULL DEFAULT '',
    uncertainty TEXT NOT NULL DEFAULT '',
    items JSONB NOT NULL DEFAULT '[]'::jsonb,
    alternatives JSONB NOT NULL DEFAULT '[]'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_shortlist_runs_requirement
    ON shortlist_runs(requirement_id, created_at DESC);

-- Seller statements are scoped evidence for one owner/offer/conversation. They
-- never overwrite the shared offer or price history. A verified value exists
-- only after a human reviewer approves it, and expired evidence is ignored.
CREATE TABLE IF NOT EXISTS seller_claims (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    conversation_id UUID NOT NULL REFERENCES conversations(id) ON DELETE CASCADE,
    owner_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    offer_id UUID NOT NULL REFERENCES offers(id) ON DELETE CASCADE,
    seller_id BIGINT NOT NULL,
    telegram_account_id BIGINT NOT NULL DEFAULT 0,
    source_message_id TEXT NOT NULL,
    field TEXT NOT NULL CHECK(field IN ('availability','price','quantity','pack_size','condition','location','other')),
    value_text TEXT NOT NULL,
    value_amount BIGINT,
    currency TEXT NOT NULL DEFAULT '',
    provenance TEXT NOT NULL CHECK(provenance IN ('seller_message','owner_note','system')),
    evidence_message_id TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'pending'
        CHECK(status IN ('pending','approved','rejected','superseded')),
    conflict BOOLEAN NOT NULL DEFAULT false,
    expires_at TIMESTAMPTZ,
    reviewed_by UUID REFERENCES users(id),
    reviewed_at TIMESTAMPTZ,
    review_note TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_seller_claims_scope
    ON seller_claims(owner_id, conversation_id, field, created_at DESC);
CREATE UNIQUE INDEX IF NOT EXISTS uq_seller_claim_evidence
    ON seller_claims(conversation_id, field, evidence_message_id)
    WHERE evidence_message_id<>'';

-- One-use approvals bind the exact reviewed bytes. Only these non-payment
-- actions are representable; a binding commitment never enters the system.
CREATE TABLE IF NOT EXISTS action_approvals (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    owner_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    action_type TEXT NOT NULL
        CHECK(action_type IN ('contact','counter','disclosure','outcome','availability')),
    conversation_id UUID REFERENCES conversations(id) ON DELETE CASCADE,
    action_digest TEXT NOT NULL,
    terms JSONB NOT NULL DEFAULT '{}'::jsonb,
    status TEXT NOT NULL DEFAULT 'pending'
        CHECK(status IN ('pending','approved','used','revoked','expired')),
    expires_at TIMESTAMPTZ NOT NULL,
    approved_by UUID REFERENCES users(id),
    approved_at TIMESTAMPTZ,
    used_at TIMESTAMPTZ,
    revoked_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_action_approvals_owner
    ON action_approvals(owner_id, status, expires_at);

-- A central halt is checked by approval consumption. Insert wins over any
-- concurrent consumption because consumption locks this row FOR SHARE.
CREATE TABLE IF NOT EXISTS system_controls (
    name TEXT PRIMARY KEY,
    enabled BOOLEAN NOT NULL DEFAULT false,
    reason TEXT NOT NULL DEFAULT '',
    updated_by UUID REFERENCES users(id),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
INSERT INTO system_controls(name,enabled,reason)
VALUES('outreach_halt',false,'') ON CONFLICT(name) DO NOTHING;

-- Seller quotes are private, versioned and nonbinding. A counter records the
-- reviewed owner response; a round cap prevents open-ended negotiation.
CREATE TABLE IF NOT EXISTS seller_quotes (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    conversation_id UUID NOT NULL REFERENCES conversations(id) ON DELETE CASCADE,
    owner_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    seller_id BIGINT NOT NULL,
    version INT NOT NULL CHECK(version > 0),
    round INT NOT NULL DEFAULT 1 CHECK(round > 0),
    max_rounds INT NOT NULL DEFAULT 2 CHECK(max_rounds BETWEEN 1 AND 5),
    direction TEXT NOT NULL CHECK(direction IN ('seller','buyer')),
    price_amount BIGINT NOT NULL CHECK(price_amount >= 0),
    price_currency TEXT NOT NULL,
    price_basis TEXT NOT NULL DEFAULT 'unit',
    pack_size INT,
    quantity INT,
    status TEXT NOT NULL DEFAULT 'pending'
        CHECK(status IN ('pending','countered','accepted','declined','superseded')),
    nonbinding BOOLEAN NOT NULL DEFAULT true CHECK(nonbinding),
    created_by UUID REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(conversation_id, version)
);
CREATE INDEX IF NOT EXISTS idx_seller_quotes_conversation
    ON seller_quotes(conversation_id, version DESC);

-- Exactly one owner-reported result per conversation. A completed intake is
-- not a purchase; the outcome row is the only purchase evidence.
CREATE TABLE IF NOT EXISTS conversation_outcomes (
    conversation_id UUID PRIMARY KEY REFERENCES conversations(id) ON DELETE CASCADE,
    owner_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    offer_id UUID REFERENCES offers(id) ON DELETE SET NULL,
    product_id UUID REFERENCES products(id) ON DELETE SET NULL,
    seller_id BIGINT NOT NULL,
    outcome TEXT NOT NULL CHECK(outcome IN ('bought','declined','abandoned')),
    notes TEXT NOT NULL DEFAULT '',
    reported_by UUID NOT NULL REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE UNIQUE INDEX IF NOT EXISTS uq_bought_per_owner_product
    ON conversation_outcomes(owner_id, product_id)
    WHERE outcome='bought' AND product_id IS NOT NULL;
