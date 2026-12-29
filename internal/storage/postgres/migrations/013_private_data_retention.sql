-- Private seller answers are retained only for the source's approved contact
-- retention. Every receipt, claim and conversation copy carries its own expiry;
-- maintenance removes expired rows without waiting for the conversation to end.
-- Rows without a live contact grant have no surviving authority and expire
-- immediately rather than being kept indefinitely.

ALTER TABLE inbound_receipts ADD COLUMN IF NOT EXISTS expires_at TIMESTAMPTZ;
ALTER TABLE conversation_claims ADD COLUMN IF NOT EXISTS expires_at TIMESTAMPTZ;
ALTER TABLE conversations ADD COLUMN IF NOT EXISTS private_data_expires_at TIMESTAMPTZ;

UPDATE inbound_receipts r
SET expires_at = r.processed_at + make_interval(days => p.retention_days)
FROM conversations c
JOIN offers o ON o.id = c.offer_id
JOIN source_permissions p ON p.source_id = o.source_id AND p.purpose = 'contact'
WHERE r.conversation_id = c.id
  AND r.expires_at IS NULL
  AND p.revoked_at IS NULL AND p.expires_at > NOW()
  AND btrim(p.contact_basis) <> '';

UPDATE inbound_receipts SET expires_at = NOW() WHERE expires_at IS NULL;

UPDATE conversation_claims cl
SET expires_at = cl.observed_at + make_interval(days => p.retention_days)
FROM conversations c
JOIN offers o ON o.id = c.offer_id
JOIN source_permissions p ON p.source_id = o.source_id AND p.purpose = 'contact'
WHERE cl.conversation_id = c.id
  AND cl.expires_at IS NULL
  AND p.revoked_at IS NULL AND p.expires_at > NOW()
  AND btrim(p.contact_basis) <> '';

UPDATE conversation_claims SET expires_at = NOW() WHERE expires_at IS NULL;

UPDATE conversations c
SET private_data_expires_at = c.updated_at + make_interval(days => p.retention_days)
FROM offers o
JOIN source_permissions p ON p.source_id = o.source_id AND p.purpose = 'contact'
WHERE c.offer_id = o.id
  AND c.private_data_expires_at IS NULL
  AND p.revoked_at IS NULL AND p.expires_at > NOW()
  AND btrim(p.contact_basis) <> ''
  AND EXISTS (SELECT 1 FROM inbound_receipts r WHERE r.conversation_id = c.id);

UPDATE conversations c
SET private_data_expires_at = NOW()
WHERE c.private_data_expires_at IS NULL
  AND EXISTS (SELECT 1 FROM inbound_receipts r WHERE r.conversation_id = c.id);

CREATE INDEX IF NOT EXISTS idx_inbound_receipts_expiry ON inbound_receipts(expires_at);
CREATE INDEX IF NOT EXISTS idx_conversation_claims_expiry ON conversation_claims(expires_at);
CREATE INDEX IF NOT EXISTS idx_conversations_private_expiry ON conversations(private_data_expires_at);
