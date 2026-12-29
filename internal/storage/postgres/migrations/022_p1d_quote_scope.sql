-- P1-D: seller/buyer quotes preserve the listing scope they were observed on,
-- an optional validity deadline, and the unit label the owner requested.
ALTER TABLE seller_quotes
    ADD COLUMN IF NOT EXISTS product_id UUID REFERENCES products(id) ON DELETE SET NULL,
    ADD COLUMN IF NOT EXISTS listing_revision TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS expires_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS unit TEXT NOT NULL DEFAULT '';
CREATE INDEX IF NOT EXISTS idx_seller_quotes_scope
    ON seller_quotes(conversation_id, listing_revision, created_at DESC);
