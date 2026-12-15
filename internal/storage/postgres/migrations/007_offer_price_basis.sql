-- Explicit per-offer price basis and package unit support.
ALTER TABLE offers ADD COLUMN IF NOT EXISTS price_basis TEXT NOT NULL DEFAULT 'unknown';
ALTER TABLE offers ADD COLUMN IF NOT EXISTS pack_size INTEGER;

-- Backfill from product catalog packaging when known
UPDATE offers o
SET price_basis = CASE
    WHEN o.price_raw ILIKE '%کارتن%' THEN 'carton'
    WHEN o.price_raw ILIKE '%جعبه%' THEN 'box'
    WHEN o.price_raw ILIKE '%بسته%' THEN 'pack'
    WHEN p.unit ILIKE '%جعبه%' THEN 'box'
    WHEN p.unit ILIKE '%بسته%' THEN 'pack'
    WHEN p.unit ILIKE '%کارتن%' THEN 'carton'
    WHEN p.unit ILIKE '%بطری%' OR p.unit ILIKE '%دستگاه%' THEN 'unit'
    ELSE 'unknown'
END,
pack_size = COALESCE(o.pack_size, p.pack_size)
FROM products p
WHERE p.id = o.product_id AND o.price_basis = 'unknown';
