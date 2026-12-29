-- P1-F: preserve the confirmed buyer price cap basis on activated interests.
-- Empty means a legacy/unspecified per-unit cap; explicit pack limits are never
-- silently downgraded to per-unit caps.
ALTER TABLE interests
    ADD COLUMN IF NOT EXISTS price_basis TEXT NOT NULL DEFAULT '';
