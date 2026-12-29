-- P1-D: requirement versions preserve an explicit price basis instead of
-- assuming every cap is per unit.
ALTER TABLE owner_requirement_versions
    ADD COLUMN IF NOT EXISTS price_basis TEXT NOT NULL DEFAULT '';
