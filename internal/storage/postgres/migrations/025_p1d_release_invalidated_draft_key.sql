-- P1-D: invalidated conversations release the live draft slot after source revocation.
UPDATE conversations SET draft_key=NULL
WHERE draft_key IS NOT NULL AND invalidated_at IS NOT NULL;
