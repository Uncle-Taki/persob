-- P1-D: terminal conversations release the single live draft slot so the
-- owner can start a new availability request after a later listing revision.
UPDATE conversations SET draft_key=NULL
WHERE draft_key IS NOT NULL AND state IN ('COMPLETED','DECLINED','OPTED_OUT','CLOSED','CANCELLED');
