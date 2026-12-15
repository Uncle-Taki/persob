CREATE TABLE source_crawls (
 id UUID PRIMARY KEY,
 workspace_id UUID NOT NULL REFERENCES workspaces(id),
 source_id UUID NOT NULL,
 requested_by UUID NOT NULL REFERENCES users(id),
 start_at TIMESTAMPTZ NOT NULL,
 end_at TIMESTAMPTZ NOT NULL CHECK(end_at >= start_at),
 status TEXT NOT NULL CHECK(status IN ('queued','running','paused','waiting','failed','completed','cancelled')),
 offset_id INTEGER NOT NULL DEFAULT 0 CHECK(offset_id >= 0),
 scanned BIGINT NOT NULL DEFAULT 0 CHECK(scanned >= 0),
 new_count BIGINT NOT NULL DEFAULT 0 CHECK(new_count >= 0),
 updated_count BIGINT NOT NULL DEFAULT 0 CHECK(updated_count >= 0),
 skipped_count BIGINT NOT NULL DEFAULT 0 CHECK(skipped_count >= 0),
 oldest_at TIMESTAMPTZ,
 attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts >= 0),
 available_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
 created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
 updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
 last_error TEXT NOT NULL DEFAULT '',
 claim_token UUID,
 lease_until TIMESTAMPTZ,
 FOREIGN KEY(workspace_id,source_id) REFERENCES telegram_sources(workspace_id,id),
 CHECK((status='running') = (claim_token IS NOT NULL AND lease_until IS NOT NULL))
);
CREATE UNIQUE INDEX source_crawls_one_unfinished ON source_crawls(source_id)
 WHERE status IN ('queued','running','paused','waiting');
CREATE INDEX source_crawls_schedule ON source_crawls(available_at,updated_at)
 WHERE status IN ('queued','running','waiting');
CREATE INDEX source_crawls_latest ON source_crawls(workspace_id,source_id,created_at DESC);
