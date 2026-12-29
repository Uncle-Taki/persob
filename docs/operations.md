# Operations and verification

## Release model

One workspace and one Telegram account, with session-authenticated super_admin/admin/buyer accounts. See [identity and upgrade](identity.md) before moving an existing installation to migration 004. Shared-source buyer access remains disabled until step 3; the catalog remains electronics until the healthcare slice. Historical offers/conversations keep their configured operator ownership. Take backups before upgrading.

The parent `compose.yaml` is the deployment entry point. `compose.demo.yaml` adds sample first-boot data to a separate `perso-demo` project. Never attach that override to production volumes.

## Database migrations

Migrations are embedded from `internal/storage/postgres/migrations/*.sql`, sorted, serialized by advisory transaction lock, and recorded in `schema_migrations` with SHA-256 checksums. Existing 001/002 schema installations are adopted without deleting rows. Do not edit migration files after deployment; add a new numbered file. The parent runs the dedicated migration role. Direct CLI starts also verify the migration ledger.

Only the explicit `migrate` job applies migrations. `api`, `worker`, `collector`, `gateway`, `all`, `reconcile`, and `replay-dead` perform a read-only exact-set/checksum compatibility check before work and fail closed for missing, incomplete, mismatched, or unknown/ahead ledger entries. They never repair the ledger. The worker requires the explicitly prepared Redis consumer group; run `queue-prepare` after Redis state is lost.

Runtime PostgreSQL uses `perso_app`; `perso` is the owner/migration role. Runtime has DML, sequence use, and required function execution, but no schema/database creation, temp tables, role membership/escalation, or migration-ledger writes. MongoDB runtime uses `perso_app`; `perso_prep` is limited to `mongo-prepare`, independent `maintenance`, and reviewed retention commands. Runtime privileges are scoped to the seven application collections; it cannot create arbitrary collections or indexes. MongoDB permits `insert` on a named collection to implicitly create that collection if absent, so this is not an absolute collection-creation denial for those seven names. Existing installations run `scripts/provision-roles.py --project <name> --env-file <private-env>` once, then `migrate`, `mongo-prepare`, and `queue-prepare` before starting runtime services. The transition overwrites prior runtime grants and removes role memberships; it does not edit application rows.

The `maintenance` service runs the existing bounded cleanup tasks independently of Telegram authorization/session state, Redis, and external LLM settings. It runs once immediately, then on `MAINTENANCE_INTERVAL_SECONDS`; each task has `MAINTENANCE_TASK_TIMEOUT_SECONDS`. A PostgreSQL advisory try-lock prevents overlapping passes. Logs report per-task results, failures, cancellation, timeout, and overlap; a one-shot `maintenance` command prints JSON and exits nonzero on a failed or cancelled pass.

P1-L6 local acceptance preserves and reuses the P1-L5 one-shot Compose `maintenance` evidence (same backend runtime ID), which ran against disposable stores with runtime PostgreSQL and Mongo preparation credentials while the Telegram gateway and worker were absent. It removed one expired receipt, claim and private conversation copy; retired one expired offer; requeued one provably unsent claim; marked an ambiguous delivery uncertain; and preserved within-window private data and queued work. P1-L6 reran the full tagged audit suite and the 16-case browser workflow on the final frontend image with restricted roles and no gateway/worker; permanent audit tests cover overlap, cancellation, timeout, partial failure and scheduler recovery. Full evidence is in `../../artifacts/acceptance/p1l5/maintenance/` (preserved) and `../../artifacts/acceptance/p1l6/B27-QUALIFICATION-MATRIX.md`.

### Pre-separation upgrade and recovery rehearsal

P1-L5 exercised the exact content-addressed P1-J backend image (sha256:ff26afb9dbde12a79588dc66e58eb44f4fe5c6e3c60e797c19149df268021707, command all) in a uniquely named synthetic project using the legacy broad PostgreSQL role and Mongo readWrite application role. Before transition, a synthetic custom-format PostgreSQL backup was restored into a separate database and retained one seeded product and offer each. Role provisioning then ran, explicit migrate, mongo-prepare and queue-prepare completed, and the current api process started with perso_app. Repeated provisioning and a current API restart retained both primary rows and returned store readiness. The backup was deleted after verification; its checksum and byte count are recorded under artifacts/acceptance/p1l5/upgrade/. The legacy binary does not enforce the later conservative schema verifier; release/preflight orchestration and explicit matching-generation migration govern that transition. See ../../artifacts/acceptance/p1l5/upgrade/ for role, migration, readiness and retained-data evidence; P1-L6 preserves this exact backend runtime evidence and requalifies the final frontend/runtime browser path under restricted roles. Never run this sequence against production or a shared project.


Migration 003 preserves existing single-item rows and their original message IDs. It adds stable item identities, revisions, ownership, outbound/inbound records and a separate history cursor. Duplicate historical conversation records are preserved; only the earliest retains their draft deduplication key. Duplicate match links are collapsed before adding uniqueness. Old price history is retained; new writes deduplicate by revision. Back up before this migration. Items previously overwritten by the old one-offer-per-message schema require reprocessing retained raw messages; they cannot be reconstructed from the old offer row alone.

Price comparisons use integer Toman, truncating Rial remainders toward zero. Original price units remain on offers/history. Product expiry (`expiration_date`), listing validity (`listing_expires_at`) and warranty end (`warranty_until`) are distinct fields. Active APIs exclude expired product/listing validity. Full-population ranking currently runs in the Go API before pagination; benchmark and move it to a maintained scoring projection before a high-volume rollout.

## Disposable acceptance tests

From the parent, start only isolated test services:

```sh
docker compose -p perso-audit -f compose.test.yaml up -d
cd persob
PERSO_AUDIT_DATABASE_URL='postgres://postgres@127.0.0.1:55439/perso_audit?sslmode=disable' \
PERSO_AUDIT_REDIS_ADDR='127.0.0.1:56389' \
PERSO_AUDIT_MONGO_URI='mongodb://127.0.0.1:57039' \
go test -tags=audit -count=1 -v ./internal/audit ./internal/telegram
```

The tests guard endpoint identities and use disposable schemas/databases/stream names. Do not point them at production. CI runs the same suites. The domain expectation was updated deliberately: an unsupported healthcare product must not silently create an electronics offer. This does not remove the price, idempotency, ranking, queue or source-status acceptance checks.

## Account lifecycle

Only the gateway owns the encrypted session and its file lock. Stop it before interactive `login-qr` or `login`. The login commands never create a new Telegram account. Use an existing account and your own app credentials.

Interactive authorization commands:
- `perso login-qr`: Renders a high-contrast terminal QR code for scanning via official Telegram app (**Settings → Devices → Link Desktop Device**). Manages token expiration/renewal automatically without polling or duplicate requests, prompts for two-step verification (2FA) password using hidden terminal input when enabled, and verifies normalized account phone numbers against `TELEGRAM_PHONE_NUMBER` (rolling back the session safely on mismatch to protect the gateway from using the wrong account).
- `perso login`: Authorizes via phone number and app/SMS delivery code, prompting for code delivery and optional 2FA password at the terminal. Delivery diagnostics report the Telegram-selected delivery method.

Password input is hidden for both methods. Stop `telegram-gateway` first to release `perso_session.dat.lock`; running login while the gateway is active will fail with an exclusive lock conflict.

The API calls the authenticated internal gateway for source resolution. Private invite links are checked without auto-joining. A newly unauthorized session shows a gateway status requiring authorization; re-run login. Source callbacks cache verified user access hashes for outbound peer resolution. Broadcast channel IDs never become personal sellers.

History scans run every 30 seconds. `last_message_id` is the greatest observed message; `history_message_id` only advances after a successful bounded scan. Initial history is intentionally bounded. If a recovery gap exceeds `TELEGRAM_BACKFILL_LIMIT`, the history cursor remains unchanged and logs report the gap. Increase the limit deliberately (maximum 1000), or use the Sources history crawl for a date-bounded Telegram import. `go run ./cmd/reextract` instead scans **already retained raw messages** in stable `(received_at, chat_id, message_id)` order, writes a private keyset checkpoint after each successful page, and requires `--enqueue` plus a checkpoint before publishing to the normal Redis stream. It never fetches missing Telegram history. Edits within the scanned overlap and channel deletions update derived offers. Discussion replies are linked to channel posts only when a verified forwarded root or stored mapping establishes that relationship.

### Date-based source history

Administrators can choose **Crawl history** on an existing active, history-readable source. Gregorian `start_date` means midnight in `Asia/Tehran`; the API captures the upper boundary when accepting the request. The gateway owning the existing session collects one page (up to 100 messages) per claim, with an independent cursor and no automatic-backfill total limit. Only the exact registered peer is imported; linked discussions require their own source. Original publication dates determine inclusion, and Telegram account permissions determine how far back history is accessible. Completion means collection is stored/queued; offer processing can continue afterward.

`source_crawls` retains the range, last complete page, counters and scheduling state. Unfinished jobs, including paused jobs, are unique per source. Pause/Resume/Cancel/Retry are persisted controls; Retry keeps the original range and cursor. A source pause also pauses its crawl, and a source resume does not restart it. Source removal cancels unfinished work while preserving collected data. A restarted gateway reclaims abandoned work after its two-minute lease expires. Interrupted pages may be reread: unchanged/stale raw messages do not reset processing or dispatch markers. Counts describe completed page observations; messages stored during an interrupted page can count as skipped when that page is retried.

History requests share an account-level FloodWait cooldown with automatic recovery. FloodWait persists a scheduled wait; other transient failures use five-second exponential backoff, up to five consecutive attempts. Successful pages reset that budget. Permanent Telegram access errors become failed jobs for explicit Retry after correcting access. An RPC has a 30-second deadline and each page a 90-second deadline. Logs contain job/service failures without storing Telegram error payloads in public job errors. Monitor waiting/failed jobs and queue processing separately.

Upgrade with migration `008_source_crawls.sql` before deploying the compatible API, gateway and worker, then deploy the frontend. The migration adds an empty table and its indexes; it performs no historical rewrite. Its composite source foreign key briefly locks the referenced source table; use the existing serialized migration workflow. Rollback can retain the table and resume old images; stop explicit collection before rollback. The current gateway mock returns empty remote history, so a completed mock crawl does not verify real account access or remote history coverage.

## Queue and outbound diagnosis

Redis pending entries are reclaimed after idle leases; active handlers renew their leases. Each worker process uses unique consumer IDs and bounded concurrency. After repeated failure, an event is atomically moved to `<stream>:dead` and acknowledged on the original group. Dead letters are minimal tombstones (`chat_id`, `msg_id`, `revision_at`) rather than copies of the message body, so retention and privacy rules still apply to the raw store. A malformed payload is retained there. Default stream retention is unbounded to avoid dropping unprocessed work; monitor disk usage and archive/trim only entries below every consumer group's acknowledged boundary.

Mongo `dispatch_pending`/`dispatch_hash` markers close the raw-write/Redis-publish gap. Every 30 seconds the worker reconciles raw revisions older than two minutes: it compares the Mongo revision with the committed PostgreSQL `source_message_revisions` watermark and the Redis stream entry state, republishes only when both are behind and the dispatch generation still matches, and records `raw.reconciled` in the audit log. A revision whose stream entry is queued but not yet delivered, or still pending, is deferred. Repeated failures are exhausted after bounded attempts, audited as `raw.reconcile_exhausted`, and exposed for explicit operator replay. Two operator commands run one bounded pass and exit:

```sh
perso reconcile      # scan/reconcile up to 100 aged raw revisions
perso replay-dead    # replay up to 100 exhausted dead letters through the producer
```

Both write audit rows under actor `system:reconciler`; replay is refused for rows that are not exhausted. Never clear the pending list to mask failures. Redelivery is safe for PostgreSQL effects. Worker keys under `perso:telegram:messages:workers:*` expire after 15 seconds when heartbeats stop. Monitor reconciliation counts, pending count/age, dead-letter growth, Redis disk use, gateway authorization and structured error/request logs. API request logs include status and request ID. `/ready` covers dependency connectivity; gateway status is separately exposed under the authenticated `/api/v1/telegram/status` endpoint.

Outbound commands are committed with conversation state. The gateway rechecks approval, state, opt-out and active interest before sending. A stable Telegram `random_id` is reused on retry. It does not promise exactly-once external delivery after ambiguous failures. Failed attempts remain visible; the default maximum is three, with 60-second delay. The queue records API acceptance, not read receipts. Live sends were not executed during implementation validation.

## Operator health monitoring and response

`scripts/monitor.py` is a read-only snapshot command. It uses the restricted machine credential only for aggregate `/api/v1/operations/status` and `/ready` reads; it does not call buyer, seller, marketplace, source-history or session endpoints, and its output contains aggregate counters and health flags only (no credentials, tokens, message bodies or raw dead-letter payloads). Run it on the deployment host with the private `--env-file`; keep the JSON/exit status in your existing monitoring system.

```sh
python3 scripts/monitor.py \
  --project perso --env-file .env --url https://your-hostname.example \
  --backup-manifest backups/latest/manifest.json
```

Exit status `0` means healthy (`alerts: []`); `1` means an attention alert with the triggering keys in `alerts`; `2` means inspection failed (`status: "unavailable"`, `alerts: ["monitor_collection_failed"]`, plus `failed_check` and `reason`). A collection failure is not a healthy snapshot and must be alerted separately. Defaults are initial operating defaults, not measured service-level guarantees: `--max-pending 1000`, `--max-pending-seconds 300`, `--max-disk-percent 80`, `--max-backup-hours 26`, `--max-worker-heartbeat-seconds 30`. Without `--backup-manifest`, `backup_recent` is an alert.

Scheduling example (documentation only; nothing is installed and no notifications are sent by this repository):

```cron
# Run every five minutes as the deployment user; route the nonzero exit to your alerting system.
*/5 * * * * cd /srv/persop && /usr/bin/python3 scripts/monitor.py --project perso --env-file .env --url https://your-hostname.example --backup-manifest /srv/persop/backups/latest/manifest.json >/var/log/persop/monitor.json 2>&1
```

Use a scheduler you already operate, keep `.env`, logs and backup manifests access-restricted, review snapshots at least daily during a pilot, and alert on both exit 1 and exit 2. P1-J qualified this command with disposable synthetic failure/recovery drills; that is not a production SLA test or proof of external notification delivery.

| Alert / failure | Meaning | Operator response |
| --- | --- | --- |
| `api_ready=false` or `failed_check=api_ready` | API readiness failed (dependency connectivity/HTTP failure). | Check `docker compose ps` and API logs; inspect `/ready`, PostgreSQL/MongoDB/Redis health, credentials and network. Restore the dependency and verify exit 0. |
| `gateway_connected=false` | Gateway reports disconnected or authorization required. | Inspect `telegram-gateway` logs and authorized account state; do not run two copies of a session. Reconnect/authorize through the existing operator procedure and verify `/api/v1/operations/status` plus browser access. |
| `queue_group_present=false` | Stream or consumer group is absent (for example after Redis restart with a new data directory). | Run the explicit `queue-prepare` job, then start `message-worker`; worker startup verifies the group and fails before work if it is missing. Verify worker heartbeats and group presence, and investigate lost Redis data before processing new work. |
| `worker_present=false` or `worker_stale_heartbeats > 0` | No fresh heartbeat key (15-second TTL) or a stale/malformed heartbeat exists. | Inspect `message-worker` status/logs and Redis connectivity; restart/scale the worker and verify fresh heartbeats and the group. A stale key alone is reported as stale and not present; do not delete queue entries to hide it. |
| `pending_count`, `oldest_pending_seconds` | Pending queue work/age exceeds threshold. | Restore worker capacity, inspect retries/leases and logs; check whether a poison event is blocking progress. Never clear the pending list or trim entries at or above any consumer group's acknowledged boundary. |
| `dead_letters` or `outbox_failures` / `outbox_oldest_seconds` | Dead-letter tombstones exist, or failed/stuck outbound rows exist. | Inspect minimal tombstone/outbox metadata and audit/reconciliation state; correct the cause, then use explicit `perso replay-dead` only for exhausted items or the documented outbound retry path. Never mass-retry blindly. |
| `uncertain_deliveries` | Outbound rows are in `uncertain` state after ambiguous delivery. | Under decision 1A, stop new sends and communicate clearly; do not auto-resend uncertain deliveries. Inspect recorded attempt metadata and resolve explicitly with operator review. |
| `source_gaps` / `oldest_source_gap_seconds` | Sources have `reconciliation_required_at` set (a history gap awaits reconciliation). | Run/monitor the documented source reconciliation workflow and inspect source/job state; clear the marker only after verified reconciliation. Do not suppress gaps with manual database edits. |
| `backup_recent=false` | Missing manifest argument, missing/stale manifest, age beyond threshold, or mismatched project. | Create/verify a fresh backup and manifest with the documented backup procedure, rotate into place and verify exit 0. Never fabricate a manifest; a missing manifest file is an unavailable collection failure (`backup_manifest`/`missing_file`). |
| `redis_disk_percent` | Redis `/data` exceeds disk threshold. | Free disk or grow the volume; inspect stream/dead-letter growth. Trim/archive only stream entries below every group's acknowledged boundary, and remember Redis data is separate from Mongo/PostgreSQL/backup retention. |
| `failed_check=api_operations_status` | API unreachable/timeout or returned an invalid response. | Start/restart `backend-api`, check network/URL and machine credential rotation/config; interpret `reason` (`api_unreachable`, `api_timeout`, `http_401`, `http_500`, etc.). |
| `failed_check` = `queue_streams`, `worker_heartbeats`, `redis_disk`, `outbox_metrics`, `source_gap_metrics`, `backup_manifest` | Collection phase failed (command timeout/failure, invalid JSON/field/value, missing file, database error). | Use `reason` and component logs to fix the failed dependency/configuration; never treat exit 2 as healthy or silently skip the check. Restore and repeat until exit 0 before resuming normal monitoring. |

## Retention and external models

Mongo retention is controlled by `RETENTION_DAYS` and the `expires_at` TTL field on six collections: `telegram_messages`, `extracted_messages`, `llm_extractions`, `conversation_messages`, `conversation_events` and `telegram_updates`.

- **`RETENTION_DAYS=0` (default) preserves stored data.** On process startup it drops retention TTL indexes before removing any stored `expires_at` field, so previously configured or restored expiry metadata cannot delete data under the disabled policy. Changing a running positive policy to zero takes effect when the application processes restart; records already deleted by the old policy cannot be reconstructed. Redis streams/dead letters, PostgreSQL private-data/audit cleanup, session files, and backups/archives are separate stores and are not cleared by this Mongo cleanup.
- **A positive value enables expiry.** Writers stamp a deadline from the record timestamp using the window in force when they write it. Startup only verifies prepared state and sets the local writer window. The independent maintenance service ensures the `retention_expiry` TTL index, backfills eligible documents that have no deadline, and removes stale deadlines from recovery-needed raw revisions. Existing older records can therefore expire soon after enabling this setting.
- **Raw work is protected.** `processing_status` values `pending`, `processing` and `failed`, `dispatch_pending=true`, and `reconcile_exhausted=true` revisions never receive a TTL deadline. `failed` and exhausted revisions remain available for reconciliation or explicit operator replay; completed `processed`/`ignored` history receives a deadline.
- **Positive interval changes are prospective for already assigned deadlines.** Increasing or decreasing `RETENTION_DAYS` takes effect for new or updated writes and for eligible records without a deadline. Existing eligible `expires_at` values are not rewritten by startup/maintenance configuration; use the reviewed apply path below if existing deadlines must be recomputed.
- **Preview and reviewed apply.** `retention-preview` is non-mutating and reports affected collections, counts, TTL indexes and `apply_command`. `retention-apply --confirm-days=N` recomputes eligible records to the configured `RETENTION_DAYS=N` (including existing deadlines), clears any stale deadlines on protected raw revisions, and ensures the TTL index. Preview reports `would_expire_at_or_before_now` when recomputation makes old records immediately TTL-eligible. For `N=0`, apply drops retention TTL indexes and removes all stored expiry metadata without deleting records. The confirmation value must match the configured `RETENTION_DAYS`. Review preview output before applying; do not apply against real data without operator review.

```sh
docker compose exec backend-api /app/perso retention-preview
docker compose exec backend-api /app/perso retention-apply --confirm-days=7
```

- **TTL deletion is asynchronous.** MongoDB's TTL monitor deletes eligible documents after their deadline; this is not an immediate or guaranteed deletion service.
- **PostgreSQL cleanup is separate.** The independent maintenance service purges expired private contact data according to each source's approved retention, retires expired offers, recovers abandoned dispatch claims to an audited/uncertain state without resend, and, with a positive window, deletes terminal conversation history/audit logs older than the window. Canonical catalog and price aggregates are not automatically deleted.
- **Redis stream and dead letters have separate retention.** The stream is unbounded by default to avoid dropping unprocessed work; trim/archive only below every consumer group's acknowledged boundary. Dead letters in `<stream>:dead` are minimal tombstones, not raw message bodies. Neither Mongo TTL nor PostgreSQL cleanup deletes Redis stream entries or dead letters; there is no coordinated erasure across stores.
- **Backup/archive retention is separate.** Backups, session archives and external copies follow the operator's backup retention and encryption policy. A restore into a deployment with `RETENTION_DAYS=0` (or any non-positive value treated as disabled) uses `mongorestore --noIndexRestore` so legacy TTL indexes from the archive are never created active. Immediately after the Mongo import, before sessions are unpacked and before services start, restore clears any legacy TTL index and `expires_at` metadata and recreates the application-required non-TTL/unique/query indexes. Old backup metadata therefore cannot delete restored records while PostgreSQL/session restore steps run, and restoring does not depend on changing shared-server TTL monitor settings. A positive target keeps the normal archive index/deadline restore for explicit `retention-preview`/`retention-apply` review. Restored records already deleted before the restore cannot be recovered, custom indexes not defined by the application are not recreated on a zero target because archive index restore is skipped, and no claim of coordinated erasure across all copies is made.

External LLM calls require both `LLM_ENABLED=true` and `external_llm_allowed=true` on the source's create request. Unknown/legacy sources cannot be sent externally. Request count is limited to 30/minute across workers, and inputs over 6000 characters skip enrichment. Raw provider prompts and responses follow retention policy. Configure permission only for sources whose data you are authorized to process. No model can grant consent, approve a conversation or override established deterministic money facts. For the local demo, set `LLM_PROVIDER=openai_compatible`, `LLM_BASE_URL=http://llm-mock:8091/v1`, and `LLM_MODEL=perso-healthcare-mock`; see [the step 5 mock contract](openai-mock.md). Keep `LLM_API_KEY` server-side.

## Backup and restore

Back up PostgreSQL, MongoDB and the encrypted Telegram session volume before upgrading. Keep the session encryption key separately in your secret store. Restrict backup file permissions, encrypt backups at rest and test restoration into an isolated project. Use the orchestrator so it quiesces maintenance, gateway, worker, API and migration/preparation jobs, and resumes only the services that it found running:

```sh
mkdir -m 700 backups
umask 077
python3 scripts/backup.py backup --project perso --env-file .env --directory backups/pre-upgrade
```

Verify the command exit code and manifest. Restore into a new, isolated project configured with the original session encryption key; the restore command rejects running application writers, migration/preparation jobs, nonempty targets, mismatched session keys, and same-project restores before writing. For a target `RETENTION_DAYS=0` (or non-positive), it restores Mongo with `--noIndexRestore`, immediately clears expiry metadata and recreates required application indexes before session extraction; with a positive target, normal archive restore preserves deadlines/indexes for explicit review. A failure during cleanup or another restore stage is reported as partial; discard that target rather than starting services on it. Run the explicit `migrate`, `mongo-prepare`, and `queue-prepare` jobs, then verify runtime `/ready` and authenticated reads before any authorized account check. Do not run a restored session concurrently with the original. The restore is quiescent at the application-process level. PostgreSQL dumps, Mongo archive, and session archive are exported sequentially; MongoDB TTL deletion is database-native and can run during export. This procedure does not claim a cross-store atomic snapshot or pause the TTL monitor.

## Production gate

Run unit/race/vet/build, disposable acceptance tests, API generation consistency, frontend typecheck/build/browser tests and image/dependency scans. Run the ranking benchmark and retain its output with the release evidence. Use `scripts/container-rehearsal.py` plus the queue reclaim/dead-letter tests for recovery evidence, and run `cmd/reextract` in dry-run mode before any bounded replay. Check fresh install and upgrade preservation. Configure HTTPS and random tokens. Live account authorization, real source classification/history, reconnect/FloodWait handling and one approved conversation must be validated by the operator with a test account before enabling production outreach. Those actions require real credentials and were not simulated as proof of live success.
