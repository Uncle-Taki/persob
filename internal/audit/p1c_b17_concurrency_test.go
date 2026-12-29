//go:build audit

package audit_test

import (
	"context"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/storage/postgres"
	"github.com/perso/perso-mind/internal/telegram"
)

// Two production dispatchers racing on one exact-bound action produce exactly
// one independent transport effect. The loser observes no claimable row.
func TestP1CMultipleWorkersClaimOneActionOnce(t *testing.T) {
	ctx := context.Background()
	f := newP1COutboxFixture(t, 5201, 7001, "P1-C two worker race")
	ledger := filepath.Join(t.TempDir(), "effects.jsonl")
	first := newP1CAuditedCollector(t, f.db, 7001, telegram.SyntheticTransportConfig{
		LedgerPath: ledger, Fault: telegram.SyntheticFaultNormal,
	})
	second := newP1CAuditedCollector(t, f.db, 7001, telegram.SyntheticTransportConfig{
		LedgerPath: ledger, Fault: telegram.SyntheticFaultNormal,
	})
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for _, collector := range []*telegram.Collector{first, second} {
		wg.Add(1)
		go func(c *telegram.Collector) {
			defer wg.Done()
			callCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
			defer cancel()
			errs <- c.DispatchOnceAudit(callCtx)
		}(collector)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent dispatch: %v", err)
		}
	}
	entries := readSyntheticLedger(t, ledger)
	if countLedgerState(entries, "request_started") != 1 || countLedgerState(entries, "accepted") != 1 {
		t.Fatalf("two workers produced effects: %+v", entries)
	}
	var status string
	if err := f.db.Pool.QueryRow(ctx, `SELECT status FROM outbound_messages WHERE id=$1`, f.outbound).Scan(&status); err != nil || status != "sent" {
		t.Fatalf("status=%q err=%v", status, err)
	}
}

// A worker whose claim generation was superseded while it waited for the peer
// lock cannot write an external effect or overwrite the newer owner. The
// replacement claim sends exactly one accepted request.
func TestP1CStaleClaimantLosesGenerationWithoutEffect(t *testing.T) {
	ctx := context.Background()
	f := newP1COutboxFixture(t, 5202, 7001, "P1-C stale generation")
	ledger := filepath.Join(t.TempDir(), "effects.jsonl")
	collector := newP1CAuditedCollector(t, f.db, 7001, telegram.SyntheticTransportConfig{
		LedgerPath: ledger, Fault: telegram.SyntheticFaultNormal,
	})
	peerLock, err := f.db.PeerLock(ctx, 7001, 5202)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- collector.DispatchOnceAudit(ctx) }()
	waitFor(t, 10*time.Second, "first worker claim", func() bool {
		var status string
		if err := f.db.Pool.QueryRow(ctx, `SELECT status FROM outbound_messages WHERE id=$1`, f.outbound).Scan(&status); err != nil {
			return false
		}
		return status == "sending"
	})
	// Simulate another owner having superseded this claim generation while the
	// first worker was still waiting for the transport boundary.
	if _, err = f.db.Pool.Exec(ctx, `UPDATE outbound_messages
		SET status='queued',claimed_at=NULL,send_started_at=NULL,claim_generation=claim_generation+1
		WHERE id=$1`, f.outbound); err != nil {
		t.Fatal(err)
	}
	peerLock.Release()
	if err = <-done; err != nil {
		t.Fatal(err)
	}
	if entries := readSyntheticLedger(t, ledger); len(entries) != 0 {
		t.Fatalf("stale claimant reached transport: %+v", entries)
	}
	replacement := newP1CAuditedCollector(t, f.db, 7001, telegram.SyntheticTransportConfig{
		LedgerPath: ledger, Fault: telegram.SyntheticFaultNormal,
	})
	if err = replacement.DispatchOnceAudit(ctx); err != nil {
		t.Fatal(err)
	}
	entries := readSyntheticLedger(t, ledger)
	if countLedgerState(entries, "request_started") != 1 || countLedgerState(entries, "accepted") != 1 {
		t.Fatalf("replacement effect ledger: %+v", entries)
	}
	for _, entry := range entries {
		if entry.State == "request_started" && entry.ActionID != f.outbound.String() {
			t.Fatalf("action identity changed: %q", entry.ActionID)
		}
	}
}

// Terminating the PostgreSQL sessions that own the dispatch advisory locks
// between the durable start marker and transport causes lock verification to
// fail closed: the marker is rolled back, nothing reaches the ledger, and a
// fresh dispatch succeeds exactly once.
func TestP1CTerminatedLockSessionFailsClosedBeforeTransport(t *testing.T) {
	ctx := context.Background()
	f := newP1COutboxFixture(t, 5203, 7001, "P1-C lock session death")
	ledger := filepath.Join(t.TempDir(), "effects.jsonl")
	collector := newP1CAuditedCollector(t, f.db, 7001, telegram.SyntheticTransportConfig{
		LedgerPath: ledger, Fault: telegram.SyntheticFaultNormal,
	})
	if _, err := f.db.Pool.Exec(ctx, `CREATE FUNCTION p1c_pause_start_marker() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF NEW.send_started_at IS NOT NULL AND OLD.send_started_at IS NULL THEN
				PERFORM pg_sleep(2);
			END IF;
			RETURN NEW;
		END $$`); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.Pool.Exec(ctx, `CREATE TRIGGER p1c_pause_start_marker BEFORE UPDATE ON outbound_messages
		FOR EACH ROW EXECUTE FUNCTION p1c_pause_start_marker()`); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = f.db.Pool.Exec(context.Background(), `DROP TRIGGER IF EXISTS p1c_pause_start_marker ON outbound_messages`)
		_, _ = f.db.Pool.Exec(context.Background(), `DROP FUNCTION IF EXISTS p1c_pause_start_marker()`)
	})
	done := make(chan error, 1)
	go func() { done <- collector.DispatchOnceAudit(ctx) }()
	// Wait until the start-marker update is sleeping inside the trigger while
	// dispatch holds the peer, boundary and conversation advisory locks.
	waitFor(t, 10*time.Second, "dispatch lock ownership", func() bool {
		var locks int
		err := f.db.Pool.QueryRow(ctx, `
			WITH keys AS (
				SELECT hashtextextended($1,0) AS k
				UNION ALL SELECT hashtextextended($2,0)
				UNION ALL SELECT hashtextextended($3,0)
			)
			SELECT count(DISTINCT l.pid) FROM pg_locks l JOIN keys
			ON l.locktype='advisory' AND l.granted AND l.objsubid=1
			AND l.classid::bigint=((keys.k>>32)&4294967295)
			AND l.objid::bigint=(keys.k&4294967295)`,
			"7001:5203", "persop:outreach-send-boundary", "conversation:"+f.conv.ID.String()).Scan(&locks)
		return err == nil && locks >= 3
	})
	var terminated int
	if err := f.db.Pool.QueryRow(ctx, `
		WITH keys AS (
			SELECT hashtextextended($1,0) AS k
			UNION ALL SELECT hashtextextended($2,0)
			UNION ALL SELECT hashtextextended($3,0)
		), victims AS (
			SELECT DISTINCT l.pid FROM pg_locks l
			JOIN pg_stat_activity a ON a.pid=l.pid AND a.application_name=current_schema()
			JOIN keys ON l.locktype='advisory' AND l.granted AND l.objsubid=1
			AND l.classid::bigint=((keys.k>>32)&4294967295)
			AND l.objid::bigint=(keys.k&4294967295)
		)
		SELECT count(*) FROM victims, LATERAL (SELECT pg_terminate_backend(victims.pid)) t`,
		"7001:5203", "persop:outreach-send-boundary", "conversation:"+f.conv.ID.String()).Scan(&terminated); err != nil {
		t.Fatal(err)
	}
	if terminated < 1 {
		t.Fatal("no dispatch lock session was terminated")
	}
	if err := <-done; err != nil {
		t.Fatalf("dispatch did not fail closed: %v", err)
	}
	entries := readSyntheticLedger(t, ledger)
	if len(entries) != 0 {
		t.Fatalf("terminated lock session still reached transport: %+v", entries)
	}
	var status string
	var marker *time.Time
	if err := f.db.Pool.QueryRow(ctx, `SELECT status,send_started_at FROM outbound_messages WHERE id=$1`, f.outbound).Scan(&status, &marker); err != nil {
		t.Fatal(err)
	}
	if status != "queued" || marker != nil {
		t.Fatalf("failed lock verification left status=%q marker=%v", status, marker)
	}
	if _, err := f.db.Pool.Exec(ctx, `DROP TRIGGER p1c_pause_start_marker ON outbound_messages`); err != nil {
		t.Fatal(err)
	}
	// requeueUnsent applies a short availability backoff.
	if _, err := f.db.Pool.Exec(ctx, `UPDATE outbound_messages SET available_at=NOW() WHERE id=$1`, f.outbound); err != nil {
		t.Fatal(err)
	}
	replacement := newP1CAuditedCollector(t, f.db, 7001, telegram.SyntheticTransportConfig{
		LedgerPath: ledger, Fault: telegram.SyntheticFaultNormal,
	})
	if err := replacement.DispatchOnceAudit(ctx); err != nil {
		t.Fatal(err)
	}
	entries = readSyntheticLedger(t, ledger)
	if countLedgerState(entries, "request_started") != 1 || countLedgerState(entries, "accepted") != 1 {
		t.Fatalf("post-termination replacement effect ledger: %+v", entries)
	}
}

// A not_sent disposition never revives authority by itself. Revoking the
// contact permission after disposition makes resume and dispatch fail closed,
// leaving the ledger with no new external effect.
func TestP1CNotSentDispositionCannotBypassFreshPolicy(t *testing.T) {
	ctx := context.Background()
	f := newP1COutboxFixture(t, 5204, 7001, "P1-C not_sent fresh policy")
	ledger := filepath.Join(t.TempDir(), "effects.jsonl")
	collector := newP1CAuditedCollector(t, f.db, 7001, telegram.SyntheticTransportConfig{
		LedgerPath: ledger, Fault: telegram.SyntheticFaultStartedNotAccepted,
	})
	if err := collector.DispatchOnceAudit(ctx); err != nil {
		t.Fatal(err)
	}
	repo := postgres.NewConversationRepo(f.db)
	if _, _, err := repo.ResolveDeliveryDisposition(ctx, f.owner, f.conv.ID, f.outbound, "not_sent", "ledger not accepted"); err != nil {
		t.Fatal(err)
	}
	if err := postgres.NewSourcePermissionRepo(f.db).Revoke(ctx, f.source.ID, "contact"); err != nil {
		t.Fatal(err)
	}
	if resumed, err := repo.Resume(ctx, f.conv.ID); err == nil && resumed.State != domain.ConvStateAwaitingApproval {
		t.Fatalf("resume retained stale consent after contact revocation: state=%q", resumed.State)
	}
	if _, err := f.db.Pool.Exec(ctx, `UPDATE outbound_messages SET status='queued',available_at=NOW() WHERE id=$1 AND status='cancelled'`, f.outbound); err != nil {
		t.Fatal(err)
	}
	replacement := newP1CAuditedCollector(t, f.db, 7001, telegram.SyntheticTransportConfig{
		LedgerPath: ledger, Fault: telegram.SyntheticFaultNormal,
	})
	if err := replacement.DispatchOnceAudit(ctx); err != nil {
		t.Fatal(err)
	}
	entries := readSyntheticLedger(t, ledger)
	if countLedgerState(entries, "request_started") != 1 || countLedgerState(entries, "accepted") != 0 {
		t.Fatalf("not_sent bypassed fresh policy: %+v", entries)
	}
}
