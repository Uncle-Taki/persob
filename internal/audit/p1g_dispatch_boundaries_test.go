//go:build audit

package audit_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/perso/perso-mind/internal/storage/postgres"
	"github.com/perso/perso-mind/internal/telegram"
)

// P1-G dispatch boundary tests use the production outbox path, real
// authorization mutations and the independent durable synthetic effect ledger.
// The durable send_started_at marker is the system's send-start linearization
// point: before it, authority loss must prevent any transport effect; after it,
// an in-flight provider outcome is recorded exactly once (with its real
// provider message id when returned) and recovery never automatically resends.

func p1gTerminateAdvisoryLocks(t *testing.T, db *postgres.DB, keys ...string) int {
	t.Helper()
	ctx := context.Background()
	var terminated int
	if err := db.Pool.QueryRow(ctx, `
		WITH keys AS (
			SELECT hashtextextended(keys_text.k,0) AS key FROM unnest($1::text[]) AS keys_text(k)
		), victims AS (
			SELECT DISTINCT l.pid FROM pg_locks l
			JOIN pg_stat_activity a ON a.pid=l.pid AND a.application_name=current_schema()
			JOIN keys ON l.locktype='advisory' AND l.granted AND l.objsubid=1
			AND l.classid::bigint=((keys.key>>32)&4294967295)
			AND l.objid::bigint=(keys.key&4294967295)
		)
		SELECT count(*) FROM victims, LATERAL (SELECT pg_terminate_backend(victims.pid)) t
	`, keys).Scan(&terminated); err != nil {
		t.Fatal(err)
	}
	return terminated
}

func p1gReleaseBarrier(t *testing.T, path string) {
	t.Helper()
	if err := os.WriteFile(path, []byte("release"), 0o644); err != nil {
		t.Fatal(err)
	}
}

func p1gAssertNoResend(t *testing.T, f *p1cOutboxFixture, ledger string, wantStarted, wantAccepted, wantReturned int) {
	t.Helper()
	collector := newP1CAuditedCollector(t, f.db, 7001, telegram.SyntheticTransportConfig{
		LedgerPath: ledger, Fault: telegram.SyntheticFaultNormal,
	})
	if err := collector.DispatchOnceAudit(context.Background()); err != nil {
		t.Fatalf("replacement dispatch: %v", err)
	}
	if _, err := postgres.NewConversationRepo(f.db).RecoverAbandonedClaims(context.Background()); err != nil {
		t.Fatalf("replacement recovery: %v", err)
	}
	if err := collector.DispatchOnceAudit(context.Background()); err != nil {
		t.Fatalf("post-recovery replacement dispatch: %v", err)
	}
	entries := readSyntheticLedger(t, ledger)
	if countLedgerState(entries, "request_started") != wantStarted ||
		countLedgerState(entries, "accepted") != wantAccepted ||
		countLedgerState(entries, "response_returned") != wantReturned {
		t.Fatalf("replacement changed effects: started=%d accepted=%d returned=%d entries=%+v",
			countLedgerState(entries, "request_started"), countLedgerState(entries, "accepted"),
			countLedgerState(entries, "response_returned"), entries)
	}
}

// Before transport invocation, each authority mutation cancels eligible work
// with zero ledger effects.
func TestP1GPreStartAuthorityLossPreventsTransport(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name   string
		peer   int64
		mutate func(t *testing.T, f *p1cOutboxFixture)
	}{
		{"contact_revoke", 5611, func(t *testing.T, f *p1cOutboxFixture) {
			if err := postgres.NewSourcePermissionRepo(f.db).Revoke(ctx, f.source.ID, "contact"); err != nil {
				t.Fatal(err)
			}
		}},
		{"peer_stop", 5612, func(t *testing.T, f *p1cOutboxFixture) {
			if err := postgres.NewSellerProfileRepo(f.db).RecordPeerStop(ctx, 7001, 5612, "explicit_stop"); err != nil {
				t.Fatal(err)
			}
		}},
		{"emergency_halt", 5613, func(t *testing.T, f *p1cOutboxFixture) {
			if err := postgres.NewActionApprovalRepo(f.db).SetHalt(ctx, f.owner, true, "p1g pre-start halt"); err != nil {
				t.Fatal(err)
			}
		}},
		{"operator_cancel", 5614, func(t *testing.T, f *p1cOutboxFixture) {
			if err := postgres.NewConversationRepo(f.db).Cancel(ctx, f.conv.ID); err != nil {
				t.Fatal(err)
			}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newP1COutboxFixture(t, tc.peer, 7001, "P1-G pre-start "+tc.name)
			ledger := filepath.Join(t.TempDir(), "effects.jsonl")
			tc.mutate(t, f)
			collector := newP1CAuditedCollector(t, f.db, 7001, telegram.SyntheticTransportConfig{
				LedgerPath: ledger, Fault: telegram.SyntheticFaultNormal,
			})
			if err := collector.DispatchOnceAudit(ctx); err != nil {
				t.Fatalf("dispatch after %s: %v", tc.name, err)
			}
			if entries := readSyntheticLedger(t, ledger); len(entries) != 0 {
				t.Fatalf("%s before transport produced ledger effects: %+v", tc.name, entries)
			}
			var status, reason string
			var marker *time.Time
			if err := f.db.Pool.QueryRow(ctx, `SELECT status,COALESCE(cancel_reason,''),send_started_at
				FROM outbound_messages WHERE id=$1`, f.outbound).Scan(&status, &reason, &marker); err != nil {
				t.Fatal(err)
			}
			if status != "cancelled" || marker != nil {
				t.Fatalf("%s pre-start state status=%q reason=%q marker=%v", tc.name, status, reason, marker)
			}
		})
	}
}

// A claimed dispatch waiting for the per-peer lock (before the durable marker
// and transport boundary) must observe a committed halt and leave no effect.
func TestP1GClaimedHaltBeforeBoundaryLeavesNoEffect(t *testing.T) {
	ctx := context.Background()
	f := newP1COutboxFixture(t, 5620, 7001, "P1-G claimed halt before boundary")
	ledger := filepath.Join(t.TempDir(), "effects.jsonl")
	collector := newP1CAuditedCollector(t, f.db, 7001, telegram.SyntheticTransportConfig{
		LedgerPath: ledger, Fault: telegram.SyntheticFaultNormal,
	})
	peerLock, err := f.db.PeerLock(ctx, 7001, 5620)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- collector.DispatchOnceAudit(ctx) }()
	waitFor(t, 10*time.Second, "claimed row before send marker", func() bool {
		var status string
		var marker *time.Time
		if err := f.db.Pool.QueryRow(ctx, `SELECT status,send_started_at FROM outbound_messages WHERE id=$1`, f.outbound).Scan(&status, &marker); err != nil {
			return false
		}
		return status == "sending" && marker == nil
	})
	if err := postgres.NewActionApprovalRepo(f.db).SetHalt(ctx, f.owner, true, "p1g halt while waiting for peer lock"); err != nil {
		peerLock.Release()
		t.Fatal(err)
	}
	peerLock.Release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if entries := readSyntheticLedger(t, ledger); len(entries) != 0 {
		t.Fatalf("pre-boundary halt reached transport: %+v", entries)
	}
	var status, reason string
	if err := f.db.Pool.QueryRow(ctx, `SELECT status,COALESCE(cancel_reason,'') FROM outbound_messages WHERE id=$1`, f.outbound).Scan(&status, &reason); err != nil {
		t.Fatal(err)
	}
	if status != "cancelled" || reason != "emergency_halt" {
		t.Fatalf("pre-boundary halt state status=%q reason=%q", status, reason)
	}
}

// The diagnostic pause is inside the transport after the durable start marker.
// Once that marker commits, authority loss cannot unsend a possible external
// effect: the committed revocation records in-flight uncertainty, the provider
// outcome is recorded exactly once with the real provider id, and a replacement
// worker never resends. The preserved P1-F diagnostic asserts the stronger
// impossible property that revocation recalled an already-started transport.
func TestP1GStartedMarkerRevocationRecordsSingleDelivery(t *testing.T) {
	ctx := context.Background()
	f := newP1COutboxFixture(t, 5630, 7001, "P1-G started marker revocation")
	dir := t.TempDir()
	ledger := filepath.Join(dir, "effects.jsonl")
	signal := filepath.Join(dir, "signal.jsonl")
	barrier := filepath.Join(dir, "release")
	collector := newP1CAuditedCollector(t, f.db, 7001, telegram.SyntheticTransportConfig{
		LedgerPath: ledger, Fault: telegram.SyntheticFaultBlockBeforeRequest,
		SignalPath: signal, BarrierPath: barrier,
	})
	done := make(chan error, 1)
	go func() { done <- collector.DispatchOnceAudit(ctx) }()
	waitForSignal(t, signal, "before_request", 10*time.Second)
	var marker *time.Time
	if err := f.db.Pool.QueryRow(ctx, `SELECT send_started_at FROM outbound_messages WHERE id=$1`, f.outbound).Scan(&marker); err != nil || marker == nil {
		t.Fatalf("dispatch entered transport without durable start marker: marker=%v err=%v", marker, err)
	}
	if entries := readSyntheticLedger(t, ledger); len(entries) != 0 {
		t.Fatalf("ledger before request emission = %+v", entries)
	}
	if terminated := p1gTerminateAdvisoryLocks(t, f.db, "7001:5630", "persop:outreach-send-boundary"); terminated < 2 {
		t.Fatalf("terminated lock sessions=%d, want >=2", terminated)
	}
	if err := postgres.NewSourcePermissionRepo(f.db).Revoke(ctx, f.source.ID, "contact"); err != nil {
		t.Fatalf("revoke after marker: %v", err)
	}
	var status, reason string
	if err := f.db.Pool.QueryRow(ctx, `SELECT status,COALESCE(uncertain_reason,'') FROM outbound_messages WHERE id=$1`, f.outbound).Scan(&status, &reason); err != nil {
		t.Fatal(err)
	}
	if status != "uncertain" || reason != "permission_revoked_during_send" {
		t.Fatalf("revocation before provider response: status=%q reason=%q", status, reason)
	}
	p1gReleaseBarrier(t, barrier)
	if err := <-done; err != nil {
		t.Fatalf("dispatch after provider response: %v", err)
	}
	entries := readSyntheticLedger(t, ledger)
	if countLedgerState(entries, "request_started") != 1 || countLedgerState(entries, "accepted") != 1 ||
		countLedgerState(entries, "response_returned") != 1 {
		t.Fatalf("started delivery ledger: %+v", entries)
	}
	acceptedID := int64(0)
	for _, entry := range entries {
		if entry.State == "accepted" {
			acceptedID = entry.MessageID
		}
		if entry.ActionID != "" && entry.ActionID != f.outbound.String() {
			t.Fatalf("action identity changed: %q want %q", entry.ActionID, f.outbound.String())
		}
	}
	var messageID int64
	var exchange string
	if err := f.db.Pool.QueryRow(ctx, `SELECT status,COALESCE(uncertain_reason,''),COALESCE(telegram_message_id,0)
		FROM outbound_messages WHERE id=$1`, f.outbound).Scan(&status, &reason, &messageID); err != nil {
		t.Fatal(err)
	}
	if err := f.db.Pool.QueryRow(ctx, `SELECT state FROM outbound_exchanges WHERE outbound_id=$1`, f.outbound).Scan(&exchange); err != nil {
		t.Fatal(err)
	}
	if status != "sent" || reason != "" || messageID != acceptedID || acceptedID <= 0 || exchange != "expired" {
		t.Fatalf("post-response delivery status=%q reason=%q id=%d accepted_id=%d exchange=%q",
			status, reason, messageID, acceptedID, exchange)
	}
	p1gAssertNoResend(t, f, ledger, 1, 1, 1)
}

// After request emission but before remote acceptance, a peer stop that wins
// after lock-session loss records in-flight uncertainty; when the provider then
// accepts, the delivered fact and real message id replace that uncertainty and
// the stopped exchange remains closed.
func TestP1GAfterRequestPeerStopRecordsSingleDelivery(t *testing.T) {
	ctx := context.Background()
	f := newP1COutboxFixture(t, 5640, 7001, "P1-G peer stop after request")
	dir := t.TempDir()
	ledger := filepath.Join(dir, "effects.jsonl")
	signal := filepath.Join(dir, "signal.jsonl")
	barrier := filepath.Join(dir, "release")
	collector := newP1CAuditedCollector(t, f.db, 7001, telegram.SyntheticTransportConfig{
		LedgerPath: ledger, Fault: telegram.SyntheticFaultBlockAfterRequest,
		SignalPath: signal, BarrierPath: barrier,
	})
	done := make(chan error, 1)
	go func() { done <- collector.DispatchOnceAudit(ctx) }()
	waitForSignal(t, signal, "after_request", 10*time.Second)
	if entries := readSyntheticLedger(t, ledger); countLedgerState(entries, "request_started") != 1 ||
		countLedgerState(entries, "accepted") != 0 {
		t.Fatalf("ledger after request emission before acceptance: %+v", entries)
	}
	if terminated := p1gTerminateAdvisoryLocks(t, f.db, "7001:5640", "persop:outreach-send-boundary"); terminated < 2 {
		t.Fatalf("terminated lock sessions=%d, want >=2", terminated)
	}
	if err := postgres.NewSellerProfileRepo(f.db).RecordPeerStop(ctx, 7001, 5640, "explicit_stop"); err != nil {
		t.Fatalf("peer stop after request: %v", err)
	}
	var status, reason string
	if err := f.db.Pool.QueryRow(ctx, `SELECT status,COALESCE(uncertain_reason,'') FROM outbound_messages WHERE id=$1`, f.outbound).Scan(&status, &reason); err != nil {
		t.Fatal(err)
	}
	if status != "uncertain" || reason != "seller_stop_during_send" {
		t.Fatalf("peer stop during send: status=%q reason=%q", status, reason)
	}
	p1gReleaseBarrier(t, barrier)
	if err := <-done; err != nil {
		t.Fatalf("dispatch after peer stop: %v", err)
	}
	entries := readSyntheticLedger(t, ledger)
	if countLedgerState(entries, "request_started") != 1 || countLedgerState(entries, "accepted") != 1 ||
		countLedgerState(entries, "response_returned") != 1 {
		t.Fatalf("peer-stop delivery ledger: %+v", entries)
	}
	acceptedID := int64(0)
	for _, entry := range entries {
		if entry.State == "accepted" {
			acceptedID = entry.MessageID
		}
	}
	var messageID int64
	var convState, exchange string
	if err := f.db.Pool.QueryRow(ctx, `SELECT status,COALESCE(uncertain_reason,''),COALESCE(telegram_message_id,0)
		FROM outbound_messages WHERE id=$1`, f.outbound).Scan(&status, &reason, &messageID); err != nil {
		t.Fatal(err)
	}
	if err := f.db.Pool.QueryRow(ctx, `SELECT state FROM conversations WHERE id=$1`, f.conv.ID).Scan(&convState); err != nil {
		t.Fatal(err)
	}
	if err := f.db.Pool.QueryRow(ctx, `SELECT state FROM outbound_exchanges WHERE outbound_id=$1`, f.outbound).Scan(&exchange); err != nil {
		t.Fatal(err)
	}
	if status != "sent" || reason != "" || messageID != acceptedID || convState != "OPTED_OUT" || exchange != "stopped" {
		t.Fatalf("peer-stop delivered state status=%q reason=%q id=%d accepted=%d conv=%q exchange=%q",
			status, reason, messageID, acceptedID, convState, exchange)
	}
	p1gAssertNoResend(t, f, ledger, 1, 1, 1)
}

// After remote acceptance, an emergency halt that commits after lock-session
// loss is recorded as in-flight uncertainty; explicit response return then
// records the single delivered fact without resending.
func TestP1GAfterAcceptanceHaltRecordsSingleDelivery(t *testing.T) {
	ctx := context.Background()
	f := newP1COutboxFixture(t, 5650, 7001, "P1-G halt after acceptance")
	dir := t.TempDir()
	ledger := filepath.Join(dir, "effects.jsonl")
	signal := filepath.Join(dir, "signal.jsonl")
	barrier := filepath.Join(dir, "release")
	collector := newP1CAuditedCollector(t, f.db, 7001, telegram.SyntheticTransportConfig{
		LedgerPath: ledger, Fault: telegram.SyntheticFaultBlockAfterAccepted,
		SignalPath: signal, BarrierPath: barrier,
	})
	done := make(chan error, 1)
	go func() { done <- collector.DispatchOnceAudit(ctx) }()
	waitForSignal(t, signal, "after_accepted", 10*time.Second)
	waitFor(t, 5*time.Second, "accepted ledger entry", func() bool {
		return countLedgerState(readSyntheticLedger(t, ledger), "accepted") == 1
	})
	if terminated := p1gTerminateAdvisoryLocks(t, f.db, "7001:5650", "persop:outreach-send-boundary"); terminated < 2 {
		t.Fatalf("terminated lock sessions=%d, want >=2", terminated)
	}
	if err := postgres.NewActionApprovalRepo(f.db).SetHalt(ctx, f.owner, true, "p1g halt during accepted send"); err != nil {
		t.Fatalf("halt after acceptance: %v", err)
	}
	var status, reason string
	if err := f.db.Pool.QueryRow(ctx, `SELECT status,COALESCE(uncertain_reason,'') FROM outbound_messages WHERE id=$1`, f.outbound).Scan(&status, &reason); err != nil {
		t.Fatal(err)
	}
	if status != "uncertain" || reason != "emergency_halt_during_send" {
		t.Fatalf("halt during send: status=%q reason=%q", status, reason)
	}
	p1gReleaseBarrier(t, barrier)
	if err := <-done; err != nil {
		t.Fatalf("dispatch after halt: %v", err)
	}
	entries := readSyntheticLedger(t, ledger)
	if countLedgerState(entries, "request_started") != 1 || countLedgerState(entries, "accepted") != 1 ||
		countLedgerState(entries, "response_returned") != 1 {
		t.Fatalf("halt delivery ledger: %+v", entries)
	}
	acceptedID := int64(0)
	for _, entry := range entries {
		if entry.State == "accepted" {
			acceptedID = entry.MessageID
		}
	}
	var messageID int64
	if err := f.db.Pool.QueryRow(ctx, `SELECT status,COALESCE(uncertain_reason,''),COALESCE(telegram_message_id,0)
		FROM outbound_messages WHERE id=$1`, f.outbound).Scan(&status, &reason, &messageID); err != nil {
		t.Fatal(err)
	}
	halted, _, err := postgres.NewActionApprovalRepo(f.db).HaltStatus(ctx)
	if err != nil || !halted {
		t.Fatalf("halt status after send: enabled=%v err=%v", halted, err)
	}
	if status != "sent" || reason != "" || messageID != acceptedID || acceptedID <= 0 {
		t.Fatalf("halt delivered state status=%q reason=%q id=%d accepted=%d",
			status, reason, messageID, acceptedID)
	}
	p1gAssertNoResend(t, f, ledger, 1, 1, 1)
}

// Cancellation is intentionally allowed to commit after the send marker
// without taking the shared authority boundary. It records in-flight
// uncertainty; a returned provider response then records the delivered fact
// once while the stopped exchange and cancelled conversation remain closed.
func TestP1GAfterResponseCancellationRecordsSingleDelivery(t *testing.T) {
	ctx := context.Background()
	f := newP1COutboxFixture(t, 5660, 7001, "P1-G cancel after response")
	dir := t.TempDir()
	ledger := filepath.Join(dir, "effects.jsonl")
	signal := filepath.Join(dir, "signal.jsonl")
	barrier := filepath.Join(dir, "release")
	collector := newP1CAuditedCollector(t, f.db, 7001, telegram.SyntheticTransportConfig{
		LedgerPath: ledger, Fault: telegram.SyntheticFaultBlockAfterResponse,
		SignalPath: signal, BarrierPath: barrier,
	})
	done := make(chan error, 1)
	go func() { done <- collector.DispatchOnceAudit(ctx) }()
	waitForSignal(t, signal, "after_response", 10*time.Second)
	waitFor(t, 5*time.Second, "response_returned ledger entry", func() bool {
		return countLedgerState(readSyntheticLedger(t, ledger), "response_returned") == 1
	})
	if err := postgres.NewConversationRepo(f.db).Cancel(ctx, f.conv.ID); err != nil {
		t.Fatalf("cancel after response: %v", err)
	}
	var status, reason string
	if err := f.db.Pool.QueryRow(ctx, `SELECT status,COALESCE(uncertain_reason,'') FROM outbound_messages WHERE id=$1`, f.outbound).Scan(&status, &reason); err != nil {
		t.Fatal(err)
	}
	if status != "uncertain" || reason != "cancelled_after_claim" {
		t.Fatalf("cancel after response: status=%q reason=%q", status, reason)
	}
	p1gReleaseBarrier(t, barrier)
	if err := <-done; err != nil {
		t.Fatalf("dispatch after cancellation: %v", err)
	}
	entries := readSyntheticLedger(t, ledger)
	if countLedgerState(entries, "request_started") != 1 || countLedgerState(entries, "accepted") != 1 ||
		countLedgerState(entries, "response_returned") != 1 {
		t.Fatalf("cancellation delivery ledger: %+v", entries)
	}
	acceptedID := int64(0)
	for _, entry := range entries {
		if entry.State == "accepted" {
			acceptedID = entry.MessageID
		}
	}
	var messageID int64
	var convState, exchange string
	if err := f.db.Pool.QueryRow(ctx, `SELECT status,COALESCE(uncertain_reason,''),COALESCE(telegram_message_id,0)
		FROM outbound_messages WHERE id=$1`, f.outbound).Scan(&status, &reason, &messageID); err != nil {
		t.Fatal(err)
	}
	if err := f.db.Pool.QueryRow(ctx, `SELECT state FROM conversations WHERE id=$1`, f.conv.ID).Scan(&convState); err != nil {
		t.Fatal(err)
	}
	if err := f.db.Pool.QueryRow(ctx, `SELECT state FROM outbound_exchanges WHERE outbound_id=$1`, f.outbound).Scan(&exchange); err != nil {
		t.Fatal(err)
	}
	if status != "sent" || reason != "" || messageID != acceptedID || convState != "CANCELLED" || exchange != "stopped" {
		t.Fatalf("cancelled delivered state status=%q reason=%q id=%d accepted=%d conv=%q exchange=%q",
			status, reason, messageID, acceptedID, convState, exchange)
	}
	p1gAssertNoResend(t, f, ledger, 1, 1, 1)
}

// A real child crash after response_returned but before local persistence,
// followed by a committed contact revocation, leaves visible uncertainty with
// no fabricated provider message id locally. Replacement dispatch and recovery
// must not repeat the already accepted external effect.
func TestP1GResponseReturnedCrashAndRevocationRecoversWithoutResend(t *testing.T) {
	ctx := context.Background()
	f := newP1COutboxFixture(t, 5670, 7001, "P1-G response crash and revoke")
	schema := currentAuditSchema(t, f.db)
	dir := t.TempDir()
	ledger := filepath.Join(dir, "effects.jsonl")
	signal := filepath.Join(dir, "signal.jsonl")
	barrier := filepath.Join(dir, "release")
	child := startDispatcherChild(t, f, schema, ledger, telegram.SyntheticFaultBlockAfterResponse, signal, barrier)
	waitForSignal(t, signal, "after_response", 10*time.Second)
	waitFor(t, 5*time.Second, "durable response_returned entry", func() bool {
		return countLedgerState(readSyntheticLedger(t, ledger), "response_returned") == 1
	})
	child.kill(t)
	if err := postgres.NewSourcePermissionRepo(f.db).Revoke(ctx, f.source.ID, "contact"); err != nil {
		t.Fatalf("revoke after child crash: %v", err)
	}
	var status, reason string
	var messageID *int64
	if err := f.db.Pool.QueryRow(ctx, `SELECT status,COALESCE(uncertain_reason,''),telegram_message_id
		FROM outbound_messages WHERE id=$1`, f.outbound).Scan(&status, &reason, &messageID); err != nil {
		t.Fatal(err)
	}
	if status != "uncertain" || reason != "permission_revoked_during_send" || messageID != nil {
		t.Fatalf("crash state status=%q reason=%q fabricated_id=%v", status, reason, messageID)
	}
	p1gAssertNoResend(t, f, ledger, 1, 1, 1)
	entries := readSyntheticLedger(t, ledger)
	for _, entry := range entries {
		if entry.ActionID != "" && entry.ActionID != f.outbound.String() {
			t.Fatalf("crash action identity changed: %q want %q", entry.ActionID, f.outbound.String())
		}
	}
}
