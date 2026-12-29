//go:build audit

package telegram

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/perso/perso-mind/internal/storage/postgres"
)

// A process that crashed after committing a dispatch claim leaves status
// 'sending' with an expiring exchange lease. Recovery must turn that into
// reviewed uncertainty, preserve the evidence, block an automatic resend and
// prevent resume until a human resolves the delivery.
func TestExpiredDispatchLeaseIsRecoveredAsUncertainty(t *testing.T) {
	f := newOutboxFixture(t)
	ctx := context.Background()
	if _, err := f.db.Pool.Exec(ctx, `UPDATE outbound_messages
		SET status='sending',claimed_at=NOW(),send_started_at=NOW(),claim_generation=7 WHERE id=$1`, f.outbound); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.Pool.Exec(ctx, `INSERT INTO outbound_exchanges(id,telegram_account_id,peer_id,outbound_id,state,generation,lease_until)
		VALUES(gen_random_uuid(),7001,$1,$2,'sending',7,NOW()-INTERVAL '1 minute')`, f.offer.SellerID, f.outbound); err != nil {
		t.Fatal(err)
	}
	repo := postgres.NewConversationRepo(f.db)
	recovered, err := repo.RecoverAbandonedClaims(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if recovered != 1 {
		t.Fatalf("recovered claims=%d, want 1", recovered)
	}
	var status, reason, exchange, conversationState, notes string
	var generation int64
	var started *time.Time
	if err := f.db.Pool.QueryRow(ctx, `SELECT status,COALESCE(uncertain_reason,''),claim_generation,send_started_at
		FROM outbound_messages WHERE id=$1`, f.outbound).Scan(&status, &reason, &generation, &started); err != nil {
		t.Fatal(err)
	}
	if err := f.db.Pool.QueryRow(ctx, `SELECT state FROM outbound_exchanges WHERE outbound_id=$1`, f.outbound).Scan(&exchange); err != nil {
		t.Fatal(err)
	}
	if err := f.db.Pool.QueryRow(ctx, `SELECT state,COALESCE(notes,'') FROM conversations WHERE id=$1`, f.conversation.ID).Scan(&conversationState, &notes); err != nil {
		t.Fatal(err)
	}
	if status != "uncertain" || reason != "claim_lease_expired" || exchange != "uncertain" {
		t.Fatalf("recovered outbound=%q reason=%q exchange=%q", status, reason, exchange)
	}
	if conversationState != "PAUSED" || !strings.Contains(notes, "Delivery outcome requires review") {
		t.Fatalf("conversation state=%q notes=%q", conversationState, notes)
	}
	if generation != 7 || started == nil {
		t.Fatalf("claim evidence lost: generation=%d started=%v", generation, started)
	}
	f.dispatch(t)
	if status, _, sent := f.status(t); sent != 0 || status != "uncertain" {
		t.Fatalf("recovered prompt was resent: sent=%d status=%q", sent, status)
	}
	if _, err := repo.Resume(ctx, f.conversation.ID); err == nil {
		t.Fatal("resume accepted an unresolved delivery outcome")
	}
	again, err := repo.RecoverAbandonedClaims(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if again != 0 {
		t.Fatalf("restart sweep repeated recovery: %d", again)
	}
}

// A lease that has not expired belongs to a live dispatcher. Recovery must
// leave it alone; only after expiry does the same row become review work.
func TestLiveDispatchLeaseIsNotRecovered(t *testing.T) {
	f := newOutboxFixture(t)
	ctx := context.Background()
	if _, err := f.db.Pool.Exec(ctx, `UPDATE outbound_messages
		SET status='sending',claimed_at=NOW(),send_started_at=NOW(),claim_generation=3 WHERE id=$1`, f.outbound); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.Pool.Exec(ctx, `INSERT INTO outbound_exchanges(id,telegram_account_id,peer_id,outbound_id,state,generation,lease_until)
		VALUES(gen_random_uuid(),7001,$1,$2,'sending',3,NOW()+INTERVAL '1 minute')`, f.offer.SellerID, f.outbound); err != nil {
		t.Fatal(err)
	}
	repo := postgres.NewConversationRepo(f.db)
	recovered, err := repo.RecoverAbandonedClaims(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if recovered != 0 {
		t.Fatalf("live lease recovered: %d", recovered)
	}
	if status, _, _ := f.status(t); status != "sending" {
		t.Fatalf("live lease status=%q, want sending", status)
	}
	f.dispatch(t)
	if _, _, sent := f.status(t); sent != 0 {
		t.Fatalf("live claim was dispatched twice: %d", sent)
	}
	if _, err := f.db.Pool.Exec(ctx, `UPDATE outbound_exchanges SET lease_until=NOW()-INTERVAL '1 second' WHERE outbound_id=$1`, f.outbound); err != nil {
		t.Fatal(err)
	}
	if recovered, err = repo.RecoverAbandonedClaims(ctx); err != nil || recovered != 1 {
		t.Fatalf("expired lease recovered=%d err=%v", recovered, err)
	}
	if status, _, _ := f.status(t); status != "uncertain" {
		t.Fatalf("expired lease status=%q", status)
	}
}

// A crash may also leave a claim with no exchange row. The fallback only
// converts it after a bounded age, so an in-flight claim is never guessed at.
func TestSendingWithoutExchangeUsesAgedFallback(t *testing.T) {
	f := newOutboxFixture(t)
	ctx := context.Background()
	if _, err := f.db.Pool.Exec(ctx, `UPDATE outbound_messages
		SET status='sending',claimed_at=NOW(),send_started_at=NOW(),claim_generation=2 WHERE id=$1`, f.outbound); err != nil {
		t.Fatal(err)
	}
	repo := postgres.NewConversationRepo(f.db)
	if recovered, err := repo.RecoverAbandonedClaims(ctx); err != nil || recovered != 0 {
		t.Fatalf("fresh orphan claim recovered=%d err=%v", recovered, err)
	}
	if _, err := f.db.Pool.Exec(ctx, `UPDATE outbound_messages SET send_started_at=NOW()-INTERVAL '10 minutes' WHERE id=$1`, f.outbound); err != nil {
		t.Fatal(err)
	}
	if recovered, err := repo.RecoverAbandonedClaims(ctx); err != nil || recovered != 1 {
		t.Fatalf("aged orphan claim recovered=%d err=%v", recovered, err)
	}
	if status, _, _ := f.status(t); status != "uncertain" {
		t.Fatalf("aged orphan claim status=%q", status)
	}
}

// Repeated rate-limit refusals are provably unsent and retry under the same
// approval. The final refusal is exhausted and paused for review, never resent
// automatically, and the exchange row is reused rather than duplicated.
func TestFinalRetryExhaustionPausesWithoutResend(t *testing.T) {
	f := newOutboxFixture(t)
	ctx := context.Background()
	f.collector.mockClient.SetSendError(errors.New("FLOOD_WAIT_1"))
	for attempt := 1; attempt <= 3; attempt++ {
		if _, err := f.db.Pool.Exec(ctx, `UPDATE outbound_messages SET available_at=NOW() WHERE id=$1`, f.outbound); err != nil {
			t.Fatal(err)
		}
		f.dispatch(t)
		status, _, sent := f.status(t)
		want := "failed"
		if attempt == 3 {
			want = "exhausted"
		}
		if status != want || sent != 0 {
			t.Fatalf("attempt %d: status=%q want=%q sent=%d", attempt, status, want, sent)
		}
	}
	var attempts, exchanges int
	var conversationState string
	if err := f.db.Pool.QueryRow(ctx, `SELECT attempts FROM outbound_messages WHERE id=$1`, f.outbound).Scan(&attempts); err != nil {
		t.Fatal(err)
	}
	if err := f.db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM outbound_exchanges WHERE outbound_id=$1`, f.outbound).Scan(&exchanges); err != nil {
		t.Fatal(err)
	}
	if err := f.db.Pool.QueryRow(ctx, `SELECT state FROM conversations WHERE id=$1`, f.conversation.ID).Scan(&conversationState); err != nil {
		t.Fatal(err)
	}
	if attempts != 3 || exchanges != 1 || conversationState != "PAUSED" {
		t.Fatalf("exhaustion attempts=%d exchanges=%d state=%q", attempts, exchanges, conversationState)
	}
	f.collector.mockClient.SetSendError(nil)
	f.dispatch(t)
	if status, _, sent := f.status(t); sent != 0 || status != "exhausted" {
		t.Fatalf("exhausted prompt was resent: sent=%d status=%q", sent, status)
	}
}
