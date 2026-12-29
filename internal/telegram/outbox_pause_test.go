//go:build audit

package telegram

import (
	"context"
	"testing"
	"time"

	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/storage/postgres"
)

// Operator cancellation ends contact without claiming the seller declined and
// cancels queued work in the same transaction, so no later dispatch occurs.
func TestCancelBeforeDispatchStopsContactWithoutDecline(t *testing.T) {
	f := newOutboxFixture(t)
	ctx := context.Background()
	if err := postgres.NewConversationRepo(f.db).Cancel(ctx, f.conversation.ID); err != nil {
		t.Fatal(err)
	}
	status, _, sent := f.status(t)
	if status != "cancelled" || sent != 0 {
		t.Fatalf("cancel before dispatch: status=%q sent=%d", status, sent)
	}
	var state string
	if err := f.db.Pool.QueryRow(ctx, `SELECT state FROM conversations WHERE id=$1`, f.conversation.ID).Scan(&state); err != nil {
		t.Fatal(err)
	}
	if state != string(domain.ConvStateCancelled) {
		t.Fatalf("operator cancel state=%q, want CANCELLED", state)
	}
	f.dispatch(t)
	if _, _, sent = f.status(t); sent != 0 {
		t.Fatalf("cancelled conversation reached transport: %d", sent)
	}
	if _, err := postgres.NewConversationRepo(f.db).Resume(ctx, f.conversation.ID); err == nil {
		t.Fatal("cancelled conversation was resumed")
	}
}

// A pause before dispatch must cancel the queued prompt without a transport
// call. Resume revives exactly one never-sent prompt; a second resume is
// rejected and cannot duplicate the message.
func TestPauseBeforeDispatchRequeuesExactlyOnce(t *testing.T) {
	f := newOutboxFixture(t)
	ctx := context.Background()
	repo := postgres.NewConversationRepo(f.db)
	if err := repo.Pause(ctx, f.conversation.ID); err != nil {
		t.Fatal(err)
	}
	if status, _, sent := f.status(t); status != "cancelled" || sent != 0 {
		t.Fatalf("pause before dispatch: status=%q sent=%d", status, sent)
	}
	f.dispatch(t)
	if _, _, sent := f.status(t); sent != 0 {
		t.Fatalf("paused conversation reached transport: %d send(s)", sent)
	}
	resumed, err := repo.Resume(ctx, f.conversation.ID)
	if err != nil {
		t.Fatal(err)
	}
	if resumed.State != domain.ConvStateAwaitingConsent {
		t.Fatalf("resume state = %q, want AWAITING_CONSENT", resumed.State)
	}
	if status, _, sent := f.status(t); status != "queued" || sent != 0 {
		t.Fatalf("resume queue state: status=%q sent=%d", status, sent)
	}
	f.dispatch(t)
	status, messageID, sent := f.status(t)
	if status != "sent" || messageID <= 0 || sent != 1 {
		t.Fatalf("resumed dispatch: status=%q message_id=%d sent=%d", status, messageID, sent)
	}
	if _, err = repo.Resume(ctx, f.conversation.ID); err == nil {
		t.Fatal("second resume of a sent conversation was accepted")
	}
	f.dispatch(t)
	if _, _, sent = f.status(t); sent != 1 {
		t.Fatalf("second resume duplicated the send: %d", sent)
	}
}

// A pause issued while the transport call is in flight must not block on the
// slow network call. It records explicit in-flight uncertainty immediately; when
// the provider later returns explicit success, the delivered fact replaces that
// uncertainty without a second send. The conversation ends PAUSED, and after
// resume the delivered prompt remains the single exact reply target.
func TestPauseDuringSendRecordsDeliveredOutcome(t *testing.T) {
	f := newOutboxFixture(t)
	ctx := context.Background()
	started, release := make(chan struct{}), make(chan struct{})
	f.collector.mockClient.SetSendBlocker(started, release)
	released := false
	defer func() {
		if !released {
			close(release)
		}
	}()
	dispatchDone := make(chan error, 1)
	go func() { dispatchDone <- f.collector.dispatchOne(ctx) }()
	<-started
	pauseCtx, cancelPause := context.WithTimeout(ctx, 5*time.Second)
	defer cancelPause()
	if err := postgres.NewConversationRepo(f.db).Pause(pauseCtx, f.conversation.ID); err != nil {
		t.Fatalf("pause was blocked by in-flight transport: %v", err)
	}
	status, _, sent := f.status(t)
	if status != "uncertain" || sent != 0 {
		t.Fatalf("pause did not record explicit in-flight uncertainty: status=%q sent=%d", status, sent)
	}
	close(release)
	released = true
	if err := <-dispatchDone; err != nil {
		t.Fatal(err)
	}
	f.collector.mockClient.SetSendBlocker(nil, nil)
	var messageID int64
	status, messageID, sent = f.status(t)
	if status != "sent" || sent != 1 || messageID <= 0 {
		t.Fatalf("in-flight pause outcome: status=%q sent=%d message_id=%d", status, sent, messageID)
	}
	var conversationState, exchangeState string
	if err := f.db.Pool.QueryRow(ctx, `SELECT state FROM conversations WHERE id=$1`, f.conversation.ID).Scan(&conversationState); err != nil {
		t.Fatal(err)
	}
	if err := f.db.Pool.QueryRow(ctx, `SELECT state FROM outbound_exchanges WHERE outbound_id=$1`, f.outbound).Scan(&exchangeState); err != nil {
		t.Fatal(err)
	}
	if conversationState != "PAUSED" || exchangeState != "sent" {
		t.Fatalf("pause outcome conversation=%q exchange=%q", conversationState, exchangeState)
	}
	var uncertain int
	if err := f.db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM outbound_messages WHERE conversation_id=$1 AND status='uncertain'`, f.conversation.ID).Scan(&uncertain); err != nil {
		t.Fatal(err)
	}
	if uncertain != 0 {
		t.Fatalf("delivered prompt was abandoned as uncertain: %d", uncertain)
	}
	resumed, err := postgres.NewConversationRepo(f.db).Resume(ctx, f.conversation.ID)
	if err != nil {
		t.Fatal(err)
	}
	if resumed.State != domain.ConvStateWaitingForReply {
		t.Fatalf("resume after delivered pause = %q, want WAITING_FOR_REPLY", resumed.State)
	}
	bound, err := postgres.NewConversationRepo(f.db).FindBySentPrompt(ctx, 7001, f.offer.SellerID, messageID)
	if err != nil || bound == nil || bound.ID != f.conversation.ID {
		t.Fatalf("delivered prompt is not the exact reply target: bound=%+v err=%v", bound, err)
	}
}

// Cancelling during a send must not block on the slow network call. It records
// explicit in-flight uncertainty immediately, stops the exchange, and when the
// provider later returns explicit success records the delivered fact without a
// second send or a silent uncertain orphan.
func TestCancelDuringSendDoesNotDuplicate(t *testing.T) {
	f := newOutboxFixture(t)
	ctx := context.Background()
	started, release := make(chan struct{}), make(chan struct{})
	f.collector.mockClient.SetSendBlocker(started, release)
	released := false
	defer func() {
		if !released {
			close(release)
		}
	}()
	dispatchDone := make(chan error, 1)
	go func() { dispatchDone <- f.collector.dispatchOne(ctx) }()
	<-started
	cancelCtx, cancelCancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancelCancel()
	if err := postgres.NewConversationRepo(f.db).Cancel(cancelCtx, f.conversation.ID); err != nil {
		t.Fatalf("cancel was blocked by in-flight transport: %v", err)
	}
	status, _, sent := f.status(t)
	if status != "uncertain" || sent != 0 {
		t.Fatalf("cancel did not record explicit in-flight uncertainty: status=%q sent=%d", status, sent)
	}
	close(release)
	released = true
	if err := <-dispatchDone; err != nil {
		t.Fatal(err)
	}
	f.collector.mockClient.SetSendBlocker(nil, nil)
	status, _, sent = f.status(t)
	if status != "sent" || sent != 1 {
		t.Fatalf("cancel during send: status=%q sent=%d", status, sent)
	}
	var conversationState, exchangeState string
	var orphaned int
	if err := f.db.Pool.QueryRow(ctx, `SELECT state FROM conversations WHERE id=$1`, f.conversation.ID).Scan(&conversationState); err != nil {
		t.Fatal(err)
	}
	if err := f.db.Pool.QueryRow(ctx, `SELECT state FROM outbound_exchanges WHERE outbound_id=$1`, f.outbound).Scan(&exchangeState); err != nil {
		t.Fatal(err)
	}
	if err := f.db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM outbound_messages WHERE conversation_id=$1 AND status IN ('sending','uncertain')`, f.conversation.ID).Scan(&orphaned); err != nil {
		t.Fatal(err)
	}
	if conversationState != "CANCELLED" || exchangeState != "stopped" || orphaned != 0 {
		t.Fatalf("cancel outcome conversation=%q exchange=%q orphaned=%d", conversationState, exchangeState, orphaned)
	}
	f.dispatch(t)
	if _, _, sent = f.status(t); sent != 1 {
		t.Fatalf("cancel allowed another send: %d", sent)
	}
}

// An invalidation that lands between the claim commit and the pre-RPC fence
// must abort the provably-unsent claim under its generation, without a
// transport call and without fabricating a delivered outcome.
func TestClaimInvalidatedBeforeRPCAbortsUnsent(t *testing.T) {
	f := newOutboxFixture(t)
	ctx := context.Background()
	if _, err := f.db.Pool.Exec(ctx, `
		CREATE FUNCTION fence_update_gap() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			UPDATE telegram_sources SET reconciliation_required_at=NOW();
			RETURN NEW;
		END $$;
		CREATE TRIGGER fence_update_gap BEFORE UPDATE ON outbound_messages
		FOR EACH ROW WHEN (NEW.status='sending' AND OLD.status<>'sending')
		EXECUTE FUNCTION fence_update_gap();`); err != nil {
		t.Fatal(err)
	}
	f.dispatch(t)
	status, _, sent := f.status(t)
	if sent != 0 || status != "cancelled" {
		t.Fatalf("invalidated claim: status=%q sent=%d", status, sent)
	}
	var reason, exchange string
	if err := f.db.Pool.QueryRow(ctx, `SELECT COALESCE(cancel_reason,'') FROM outbound_messages WHERE id=$1`, f.outbound).Scan(&reason); err != nil {
		t.Fatal(err)
	}
	if err := f.db.Pool.QueryRow(ctx, `SELECT state FROM outbound_exchanges WHERE outbound_id=$1`, f.outbound).Scan(&exchange); err != nil {
		t.Fatal(err)
	}
	if reason != "claim_invalidated" || exchange != "failed" {
		t.Fatalf("aborted claim reason=%q exchange=%q", reason, exchange)
	}
}
