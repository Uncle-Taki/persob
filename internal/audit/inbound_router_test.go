//go:build audit

package audit_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"testing"

	"github.com/google/uuid"
	"github.com/gotd/td/tg"
	"github.com/perso/perso-mind/internal/config"
	"github.com/perso/perso-mind/internal/conversation"
	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/storage/postgres"
)

func grantContact(t *testing.T, db *postgres.DB, sourceID, userID uuid.UUID) {
	t.Helper()
	if _, err := db.Pool.Exec(context.Background(), `INSERT INTO source_permissions(source_id,purpose,retention_days,contact_basis,approved_by,expires_at)
		VALUES($1,'contact',30,'synthetic fixture consent',$2,NOW()+INTERVAL '30 days')
		ON CONFLICT(source_id,purpose) DO UPDATE SET revoked_at=NULL,expires_at=EXCLUDED.expires_at`, sourceID, userID); err != nil {
		t.Fatal(err)
	}
}

type routerFixture struct {
	db       *postgres.DB
	repo     *postgres.ConversationRepo
	manager  *conversation.Manager
	router   *conversation.InboundRouter
	seller   int64
	account  int64
	conv     *domain.Conversation
	promptID int64
}

func newRouterFixture(t *testing.T, db *postgres.DB, name string, seller, account, promptID int64) *routerFixture {
	t.Helper()
	ctx := context.Background()
	p := product(t, db, name)
	o := offer(t, db, p, "router_"+name, 100, domain.CurrencyToman)
	if _, err := db.Pool.Exec(ctx, "UPDATE offers SET seller_id=$1 WHERE id=$2", seller, o.ID); err != nil {
		t.Fatal(err)
	}
	o.SellerID = seller
	source := &domain.TelegramSource{OwnerID: buyerID, TelegramPeerID: -1005001,
		Title: name, SourceType: domain.TelegramSourceTypeSupergroup,
		DetectedType: domain.TelegramSourceTypeSupergroup, IsActive: true,
		IngestionStatus: domain.IngestionStatusActive}
	if err := postgres.NewTelegramSourceRepo(db).Create(ctx, source); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, "UPDATE users SET role='buyer',active=true WHERE id=$1", buyerID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, "INSERT INTO source_assignments(source_id,buyer_id) VALUES($1,$2)", source.ID, buyerID); err != nil {
		t.Fatal(err)
	}
	grantContact(t, db, source.ID, buyerID)
	if _, err := db.Pool.Exec(ctx, "UPDATE offers SET source_id=$1 WHERE id=$2", source.ID, o.ID); err != nil {
		t.Fatal(err)
	}
	if err := postgres.NewInterestRepo(db).Create(ctx, &domain.Interest{UserID: buyerID, ProductID: p.ID, BuyEnabled: true}); err != nil {
		t.Fatal(err)
	}
	repo := postgres.NewConversationRepo(db)
	c := &domain.Conversation{ID: uuid.New(), OwnerID: &buyerID, OfferID: &o.ID, ProductID: &p.ID, SellerID: seller, State: domain.ConvStateAwaitingApproval}
	if err := repo.Create(ctx, c); err != nil {
		t.Fatal(err)
	}
	approved, err := repo.ApproveConversation(ctx, c.ID, buyerID, false, account, "synthetic prompt")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `UPDATE outbound_messages SET status='sent',telegram_message_id=$1,telegram_account_id=$2
		WHERE conversation_id=$3 AND status='queued'`, promptID, account, approved.ID); err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{OutreachEnabled: true, ConversationMaxQuestions: 3}
	manager := conversation.NewManager(cfg, repo, nil, nil, nil, nil)
	return &routerFixture{
		db: db, repo: repo, manager: manager,
		router:   conversation.NewInboundRouter(repo, manager, postgres.NewSellerProfileRepo(db), postgres.NewInboundQuarantineRepo(db)),
		seller:   seller,
		account:  account,
		conv:     approved,
		promptID: promptID,
	}
}

func (f *routerFixture) reply(messageID int, replyTo int, text string) *tg.Message {
	return &tg.Message{
		ID:      messageID,
		PeerID:  &tg.PeerUser{UserID: f.seller},
		FromID:  &tg.PeerUser{UserID: f.seller},
		Message: text,
		ReplyTo: &tg.MessageReplyHeader{ReplyToMsgID: replyTo, ReplyToPeerID: &tg.PeerUser{UserID: f.seller}},
	}
}

func (f *routerFixture) state(t *testing.T) (domain.ConversationState, int64) {
	t.Helper()
	var state domain.ConversationState
	var version int64
	if err := f.db.Pool.QueryRow(context.Background(), "SELECT state,version FROM conversations WHERE id=$1", f.conv.ID).Scan(&state, &version); err != nil {
		t.Fatal(err)
	}
	return state, version
}

func (f *routerFixture) quarantineReason(t *testing.T, messageID int64) string {
	t.Helper()
	var reason string
	if err := f.db.Pool.QueryRow(context.Background(), "SELECT reason FROM inbound_quarantine WHERE telegram_account_id=$1 AND peer_id=$2 AND message_id=$3", f.account, f.seller, messageID).Scan(&reason); err != nil {
		t.Fatal(err)
	}
	return reason
}

func TestInboundRouterQuarantinesUnknownAndPreSendReplies(t *testing.T) {
	ctx := context.Background()
	db := database(t, true)
	f := newRouterFixture(t, db, "Router unknown sensor", 123, 9100, 101)
	if _, err := db.Pool.Exec(ctx, `UPDATE outbound_messages SET status='queued',telegram_message_id=101,telegram_account_id=9100 WHERE conversation_id=$1`, f.conv.ID); err != nil {
		t.Fatal(err)
	}
	state, version := f.state(t)
	before := f.reply(201, 101, "pre-send answer")
	if err := f.router.HandlePrivateMessage(ctx, f.account, before); err != nil {
		t.Fatal(err)
	}
	if got := f.quarantineReason(t, 201); got != "unmatched_sent_prompt" {
		t.Fatalf("pre-send quarantine reason = %q", got)
	}
	unknown := f.reply(202, 999, "unknown prompt answer")
	if err := f.router.HandlePrivateMessage(ctx, f.account, unknown); err != nil {
		t.Fatal(err)
	}
	if got := f.quarantineReason(t, 202); got != "unmatched_sent_prompt" {
		t.Fatalf("unknown prompt quarantine reason = %q", got)
	}
	afterState, afterVersion := f.state(t)
	if afterState != state || afterVersion != version {
		t.Fatalf("ambiguous reply changed conversation: %s/%d -> %s/%d", state, version, afterState, afterVersion)
	}
	var receipts int
	if err := db.Pool.QueryRow(ctx, "SELECT COUNT(*) FROM inbound_receipts WHERE conversation_id=$1", f.conv.ID).Scan(&receipts); err != nil || receipts != 0 {
		t.Fatalf("ambiguous reply persisted a receipt: %d, %v", receipts, err)
	}
	var digest string
	if err := db.Pool.QueryRow(ctx, "SELECT payload_sha256 FROM inbound_quarantine WHERE telegram_account_id=$1 AND peer_id=$2 AND message_id=202", f.account, f.seller).Scan(&digest); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte(unknown.Message))
	if digest != hex.EncodeToString(sum[:]) {
		t.Fatalf("quarantine digest = %q, want body hash", digest)
	}
}

func TestInboundRouterRequiresVerifiedExactPeer(t *testing.T) {
	ctx := context.Background()
	db := database(t, true)
	f := newRouterFixture(t, db, "Router identity sensor", 123, 9100, 101)
	state, version := f.state(t)
	assertUntouched := func() {
		t.Helper()
		afterState, afterVersion := f.state(t)
		if afterState != state || afterVersion != version {
			t.Fatalf("rejected update changed conversation: %s/%d -> %s/%d", state, version, afterState, afterVersion)
		}
		var receipts int
		if err := db.Pool.QueryRow(ctx, "SELECT COUNT(*) FROM inbound_receipts WHERE conversation_id=$1", f.conv.ID).Scan(&receipts); err != nil || receipts != 0 {
			t.Fatalf("rejected update persisted a receipt: %d, %v", receipts, err)
		}
	}

	// An answer must come from the authenticated account that sent the prompt.
	wrongAccount := f.reply(401, 101, "بله")
	if err := f.router.HandlePrivateMessage(ctx, 9200, wrongAccount); err != nil {
		t.Fatal(err)
	}
	var reason string
	if err := db.Pool.QueryRow(ctx, "SELECT reason FROM inbound_quarantine WHERE telegram_account_id=9200 AND peer_id=$1 AND message_id=401", f.seller).Scan(&reason); err != nil || reason != "unmatched_sent_prompt" {
		t.Fatalf("wrong-account reason = %q, %v", reason, err)
	}
	assertUntouched()

	// A different peer cannot claim the prompt by quoting its message id.
	wrongPeer := &tg.Message{ID: 402, PeerID: &tg.PeerUser{UserID: 456}, FromID: &tg.PeerUser{UserID: 456},
		Message: "بله", ReplyTo: &tg.MessageReplyHeader{ReplyToMsgID: 101, ReplyToPeerID: &tg.PeerUser{UserID: 456}}}
	if err := f.router.HandlePrivateMessage(ctx, f.account, wrongPeer); err != nil {
		t.Fatal(err)
	}
	if err := db.Pool.QueryRow(ctx, "SELECT reason FROM inbound_quarantine WHERE telegram_account_id=$1 AND peer_id=456 AND message_id=402", f.account).Scan(&reason); err != nil || reason != "unmatched_sent_prompt" {
		t.Fatalf("wrong-peer reason = %q, %v", reason, err)
	}
	assertUntouched()

	// A private update whose visible peer and claimed sender disagree is
	// spoofed input, regardless of any reply header.
	spoofed := f.reply(403, 101, "بله")
	spoofed.FromID = &tg.PeerUser{UserID: 789}
	if err := f.router.HandlePrivateMessage(ctx, f.account, spoofed); err != nil {
		t.Fatal(err)
	}
	if got := f.quarantineReason(t, 403); got != "sender_mismatch" {
		t.Fatalf("spoofed sender reason = %q", got)
	}
	assertUntouched()

	// The quoted message must belong to the same peer conversation.
	wrongReplyPeer := f.reply(404, 101, "بله")
	wrongReplyPeer.ReplyTo = &tg.MessageReplyHeader{ReplyToMsgID: 101, ReplyToPeerID: &tg.PeerUser{UserID: 456}}
	if err := f.router.HandlePrivateMessage(ctx, f.account, wrongReplyPeer); err != nil {
		t.Fatal(err)
	}
	if got := f.quarantineReason(t, 404); got != "reply_peer_mismatch" {
		t.Fatalf("reply peer reason = %q", got)
	}
	assertUntouched()

	// Without a reply header there is no exact prompt correlation.
	noHeader := f.reply(405, 101, "بله")
	noHeader.ReplyTo = nil
	if err := f.router.HandlePrivateMessage(ctx, f.account, noHeader); err != nil {
		t.Fatal(err)
	}
	if got := f.quarantineReason(t, 405); got != "missing_reply_header" {
		t.Fatalf("missing header reason = %q", got)
	}
	assertUntouched()

	// Missing FromID is never verified as an answer, even if the peer field is
	// a plausible user and the prompt id matches.
	missingFrom := f.reply(406, 101, "بله")
	missingFrom.FromID = nil
	if err := f.router.HandlePrivateMessage(ctx, f.account, missingFrom); err != nil {
		t.Fatal(err)
	}
	if got := f.quarantineReason(t, 406); got != "unverified_sender" {
		t.Fatalf("missing FromID reason = %q", got)
	}
	assertUntouched()

	// Without an authenticated account nothing is routed or stored.
	if err := f.router.HandlePrivateMessage(ctx, 0, f.reply(407, 101, "بله")); err == nil {
		t.Fatal("unauthenticated account was accepted")
	}
	assertUntouched()
}

func TestStopPersistsWithoutThreadOrProfileAndSuppressesAllBuyers(t *testing.T) {
	ctx := context.Background()
	db := database(t, true)
	const seller, account = int64(777), int64(9100)
	second := uuid.New()
	if _, err := db.Pool.Exec(ctx, "INSERT INTO users(id,username,role,active) VALUES($1,'second-stop-buyer','buyer',true)", second); err != nil {
		t.Fatal(err)
	}
	repo := postgres.NewConversationRepo(db)
	ids := []uuid.UUID{}
	for _, owner := range []uuid.UUID{buyerID, second} {
		c := &domain.Conversation{ID: uuid.New(), OwnerID: &owner, SellerID: seller, State: domain.ConvStateAwaitingApproval}
		if err := repo.Create(ctx, c); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Pool.Exec(ctx, `INSERT INTO outbound_messages(id,conversation_id,seller_id,text,telegram_account_id)
			VALUES($1,$2,$3,'synthetic suppressed prompt',$4)`, uuid.New(), c.ID, seller, account); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, c.ID)
	}
	router := conversation.NewInboundRouter(repo, nil, postgres.NewSellerProfileRepo(db), postgres.NewInboundQuarantineRepo(db))
	// No seller profile, no active thread, and no verified FromID: the
	// authenticated private peer is still enough to record suppression.
	stop := &tg.Message{ID: 1, PeerID: &tg.PeerUser{UserID: seller}, Message: "stop"}
	if err := router.HandlePrivateMessage(ctx, account, stop); err != nil {
		t.Fatal(err)
	}
	sellers := postgres.NewSellerProfileRepo(db)
	stopped, err := sellers.IsPeerStopped(ctx, account, seller)
	if err != nil || !stopped {
		t.Fatalf("stop without a thread was not durable: %v %v", stopped, err)
	}
	var profile bool
	if err := db.Pool.QueryRow(ctx, "SELECT opted_out FROM seller_profiles WHERE seller_id=$1", seller).Scan(&profile); err != nil || !profile {
		t.Fatalf("seller profile suppression = %v, %v", profile, err)
	}
	for _, id := range ids {
		var state, status string
		if err := db.Pool.QueryRow(ctx, "SELECT state FROM conversations WHERE id=$1", id).Scan(&state); err != nil {
			t.Fatal(err)
		}
		if err := db.Pool.QueryRow(ctx, "SELECT status FROM outbound_messages WHERE conversation_id=$1", id).Scan(&status); err != nil {
			t.Fatal(err)
		}
		if state != "OPTED_OUT" || status != "cancelled" {
			t.Fatalf("stop left conversation=%s message=%s", state, status)
		}
	}
	var quarantined, receipts int
	if err := db.Pool.QueryRow(ctx, "SELECT COUNT(*) FROM inbound_quarantine WHERE peer_id=$1", seller).Scan(&quarantined); err != nil || quarantined != 0 {
		t.Fatalf("stop body quarantined: %d, %v", quarantined, err)
	}
	if err := db.Pool.QueryRow(ctx, "SELECT COUNT(*) FROM inbound_receipts WHERE peer_id=$1", seller).Scan(&receipts); err != nil || receipts != 0 {
		t.Fatalf("stop stored as a receipt: %d, %v", receipts, err)
	}
	if err := router.HandlePrivateMessage(ctx, account, stop); err != nil {
		t.Fatalf("duplicate stop was not idempotent: %v", err)
	}
}

func TestInboundRouterBindsOnceAndQuarantinesReplay(t *testing.T) {
	ctx := context.Background()
	db := database(t, true)
	f := newRouterFixture(t, db, "Router replay sensor", 123, 9100, 101)
	first := f.reply(201, 101, "بله")
	if err := f.router.HandlePrivateMessage(ctx, f.account, first); err != nil {
		t.Fatal(err)
	}
	state, version := f.state(t)
	if state != domain.ConvStateCompleted {
		t.Fatalf("reply did not advance the correct thread: %s", state)
	}
	var receipts int
	if err := db.Pool.QueryRow(ctx, "SELECT COUNT(*) FROM inbound_receipts WHERE conversation_id=$1", f.conv.ID).Scan(&receipts); err != nil || receipts != 1 {
		t.Fatalf("receipts = %d, %v", receipts, err)
	}
	var responded bool
	if err := db.Pool.QueryRow(ctx, "SELECT responded_at IS NOT NULL FROM outbound_messages WHERE conversation_id=$1", f.conv.ID).Scan(&responded); err != nil || !responded {
		t.Fatalf("prompt not marked answered: %v %v", responded, err)
	}
	replay := f.reply(201, 101, "بله")
	if err := f.router.HandlePrivateMessage(ctx, f.account, replay); err != nil {
		t.Fatal(err)
	}
	if got := f.quarantineReason(t, 201); got != "unmatched_sent_prompt" {
		t.Fatalf("replay quarantine reason = %q", got)
	}
	afterState, afterVersion := f.state(t)
	if afterState != state || afterVersion != version {
		t.Fatalf("replay changed conversation: %s/%d -> %s/%d", state, version, afterState, afterVersion)
	}
	if err := db.Pool.QueryRow(ctx, "SELECT COUNT(*) FROM inbound_receipts WHERE conversation_id=$1", f.conv.ID).Scan(&receipts); err != nil || receipts != 1 {
		t.Fatalf("replay persisted an extra receipt: %d, %v", receipts, err)
	}
}

func TestInboundRouterHonorsStopBeforeRoutingAcrossPausedThreads(t *testing.T) {
	ctx := context.Background()
	db := database(t, true)
	f := newRouterFixture(t, db, "Router stop sensor", 123, 9100, 101)
	// A paused thread must not hide a stop; the stop is recorded regardless of
	// conversation state and without retaining the message body.
	if _, err := db.Pool.Exec(ctx, "UPDATE conversations SET state='PAUSED' WHERE id=$1", f.conv.ID); err != nil {
		t.Fatal(err)
	}
	stop := &tg.Message{ID: 301, PeerID: &tg.PeerUser{UserID: f.seller}, Message: "stop", ReplyTo: &tg.MessageReplyHeader{ReplyToMsgID: 101}}
	if err := f.router.HandlePrivateMessage(ctx, f.account, stop); err != nil {
		t.Fatal(err)
	}
	sellers := postgres.NewSellerProfileRepo(db)
	stopped, err := sellers.IsPeerStopped(ctx, f.account, f.seller)
	if err != nil || !stopped {
		t.Fatalf("stop was not durable: %v %v", stopped, err)
	}
	if err := f.router.HandlePrivateMessage(ctx, f.account, stop); err != nil {
		t.Fatalf("duplicate stop was not idempotent: %v", err)
	}
	var quarantined, receipts int
	if err := db.Pool.QueryRow(ctx, "SELECT COUNT(*) FROM inbound_quarantine WHERE telegram_account_id=$1 AND peer_id=$2", f.account, f.seller).Scan(&quarantined); err != nil || quarantined != 0 {
		t.Fatalf("stop body was quarantined: %d, %v", quarantined, err)
	}
	if err := db.Pool.QueryRow(ctx, "SELECT COUNT(*) FROM inbound_receipts WHERE conversation_id=$1", f.conv.ID).Scan(&receipts); err != nil || receipts != 0 {
		t.Fatalf("stop was routed as an answer: %d, %v", receipts, err)
	}
	// Reopening or a new reply cannot resume outreach for this peer.
	if _, err := db.Pool.Exec(ctx, "UPDATE conversations SET state='ACTIVE' WHERE id=$1", f.conv.ID); err != nil {
		t.Fatal(err)
	}
	state, version := f.state(t)
	if err := f.router.HandlePrivateMessage(ctx, f.account, f.reply(302, 101, "بله")); err != nil {
		t.Fatal(err)
	}
	if got := f.quarantineReason(t, 302); got != "unmatched_sent_prompt" {
		t.Fatalf("stopped peer reply quarantine reason = %q", got)
	}
	afterState, afterVersion := f.state(t)
	if afterState != state || afterVersion != version {
		t.Fatalf("stopped peer changed conversation: %s/%d -> %s/%d", state, version, afterState, afterVersion)
	}
}
