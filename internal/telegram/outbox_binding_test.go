//go:build audit

package telegram

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/perso/perso-mind/internal/config"
	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/storage/postgres"
)

type outboxFixture struct {
	db           *postgres.DB
	collector    *Collector
	owner        uuid.UUID
	source       *domain.TelegramSource
	offer        *domain.Offer
	interest     *domain.Interest
	conversation *domain.Conversation
	outbound     uuid.UUID
}

func newOutboxFixture(t *testing.T) *outboxFixture {
	t.Helper()
	dsn := os.Getenv("PERSO_AUDIT_DATABASE_URL")
	if dsn == "" {
		t.Skip("PERSO_AUDIT_DATABASE_URL unavailable")
	}
	if dsn != "postgres://postgres@127.0.0.1:55439/perso_audit?sslmode=disable" {
		t.Fatal("refusing non-audit PostgreSQL endpoint")
	}
	ctx := context.Background()
	admin, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	schema := "outbox_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	if _, err = admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = admin.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE")
		admin.Close()
	})
	pc, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	pc.ConnConfig.RuntimeParams["search_path"] = schema + ",public"
	pool, err := pgxpool.NewWithConfig(ctx, pc)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	db := &postgres.DB{Pool: pool}
	if err = db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	owner := uuid.New()
	if _, err = pool.Exec(ctx, "INSERT INTO users(id,username,role,active) VALUES($1,'outbox-buyer','buyer',true)", owner); err != nil {
		t.Fatal(err)
	}
	p := &domain.Product{ID: uuid.New(), Name: "Outbox sensor", NormalizedName: "outbox sensor", Category: "test"}
	if err = postgres.NewProductRepo(db).Create(ctx, p); err != nil {
		t.Fatal(err)
	}
	amount := int64(100)
	o := &domain.Offer{ProductID: &p.ID, SourceMessageID: "outbox", SellerID: 4242, Condition: domain.ConditionNew, Quantity: 1, PriceAmount: &amount, PriceCurrency: domain.CurrencyToman, PriceBasis: "unit", ListingStatus: domain.ListingStatusActive, SellerCity: "تهران"}
	if err = postgres.NewOfferRepo(db).Create(ctx, o); err != nil {
		t.Fatal(err)
	}
	source := &domain.TelegramSource{OwnerID: owner, TelegramPeerID: -1004242, Title: "outbox fixture", SourceType: domain.TelegramSourceTypeSupergroup, DetectedType: domain.TelegramSourceTypeSupergroup, IsActive: true, IngestionStatus: domain.IngestionStatusActive}
	if err = postgres.NewTelegramSourceRepo(db).Create(ctx, source); err != nil {
		t.Fatal(err)
	}
	if _, err = pool.Exec(ctx, "UPDATE offers SET source_id=$1 WHERE id=$2", source.ID, o.ID); err != nil {
		t.Fatal(err)
	}
	if _, err = pool.Exec(ctx, "INSERT INTO source_assignments(source_id,buyer_id) VALUES($1,$2)", source.ID, owner); err != nil {
		t.Fatal(err)
	}
	interest := &domain.Interest{UserID: owner, ProductID: p.ID, BuyEnabled: true}
	if err = postgres.NewInterestRepo(db).Create(ctx, interest); err != nil {
		t.Fatal(err)
	}
	if _, err = pool.Exec(ctx, `INSERT INTO source_permissions(source_id,purpose,retention_days,contact_basis,approved_by,expires_at)
		VALUES($1,'contact',30,'synthetic fixture consent',$2,NOW()+INTERVAL '30 days')`, source.ID, owner); err != nil {
		t.Fatal(err)
	}
	conversation := &domain.Conversation{ID: uuid.New(), OwnerID: &owner, OfferID: &o.ID, ProductID: &p.ID, SellerID: o.SellerID, State: domain.ConvStateAwaitingApproval}
	repo := postgres.NewConversationRepo(db)
	if err = repo.Create(ctx, conversation); err != nil {
		t.Fatal(err)
	}
	conversation, err = repo.ApproveConversation(ctx, conversation.ID, owner, false, 7001, "synthetic prompt")
	if err != nil {
		t.Fatal(err)
	}
	var outbound uuid.UUID
	if err = pool.QueryRow(ctx, `SELECT id FROM outbound_messages WHERE conversation_id=$1 ORDER BY created_at,id LIMIT 1`, conversation.ID).Scan(&outbound); err != nil {
		t.Fatal(err)
	}
	return &outboxFixture{db: db, collector: newOutboxCollector(t, db, 7001), owner: owner, source: source, offer: o, interest: interest, conversation: conversation, outbound: outbound}
}

// addQueuedBoundPrompt creates an independent, currently eligible, exact-bound
// contact prompt for the same source and seller. Mutation tests use it to prove
// authority changes cancel real authorized queued work, not merely an unbound
// synthetic row that dispatch would reject anyway.
func (f *outboxFixture) addQueuedBoundPrompt(t *testing.T, greeting string) (uuid.UUID, uuid.UUID) {
	t.Helper()
	ctx := context.Background()
	key := "second-" + uuid.NewString()
	amount := int64(100)
	o := &domain.Offer{ProductID: f.offer.ProductID, SourceID: &f.source.ID,
		SourceMessageID: "outbox-" + key, SourceItemKey: key,
		SourceRevisionAt: time.Now().UTC().Add(-time.Minute), SellerID: f.offer.SellerID,
		Brand: "Apple", Model: "Outbox sensor", Condition: domain.ConditionNew, Quantity: 1,
		PriceAmount: &amount, PriceCurrency: domain.CurrencyToman, PriceBasis: "unit",
		PriceConfidence: 0.9, ExtractionConfidence: 0.9, SellerCity: "تهران",
		ListingStatus: domain.ListingStatusActive}
	if err := postgres.NewOfferRepo(f.db).Create(ctx, o); err != nil {
		t.Fatal(err)
	}
	c := &domain.Conversation{ID: uuid.New(), OwnerID: &f.owner, OfferID: &o.ID,
		ProductID: f.offer.ProductID, SellerID: o.SellerID, State: domain.ConvStateAwaitingApproval}
	repo := postgres.NewConversationRepo(f.db)
	if err := repo.Create(ctx, c); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.ApproveConversation(ctx, c.ID, f.owner, false, 7001, greeting); err != nil {
		t.Fatal(err)
	}
	var outbound uuid.UUID
	if err := f.db.Pool.QueryRow(ctx, `SELECT id FROM outbound_messages
		WHERE conversation_id=$1 ORDER BY created_at DESC,id DESC LIMIT 1`, c.ID).Scan(&outbound); err != nil {
		t.Fatal(err)
	}
	return c.ID, outbound
}

func newOutboxCollector(t *testing.T, db *postgres.DB, account int64) *Collector {
	t.Helper()
	c, err := NewCollector(&config.Config{
		TelegramMockMode:          true,
		TelegramAccountID:         account,
		TelegramSessionDir:        t.TempDir(),
		TelegramSessionStorageKey: "outbox-audit-fixture-key",
		OutreachEnabled:           true,
	}, nil, nil, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	c.SetMarketplaceRepo(db)
	return c
}

func (f *outboxFixture) dispatch(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := f.collector.dispatchOne(ctx); err != nil {
		t.Fatalf("dispatch: %v", err)
	}
}

func (f *outboxFixture) status(t *testing.T) (string, int64, int) {
	t.Helper()
	var status string
	var messageID int64
	var sent int
	if err := f.db.Pool.QueryRow(context.Background(), "SELECT status,COALESCE(telegram_message_id,0) FROM outbound_messages WHERE id=$1", f.outbound).Scan(&status, &messageID); err != nil {
		t.Fatal(err)
	}
	sent = len(f.collector.mockClient.sentMsgs)
	return status, messageID, sent
}

func TestStopSerializesWithSendStart(t *testing.T) {
	f := newOutboxFixture(t)
	ctx := context.Background()
	// A second authorized queued prompt for the same seller must be
	// suppressed by the same stop transaction.
	_, second := f.addQueuedBoundPrompt(t, "second bound synthetic prompt")
	started, release := make(chan struct{}), make(chan struct{})
	f.collector.mockClient.SetSendBlocker(started, release)
	dispatchDone := make(chan error, 1)
	go func() { dispatchDone <- f.collector.dispatchOne(ctx) }()
	<-started
	stopDone := make(chan error, 1)
	go func() {
		stopDone <- postgres.NewSellerProfileRepo(f.db).RecordPeerStop(ctx, 7001, f.offer.SellerID, "explicit_stop")
	}()
	waitForAdvisoryWaiterKey(t, f.db, "7001:4242")
	assertNotCompleted(t, "seller stop", stopDone)
	close(release)
	if err := <-dispatchDone; err != nil {
		t.Fatal(err)
	}
	if err := <-stopDone; err != nil {
		t.Fatal(err)
	}
	status, _, sent := f.status(t)
	if sent != 1 || status != "sent" {
		t.Fatalf("in-flight send outcome: sent=%d status=%q", sent, status)
	}
	var conversationState, exchangeState, secondStatus string
	if err := f.db.Pool.QueryRow(ctx, `SELECT state FROM conversations WHERE id=$1`, f.conversation.ID).Scan(&conversationState); err != nil {
		t.Fatal(err)
	}
	if err := f.db.Pool.QueryRow(ctx, `SELECT state FROM outbound_exchanges WHERE outbound_id=$1`, f.outbound).Scan(&exchangeState); err != nil {
		t.Fatal(err)
	}
	if err := f.db.Pool.QueryRow(ctx, `SELECT status FROM outbound_messages WHERE id=$1`, second).Scan(&secondStatus); err != nil {
		t.Fatal(err)
	}
	if conversationState != "OPTED_OUT" || exchangeState != "stopped" || secondStatus != "cancelled" {
		t.Fatalf("stop outcome conversation=%q exchange=%q queued=%q", conversationState, exchangeState, secondStatus)
	}
	f.dispatch(t)
	if _, _, sent = f.status(t); sent != 1 {
		t.Fatalf("stop allowed another send: %d", sent)
	}
}

// Central halt is serialized with transport start. A send already inside the
// fake RPC is recorded once before SetHalt returns; a queued action cannot
// start after the committed halt.
func TestCentralHaltSerializesWithTransportStart(t *testing.T) {
	f := newOutboxFixture(t)
	ctx := context.Background()
	_, second := f.addQueuedBoundPrompt(t, "second bound synthetic prompt")
	started, release := make(chan struct{}), make(chan struct{})
	f.collector.mockClient.SetSendBlocker(started, release)
	dispatchDone := make(chan error, 1)
	go func() { dispatchDone <- f.collector.dispatchOne(ctx) }()
	<-started
	haltDone := make(chan error, 1)
	go func() {
		haltDone <- postgres.NewActionApprovalRepo(f.db).SetHalt(ctx, f.owner, true, "synthetic halt")
	}()
	waitForBoundaryWaiter(t, f.db)
	assertNotCompleted(t, "central halt", haltDone)
	close(release)
	if err := <-dispatchDone; err != nil {
		t.Fatal(err)
	}
	if err := <-haltDone; err != nil {
		t.Fatal(err)
	}
	status, messageID, sent := f.status(t)
	if status != "sent" || messageID <= 0 || sent != 1 {
		t.Fatalf("in-flight result after halt: status=%q message_id=%d sent=%d", status, messageID, sent)
	}
	// Release the same-peer conversation gate so the already-approved second
	// action reaches final eligibility and is cancelled by the committed halt.
	if _, err := f.db.Pool.Exec(ctx, `UPDATE outbound_exchanges SET state='stopped',lease_until=NULL WHERE outbound_id=$1`, f.outbound); err != nil {
		t.Fatal(err)
	}
	f.collector.mockClient.SetSendBlocker(nil, nil)
	restartedCollector := newOutboxCollector(t, f.db, 7001)
	if err := restartedCollector.dispatchOne(ctx); err != nil {
		t.Fatal(err)
	}
	var secondStatus string
	if err := f.db.Pool.QueryRow(ctx, `SELECT status FROM outbound_messages WHERE id=$1`, second).Scan(&secondStatus); err != nil {
		t.Fatal(err)
	}
	if secondStatus != "cancelled" || len(f.collector.mockClient.sentMsgs)+len(restartedCollector.mockClient.sentMsgs) != 1 {
		t.Fatalf("queued action crossed effective halt after restart: status=%q sends=%d", secondStatus, len(f.collector.mockClient.sentMsgs)+len(restartedCollector.mockClient.sentMsgs))
	}
}

// If halt wins while a claimed action is still waiting for the peer lock,
// final eligibility sees the committed halt and the fake sender is untouched.
func TestCentralHaltBeforeSendStartAbortsClaim(t *testing.T) {
	f := newOutboxFixture(t)
	ctx := context.Background()
	releasePeer, err := f.db.PeerLock(ctx, 7001, f.offer.SellerID)
	if err != nil {
		t.Fatal(err)
	}
	dispatchDone := make(chan error, 1)
	go func() { dispatchDone <- f.collector.dispatchOne(ctx) }()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		var state string
		if err = f.db.Pool.QueryRow(ctx, `SELECT status FROM outbound_messages WHERE id=$1`, f.outbound).Scan(&state); err != nil {
			t.Fatal(err)
		}
		if state == "sending" {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if err = postgres.NewActionApprovalRepo(f.db).SetHalt(ctx, f.owner, true, "synthetic halt before start"); err != nil {
		releasePeer.Release()
		t.Fatal(err)
	}
	releasePeer.Release()
	if err = <-dispatchDone; err != nil {
		t.Fatal(err)
	}
	status, _, sent := f.status(t)
	if status != "cancelled" || sent != 0 {
		t.Fatalf("halted claim reached transport: status=%q sends=%d", status, sent)
	}
}

func TestOutboxSendsOnlyFreshBoundApproval(t *testing.T) {
	f := newOutboxFixture(t)
	f.dispatch(t)
	status, messageID, sent := f.status(t)
	if sent != 1 || status != "sent" || messageID <= 0 {
		t.Fatalf("fresh approval: sent=%d status=%q message_id=%d", sent, status, messageID)
	}
	var exchange string
	if err := f.db.Pool.QueryRow(context.Background(), "SELECT state FROM outbound_exchanges WHERE outbound_id=$1", f.outbound).Scan(&exchange); err != nil || exchange != "sent" {
		t.Fatalf("exchange state=%q err=%v", exchange, err)
	}
}

func TestOutboxCancelsStaleApprovalWithoutSend(t *testing.T) {
	cases := []struct {
		name   string
		mutate string
	}{
		{"retired listing", "UPDATE offers SET listing_status='expired'"},
		{"changed revision", "UPDATE offers SET source_revision_at=NOW()+INTERVAL '1 hour'"},
		{"lowered cap", "UPDATE interests SET max_price_amount=50,version=version+1"},
		{"deactivated buyer", "UPDATE users SET active=false"},
		{"revoked assignment", "DELETE FROM source_assignments"},
		{"approval expired", "UPDATE conversations SET approval_expires_at=NOW()-INTERVAL '1 minute'"},
		{"missing contact permission", "DELETE FROM source_permissions"},
		{"seller cooldown", "INSERT INTO seller_profiles(seller_id,cooldown_until) VALUES(4242,NOW()+INTERVAL '1 day') ON CONFLICT(seller_id) DO UPDATE SET cooldown_until=EXCLUDED.cooldown_until"},
		{"approval purpose mismatch", "UPDATE conversations SET approval_purpose='price_clarification'"},
		{"seller stop", ""},
		{"paused conversation", "UPDATE conversations SET state='PAUSED'"},
		{"update reconciliation pending", "UPDATE telegram_sources SET reconciliation_required_at=NOW()"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newOutboxFixture(t)
			if tc.name == "seller stop" {
				if err := postgres.NewSellerProfileRepo(f.db).RecordPeerStop(context.Background(), 7001, f.offer.SellerID, "explicit_stop"); err != nil {
					t.Fatal(err)
				}
			} else if tc.mutate != "" {
				if _, err := f.db.Pool.Exec(context.Background(), tc.mutate); err != nil {
					t.Fatal(err)
				}
			}
			f.dispatch(t)
			status, _, sent := f.status(t)
			if sent != 0 {
				t.Fatalf("stale approval reached transport: %d send(s)", sent)
			}
			if tc.name == "paused conversation" {
				if status != "queued" {
					t.Fatalf("pause changed queue row to %q", status)
				}
				return
			}
			if status != "cancelled" {
				t.Fatalf("stale row status=%q, want cancelled", status)
			}
		})
	}
}

// The approval names its executor. A restarted gateway with another
// authenticated account must not inherit queued work, and the original account
// must still be able to send it.
func TestOutboxRejectsChangedAuthenticatedAccount(t *testing.T) {
	f := newOutboxFixture(t)
	f.collector = newOutboxCollector(t, f.db, 7002)
	f.dispatch(t)
	status, _, sent := f.status(t)
	if sent != 0 || status != "queued" {
		t.Fatalf("changed account sent=%d status=%q", sent, status)
	}
	f.collector = newOutboxCollector(t, f.db, 7001)
	f.dispatch(t)
	status, _, sent = f.status(t)
	if sent != 1 || status != "sent" {
		t.Fatalf("bound account sent=%d status=%q", sent, status)
	}
}

// A queued row whose approval now names another account is stale work, even
// when the row itself still carries the sender account.
func TestOutboxCancelsApprovalAccountMismatchWithoutSend(t *testing.T) {
	f := newOutboxFixture(t)
	if _, err := f.db.Pool.Exec(context.Background(),
		`UPDATE conversations SET approval_telegram_account_id=7002 WHERE id=$1`, f.conversation.ID); err != nil {
		t.Fatal(err)
	}
	f.dispatch(t)
	status, _, sent := f.status(t)
	if sent != 0 || status != "cancelled" {
		t.Fatalf("mismatched approval sent=%d status=%q", sent, status)
	}
}

// Approved terms are snapshotted. A changed price, quantity, currency, basis or
// pack size requires a fresh approval even if the source revision was not
// rewritten by the ingestion path.
func TestOutboxCancelsApprovedTermChangesWithoutSend(t *testing.T) {
	cases := []struct{ name, mutate string }{
		{"price", "UPDATE offers SET price_amount=101"},
		{"quantity", "UPDATE offers SET quantity=2"},
		{"pack size", "UPDATE offers SET pack_size=6"},
		{"currency", "UPDATE offers SET price_currency='IRR_RIAL'"},
		{"basis", "UPDATE offers SET price_basis='pack'"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newOutboxFixture(t)
			if _, err := f.db.Pool.Exec(context.Background(), tc.mutate); err != nil {
				t.Fatal(err)
			}
			f.dispatch(t)
			status, _, sent := f.status(t)
			if sent != 0 || status != "cancelled" {
				t.Fatalf("%s change sent=%d status=%q", tc.name, sent, status)
			}
		})
	}
}

// A retry keeps the account bound by the approval rather than reassigning it.
func TestOutboxRetryKeepsApprovedAccount(t *testing.T) {
	f := newOutboxFixture(t)
	if _, err := f.db.Pool.Exec(context.Background(),
		`UPDATE outbound_messages SET status='failed',attempts=1,last_error='synthetic rate limit' WHERE id=$1`, f.outbound); err != nil {
		t.Fatal(err)
	}
	f.dispatch(t)
	status, _, sent := f.status(t)
	if sent != 1 || status != "sent" {
		t.Fatalf("retry sent=%d status=%q", sent, status)
	}
	var account int64
	if err := f.db.Pool.QueryRow(context.Background(),
		`SELECT telegram_account_id FROM outbound_messages WHERE id=$1`, f.outbound).Scan(&account); err != nil {
		t.Fatal(err)
	}
	if account != 7001 {
		t.Fatalf("retry account=%d, want 7001", account)
	}
}

// A legacy approval is historical evidence. It cannot send, and resume returns
// it to operator review instead of reviving its prompt. A fresh approval then
// binds the current account and can send.
func TestLegacyApprovalNeedsFreshBindingBeforeSend(t *testing.T) {
	f := newOutboxFixture(t)
	ctx := context.Background()
	repo := postgres.NewConversationRepo(f.db)
	if _, err := f.db.Pool.Exec(ctx,
		`UPDATE conversations SET approval_legacy=true,approval_expires_at=NULL WHERE id=$1`, f.conversation.ID); err != nil {
		t.Fatal(err)
	}
	f.dispatch(t)
	status, _, sent := f.status(t)
	if sent != 0 || status != "cancelled" {
		t.Fatalf("legacy approval sent=%d status=%q", sent, status)
	}
	if err := repo.Pause(ctx, f.conversation.ID); err != nil {
		t.Fatal(err)
	}
	resumed, err := repo.Resume(ctx, f.conversation.ID)
	if err != nil {
		t.Fatal(err)
	}
	if resumed.State != domain.ConvStateAwaitingApproval {
		t.Fatalf("legacy resume state=%q, want AWAITING_APPROVAL", resumed.State)
	}
	if status, _, sent = f.status(t); sent != 0 || status != "cancelled" {
		t.Fatalf("legacy resume revived prompt: sent=%d status=%q", sent, status)
	}
	fresh, err := repo.ApproveConversation(ctx, f.conversation.ID, f.owner, false, 7001, "fresh synthetic prompt")
	if err != nil {
		t.Fatalf("fresh approval: %v", err)
	}
	if fresh.ApprovalTelegramAccountID != 7001 || fresh.ApprovalPeerID != f.offer.SellerID || fresh.ApprovalLegacy {
		t.Fatalf("fresh binding = account:%d peer:%d legacy:%v",
			fresh.ApprovalTelegramAccountID, fresh.ApprovalPeerID, fresh.ApprovalLegacy)
	}
	f.collector.mockClient.sentMsgs = nil
	f.dispatch(t)
	var freshStatus string
	if err := f.db.Pool.QueryRow(ctx, `SELECT status FROM outbound_messages
		WHERE conversation_id=$1 AND id<>$2 ORDER BY created_at DESC LIMIT 1`, f.conversation.ID, f.outbound).Scan(&freshStatus); err != nil {
		t.Fatal(err)
	}
	if freshStatus != "sent" {
		t.Fatalf("fresh approval prompt status=%q", freshStatus)
	}
}

// Contact-permission revocation takes the same peer lock as send start. A send
// already in the RPC records its outcome; every queued prompt is cancelled and
// no later transport call can occur.
func TestContactPermissionRevocationSerializesWithSendStart(t *testing.T) {
	f := newOutboxFixture(t)
	ctx := context.Background()
	_, second := f.addQueuedBoundPrompt(t, "second bound synthetic prompt")
	started, release := make(chan struct{}), make(chan struct{})
	f.collector.mockClient.SetSendBlocker(started, release)
	dispatchDone := make(chan error, 1)
	go func() { dispatchDone <- f.collector.dispatchOne(ctx) }()
	<-started
	revokeDone := make(chan error, 1)
	go func() {
		revokeDone <- postgres.NewSourcePermissionRepo(f.db).Revoke(ctx, f.source.ID, "contact")
	}()
	waitForAdvisoryWaiterKey(t, f.db, "7001:4242")
	assertNotCompleted(t, "contact permission revocation", revokeDone)
	close(release)
	if err := <-dispatchDone; err != nil {
		t.Fatal(err)
	}
	if err := <-revokeDone; err != nil {
		t.Fatal(err)
	}
	status, _, sent := f.status(t)
	if sent != 1 || status != "sent" {
		t.Fatalf("in-flight send outcome: sent=%d status=%q", sent, status)
	}
	var secondStatus string
	if err := f.db.Pool.QueryRow(ctx, `SELECT status FROM outbound_messages WHERE id=$1`, second).Scan(&secondStatus); err != nil {
		t.Fatal(err)
	}
	if secondStatus != "cancelled" {
		t.Fatalf("queued prompt after revocation=%q", secondStatus)
	}
	var responded *time.Time
	var exchange string
	if err := f.db.Pool.QueryRow(ctx, `SELECT responded_at FROM outbound_messages WHERE id=$1`, f.outbound).Scan(&responded); err != nil {
		t.Fatal(err)
	}
	if err := f.db.Pool.QueryRow(ctx, `SELECT state FROM outbound_exchanges WHERE outbound_id=$1`, f.outbound).Scan(&exchange); err != nil {
		t.Fatal(err)
	}
	if responded == nil || exchange != "expired" {
		t.Fatalf("revoked exchange responded=%v state=%q", responded, exchange)
	}
	f.collector.mockClient.sentMsgs = nil
	f.dispatch(t)
	if _, _, sent = f.status(t); sent != 0 {
		t.Fatalf("revoked permission allowed %d later send(s)", sent)
	}
}
