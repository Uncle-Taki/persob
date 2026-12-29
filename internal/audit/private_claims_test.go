//go:build audit

package audit_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/google/uuid"
	"github.com/gotd/td/tg"
	"github.com/perso/perso-mind/internal/config"
	"github.com/perso/perso-mind/internal/conversation"
	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/storage/postgres"
)

// TestPrivateClaimsStayConversationScoped replays the same-seller case that a
// different-seller fixture cannot cover: two buyers, one shared listing, one
// authenticated account. Their private answers must never overwrite the shared
// offer, must stay in separate conversation scopes, and only one live exchange
// may exist at a time.
func TestPrivateClaimsStayConversationScoped(t *testing.T) {
	ctx := context.Background()
	db := database(t, true)
	p := product(t, db, "Same seller claim sensor")
	o := offer(t, db, p, "-1007_1", 100, domain.CurrencyToman)

	const seller, account = int64(777), int64(9200)
	if _, err := db.Pool.Exec(ctx, `UPDATE offers SET seller_id=$1 WHERE id=$2`, seller, o.ID); err != nil {
		t.Fatal(err)
	}
	o.SellerID = seller

	source := &domain.TelegramSource{OwnerID: buyerID, TelegramPeerID: -1007001,
		Title: "claims fixture", SourceType: domain.TelegramSourceTypeSupergroup,
		DetectedType: domain.TelegramSourceTypeSupergroup, IsActive: true,
		IngestionStatus: domain.IngestionStatusActive}
	if err := postgres.NewTelegramSourceRepo(db).Create(ctx, source); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `UPDATE offers SET source_id=$1 WHERE id=$2`, source.ID, o.ID); err != nil {
		t.Fatal(err)
	}

	secondBuyer := uuid.New()
	steps := []struct {
		query string
		args  []any
	}{
		{`UPDATE users SET role='buyer',active=true WHERE id=$1`, []any{buyerID}},
		{`INSERT INTO users(id,username,role,active) VALUES($1,'claims_second','buyer',true)`, []any{secondBuyer}},
		{`INSERT INTO source_assignments(source_id,buyer_id) VALUES($1,$2)`, []any{source.ID, buyerID}},
		{`INSERT INTO source_assignments(source_id,buyer_id) VALUES($1,$2)`, []any{source.ID, secondBuyer}},
	}
	for _, step := range steps {
		if _, err := db.Pool.Exec(ctx, step.query, step.args...); err != nil {
			t.Fatal(err)
		}
	}
	grantContact(t, db, source.ID, buyerID)
	grantContact(t, db, source.ID, secondBuyer)

	interests := postgres.NewInterestRepo(db)
	for _, owner := range []uuid.UUID{buyerID, secondBuyer} {
		if err := interests.Create(ctx, &domain.Interest{UserID: owner, ProductID: p.ID, BuyEnabled: true}); err != nil {
			t.Fatal(err)
		}
	}

	repo := postgres.NewConversationRepo(db)
	makeConversation := func(owner uuid.UUID) *domain.Conversation {
		t.Helper()
		c := &domain.Conversation{ID: uuid.New(), OwnerID: &owner, OfferID: &o.ID, ProductID: &p.ID,
			SellerID: seller, State: domain.ConvStateAwaitingApproval,
			DraftKey:      owner.String() + ":777:listing_intake",
			MissingFields: []domain.MissingField{domain.FieldPrice, domain.FieldCity}, MaxQuestions: 3}
		if err := repo.Create(ctx, c); err != nil {
			t.Fatal(err)
		}
		approved, err := repo.ApproveConversation(ctx, c.ID, owner, false, account, "synthetic greeting")
		if err != nil {
			t.Fatal(err)
		}
		return approved
	}
	convA := makeConversation(buyerID)
	convB := makeConversation(secondBuyer)

	cfg := &config.Config{OutreachEnabled: true, ConversationMaxQuestions: 3}
	manager := conversation.NewManager(cfg, repo, nil, nil, nil, nil)
	router := conversation.NewInboundRouter(repo, manager, postgres.NewSellerProfileRepo(db), postgres.NewInboundQuarantineRepo(db))
	reply := func(messageID, replyTo int64, text string) *tg.Message {
		return &tg.Message{ID: int(messageID), PeerID: &tg.PeerUser{UserID: seller},
			FromID: &tg.PeerUser{UserID: seller}, Message: text,
			ReplyTo: &tg.MessageReplyHeader{ReplyToMsgID: int(replyTo), ReplyToPeerID: &tg.PeerUser{UserID: seller}}}
	}
	markSent := func(promptID uuid.UUID, telegramID int64) error {
		_, err := db.Pool.Exec(ctx, `UPDATE outbound_messages SET status='sent',telegram_message_id=$1,telegram_account_id=$2 WHERE id=$3`, telegramID, account, promptID)
		return err
	}
	promptUUID := func(conversationID uuid.UUID) uuid.UUID {
		t.Helper()
		var id uuid.UUID
		if err := db.Pool.QueryRow(ctx, `SELECT id FROM outbound_messages WHERE conversation_id=$1 AND status='queued' ORDER BY created_at DESC,id DESC LIMIT 1`, conversationID).Scan(&id); err != nil {
			t.Fatalf("queued prompt uuid: %v", err)
		}
		return id
	}

	// Buyer A's greeting is the one live exchange; buyer B's send cannot
	// become a second unanswered prompt for the same account and seller.
	greetingA := promptUUID(convA.ID)
	if err := markSent(greetingA, 9001); err != nil {
		t.Fatal(err)
	}
	greetingB := promptUUID(convB.ID)
	if _, err := db.Pool.Exec(ctx, `UPDATE outbound_messages SET status='sent',telegram_message_id=9002,telegram_account_id=$1 WHERE id=$2`, account, greetingB); err == nil {
		t.Fatal("second live exchange for the same account and seller was accepted")
	}

	if err := router.HandlePrivateMessage(ctx, account, reply(9101, 9001, "بله")); err != nil {
		t.Fatal(err)
	}
	pricePromptA := promptUUID(convA.ID)
	if err := markSent(pricePromptA, 9102); err != nil {
		t.Fatal(err)
	}
	if err := router.HandlePrivateMessage(ctx, account, reply(9103, 9102, "۱۲۳۴۵۶ تومان")); err != nil {
		t.Fatal(err)
	}
	cityPromptA := promptUUID(convA.ID)
	if err := markSent(cityPromptA, 9104); err != nil {
		t.Fatal(err)
	}
	if err := router.HandlePrivateMessage(ctx, account, reply(9105, 9104, "مشهد")); err != nil {
		t.Fatal(err)
	}
	_ = pricePromptA
	_ = cityPromptA

	currentA, err := repo.GetByID(ctx, convA.ID)
	if err != nil || currentA == nil {
		t.Fatalf("load A: %v", err)
	}
	if currentA.State != domain.ConvStateCompleted {
		t.Fatalf("A state = %s, want COMPLETED", currentA.State)
	}
	priceA, _ := currentA.CollectedData["price_amount"].(json.Number)
	if priceA.String() != "123456" {
		t.Fatalf("A private price = %v, want 123456", currentA.CollectedData["price_amount"])
	}
	if got := currentA.CollectedData["seller_city"]; got != "مشهد" {
		t.Fatalf("A private city = %v", got)
	}
	currentB, err := repo.GetByID(ctx, convB.ID)
	if err != nil || currentB == nil {
		t.Fatalf("load B: %v", err)
	}
	if len(currentB.CollectedData) != 0 {
		t.Fatalf("B received A's private answers: %v", currentB.CollectedData)
	}

	// The shared listing and its public price history are untouched.
	var offerPrice int64
	var offerCity string
	if err := db.Pool.QueryRow(ctx, `SELECT price_amount,COALESCE(seller_city,'') FROM offers WHERE id=$1`, o.ID).Scan(&offerPrice, &offerCity); err != nil {
		t.Fatal(err)
	}
	if offerPrice != 100 || offerCity != "تهران" {
		t.Fatalf("shared offer changed: price=%d city=%q", offerPrice, offerCity)
	}
	var observations int
	if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM price_observations WHERE offer_id=$1`, o.ID).Scan(&observations); err != nil {
		t.Fatal(err)
	}
	if observations != 1 {
		t.Fatalf("private answer created %d public price observations, want listing-only 1", observations)
	}

	var claimCount int
	if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM conversation_claims WHERE conversation_id=$1`, convA.ID).Scan(&claimCount); err != nil {
		t.Fatal(err)
	}
	if claimCount != 4 { // price_amount, price_currency, price_raw, seller_city
		t.Fatalf("A claims = %d, want 4", claimCount)
	}
	var claimValue json.RawMessage
	if err := db.Pool.QueryRow(ctx, `SELECT value FROM conversation_claims WHERE conversation_id=$1 AND field='price_amount'`, convA.ID).Scan(&claimValue); err != nil {
		t.Fatal(err)
	}
	if string(claimValue) != "123456" {
		t.Fatalf("A claim value = %s", claimValue)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM conversation_claims WHERE conversation_id=$1`, convB.ID).Scan(&claimCount); err != nil || claimCount != 0 {
		t.Fatalf("B claims = %d, %v", claimCount, err)
	}
	var provenanceAccount, provenancePeer int64
	if err := db.Pool.QueryRow(ctx, `SELECT telegram_account_id,peer_id FROM conversation_claims WHERE conversation_id=$1 AND field='price_amount'`, convA.ID).Scan(&provenanceAccount, &provenancePeer); err != nil {
		t.Fatal(err)
	}
	if provenanceAccount != account || provenancePeer != seller {
		t.Fatalf("claim provenance = %d/%d", provenanceAccount, provenancePeer)
	}

	// With A's exchange answered, B can start. Its divergent answer must remain
	// its own claim and still must not rewrite the shared listing.
	if _, err := db.Pool.Exec(ctx, `UPDATE outbound_messages SET status='sent',telegram_message_id=9002,telegram_account_id=$1 WHERE id=$2`, account, greetingB); err != nil {
		t.Fatalf("B send after A completed: %v", err)
	}
	if err := router.HandlePrivateMessage(ctx, account, reply(9201, 9002, "بله")); err != nil {
		t.Fatal(err)
	}
	promptB := promptUUID(convB.ID)
	if err := markSent(promptB, 9202); err != nil {
		t.Fatal(err)
	}
	if err := router.HandlePrivateMessage(ctx, account, reply(9203, 9202, "۵۰۰ تومان")); err != nil {
		t.Fatal(err)
	}
	currentB, err = repo.GetByID(ctx, convB.ID)
	if err != nil || currentB == nil {
		t.Fatalf("reload B: %v", err)
	}
	priceB, _ := currentB.CollectedData["price_amount"].(json.Number)
	if priceB.String() != "500" {
		t.Fatalf("B private price = %v", currentB.CollectedData["price_amount"])
	}
	if err := db.Pool.QueryRow(ctx, `SELECT price_amount,COALESCE(seller_city,'') FROM offers WHERE id=$1`, o.ID).Scan(&offerPrice, &offerCity); err != nil {
		t.Fatal(err)
	}
	if offerPrice != 100 || offerCity != "تهران" {
		t.Fatalf("B private answer changed shared offer: %d/%q", offerPrice, offerCity)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM conversation_claims WHERE conversation_id=$1 AND field='price_amount'`, convB.ID).Scan(&claimCount); err != nil || claimCount != 1 {
		t.Fatalf("B price claims = %d, %v", claimCount, err)
	}
	_ = promptB

	// A stop from the shared seller must suppress the other buyer atomically:
	// the open thread closes and no queued prompt for that seller survives.
	if err := postgres.NewSellerProfileRepo(db).RecordPeerStop(ctx, account, seller, "explicit_stop"); err != nil {
		t.Fatal(err)
	}
	for _, expected := range []struct {
		id    uuid.UUID
		state domain.ConversationState
	}{{convA.ID, domain.ConvStateCompleted}, {convB.ID, domain.ConvStateOptedOut}} {
		var got domain.ConversationState
		if err := db.Pool.QueryRow(ctx, `SELECT state FROM conversations WHERE id=$1`, expected.id).Scan(&got); err != nil {
			t.Fatal(err)
		}
		if got != expected.state {
			t.Fatalf("post-stop state for %s = %s, want %s", expected.id, got, expected.state)
		}
	}
	var livePrompts int
	if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM outbound_messages WHERE seller_id=$1 AND status IN ('queued','failed','sending')`, seller).Scan(&livePrompts); err != nil || livePrompts != 0 {
		t.Fatalf("stop left %d live prompts, %v", livePrompts, err)
	}
}
