//go:build audit

package audit_test

import (
	"context"
	"fmt"
	"github.com/google/uuid"
	"github.com/perso/perso-mind/internal/config"
	"github.com/perso/perso-mind/internal/conversation"
	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/llm"
	"github.com/perso/perso-mind/internal/storage/postgres"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestNewerOfferRevisionWinsAndReplaysDoNotDuplicate(t *testing.T) {
	db := database(t, true)
	p := product(t, db, "iPhone 15 Pro")
	repo := postgres.NewOfferRepo(db)
	o := offer(t, db, p, "revision", 100, domain.CurrencyToman)
	now := time.Now().UTC()
	o.SourceRevisionAt = now
	amount := int64(200)
	o.PriceAmount = &amount
	if err := repo.Create(context.Background(), o); err != nil {
		t.Fatal(err)
	}
	old := *o
	old.SourceRevisionAt = now.Add(-time.Hour)
	price := int64(50)
	old.PriceAmount = &price
	if err := repo.Create(context.Background(), &old); err != nil {
		t.Fatal(err)
	}
	if old.Applied {
		t.Fatal("stale revision applied")
	}
	if err := repo.Create(context.Background(), o); err != nil {
		t.Fatal(err)
	}
	stored, err := repo.GetByID(context.Background(), o.ID)
	if err != nil || *stored.PriceAmount != 200 {
		t.Fatalf("newer revision lost: %v %+v", err, stored)
	}
	var count int
	db.Pool.QueryRow(context.Background(), "SELECT COUNT(*) FROM price_observations WHERE offer_id=$1", o.ID).Scan(&count)
	if count != 2 {
		t.Fatalf("history count=%d want 2", count)
	}
}
func TestConversationConsentAndValidatedAnswersSurviveReload(t *testing.T) {
	ctx := context.Background()
	db := database(t, true)
	p := product(t, db, "iPhone")
	o := offer(t, db, p, "intake", 100, domain.CurrencyToman)
	o.OwnerID = &buyerID
	source := &domain.TelegramSource{OwnerID: buyerID, TelegramPeerID: -1002001,
		Title: "intake fixture", SourceType: domain.TelegramSourceTypeSupergroup,
		DetectedType: domain.TelegramSourceTypeSupergroup, IsActive: true,
		IngestionStatus: domain.IngestionStatusActive}
	if err := postgres.NewTelegramSourceRepo(db).Create(ctx, source); err != nil {
		t.Fatal(err)
	}
	grantContact(t, db, source.ID, buyerID)
	if _, err := db.Pool.Exec(ctx, "INSERT INTO source_assignments(source_id,buyer_id) VALUES($1,$2)", source.ID, buyerID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, "UPDATE users SET role='buyer', active=true WHERE id=$1", buyerID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, "UPDATE offers SET source_id=$1 WHERE id=$2", source.ID, o.ID); err != nil {
		t.Fatal(err)
	}
	if err := postgres.NewInterestRepo(db).Create(ctx, &domain.Interest{UserID: buyerID, ProductID: p.ID, BuyEnabled: true}); err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{OutreachEnabled: true, ConversationMaxQuestions: 3, OperatorUserID: buyerID.String(), TelegramAccountID: 9200}
	repo := postgres.NewConversationRepo(db)
	manager := conversation.NewManager(cfg, repo, nil, postgres.NewAuditRepo(db), nil, llm.NewMockProvider())
	c, err := manager.InitConversation(ctx, o, []domain.MissingField{domain.FieldPrice})
	if err != nil {
		t.Fatal(err)
	}
	if err = manager.Approve(ctx, c.ID, buyerID); err != nil {
		t.Fatal(err)
	}
	if err = manager.Approve(ctx, c.ID, buyerID); err == nil {
		t.Fatal("duplicate approval was accepted")
	}
	if _, err = manager.HandleIncomingSellerMessage(postgres.WithInboundAccount(ctx, 9200, o.SellerID, 1, "بله"), c.ID, "بله"); err != nil {
		t.Fatal(err)
	}
	loaded, _ := repo.GetByID(ctx, c.ID)
	if !loaded.ConsentGranted || loaded.State != domain.ConvStateWaitingForReply {
		t.Fatalf("consent not durable: %+v", loaded)
	}
	if _, err = manager.HandleIncomingSellerMessage(postgres.WithInboundAccount(ctx, 9200, o.SellerID, 2, "نمی‌دانم"), c.ID, "نمی‌دانم"); err != nil {
		t.Fatal(err)
	}
	loaded, _ = repo.GetByID(ctx, c.ID)
	if len(loaded.MissingFields) != 1 {
		t.Fatal("invalid answer removed a missing field")
	}
	if _, err = manager.HandleIncomingSellerMessage(postgres.WithInboundAccount(ctx, 9200, o.SellerID, 3, "۲۰۰ تومان"), c.ID, "۲۰۰ تومان"); err != nil {
		t.Fatal(err)
	}
	loaded, _ = repo.GetByID(ctx, c.ID)
	stored, _ := postgres.NewOfferRepo(db).GetByID(ctx, o.ID)
	if loaded.State != domain.ConvStateCompleted {
		t.Fatalf("intake did not complete: %+v", loaded)
	}
	// A private seller answer is conversation-scoped evidence, not a public
	// listing mutation. The shared offer keeps its published price.
	if stored.PriceAmount == nil || *stored.PriceAmount != 100 {
		t.Fatalf("private intake rewrote the shared offer: %+v", stored)
	}
	var claims int
	var claimValue string
	if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM conversation_claims WHERE conversation_id=$1 AND field='price_amount'`, c.ID).Scan(&claims); err != nil {
		t.Fatal(err)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT value::text FROM conversation_claims WHERE conversation_id=$1 AND field='price_amount'`, c.ID).Scan(&claimValue); err != nil {
		t.Fatal(err)
	}
	if claims != 1 || claimValue != "200" {
		t.Fatalf("private price claim = %d/%s, want one 200", claims, claimValue)
	}
	history, err := repo.QueueHistory(ctx, c.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(history) < 4 {
		t.Fatalf("inbound/outbound history missing: %+v", history)
	}
}
func TestStatisticsIncludeMoreThanFiveHundredEligibleListings(t *testing.T) {
	ctx := context.Background()
	db := database(t, true)
	p := product(t, db, "iPhone")
	_, err := db.Pool.Exec(ctx, `INSERT INTO offers(product_id,source_message_id,seller_id,price_amount) SELECT $1,'bulk_'||n,123,n FROM generate_series(1,600)n`, p.ID)
	if err != nil {
		t.Fatal(err)
	}
	offers, err := postgres.NewOfferRepo(db).GetActiveOffersByProductID(ctx, p.ID)
	if err != nil || len(offers) != 600 {
		t.Fatalf("population truncated: %d %v", len(offers), err)
	}
}
func TestOfferConstraintsRejectInvalidValues(t *testing.T) {
	db := database(t, true)
	for i, sql := range []string{`INSERT INTO offers(source_message_id,seller_id,price_amount) VALUES('%d',1,-1)`, `INSERT INTO offers(source_message_id,seller_id,quantity) VALUES('%d',1,-1)`} {
		if _, err := db.Pool.Exec(context.Background(), fmt.Sprintf(sql, i)); err == nil {
			t.Fatal("invalid offer accepted")
		}
	}
}

func TestUpgradeAdoptsExistingSchemaWithoutLosingOffers(t *testing.T) {
	ctx := context.Background()
	db := database(t, false)
	for _, file := range []string{"001_initial_schema.sql", "002_telegram_sources_and_marketplace.sql"} {
		sql, err := os.ReadFile("../storage/postgres/migrations/" + file)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = db.Pool.Exec(ctx, string(sql)); err != nil {
			t.Fatal(err)
		}
	}
	var id string
	if err := db.Pool.QueryRow(ctx, `INSERT INTO offers(source_message_id,seller_id,price_amount)VALUES('pre_upgrade',123,100) RETURNING id::text`).Scan(&id); err != nil {
		t.Fatal(err)
	}
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := db.Pool.QueryRow(ctx, `SELECT count(*) FROM offers WHERE id::text=$1 AND price_amount=100`, id).Scan(&count); err != nil || count != 1 {
		t.Fatalf("upgrade lost an existing offer: %v count=%d", err, count)
	}
	db.Pool.QueryRow(ctx, `SELECT count(*) FROM schema_migrations`).Scan(&count)
	files, err := filepath.Glob("../storage/postgres/migrations/*.sql")
	if err != nil || len(files) == 0 {
		t.Fatalf("list embedded migrations: %d %v", len(files), err)
	}
	if count != len(files) {
		t.Fatalf("migration ledger has %d entries, want %d", count, len(files))
	}
}
func TestTypedIntakeRejectsCrossOperatorApproval(t *testing.T) {
	ctx := context.Background()
	db := database(t, true)
	p := product(t, db, "iPhone")
	o := offer(t, db, p, "owner", 100, domain.CurrencyToman)
	o.OwnerID = &buyerID
	m := conversation.NewManager(&config.Config{OutreachEnabled: true}, postgres.NewConversationRepo(db), nil, nil, nil, nil)
	c, err := m.InitConversation(ctx, o, []domain.MissingField{domain.FieldCity})
	if err != nil {
		t.Fatal(err)
	}
	if err = m.Approve(ctx, c.ID, uuid.New()); err == nil {
		t.Fatal("another operator approved outreach")
	}
}

// TestEqualTimestampRevisionIsDeterministic proves a same-second edit cannot
// overwrite an already-applied revision by arrival order, and that an ambiguous
// retirement withdraws the affected items for review instead of letting either
// arrival order decide.
func TestEqualTimestampRevisionIsDeterministic(t *testing.T) {
	db := database(t, true)
	ctx := context.Background()
	p := product(t, db, "Equal revision sensor")
	repo := postgres.NewOfferRepo(db)
	rev := time.Now().UTC().Truncate(time.Second)
	firstPrice, secondPrice, conflicting := int64(100), int64(200), int64(900)
	first := &domain.Offer{ProductID: &p.ID, SourceMessageID: "equal-rev", SourceItemKey: "keep",
		SellerID: 123, PriceAmount: &firstPrice, PriceCurrency: domain.CurrencyToman,
		PriceBasis: "unit", SourceRevisionAt: rev}
	if err := repo.Create(ctx, first); err != nil {
		t.Fatal(err)
	}
	second := &domain.Offer{ProductID: &p.ID, SourceMessageID: "equal-rev", SourceItemKey: "ambiguous",
		SellerID: 123, PriceAmount: &secondPrice, PriceCurrency: domain.CurrencyToman,
		PriceBasis: "unit", SourceRevisionAt: rev}
	if err := repo.Create(ctx, second); err != nil {
		t.Fatal(err)
	}
	conflict := *first
	conflict.PriceAmount = &conflicting
	if err := repo.Create(ctx, &conflict); err != nil {
		t.Fatal(err)
	}
	if conflict.Applied {
		t.Fatal("same-second conflict overwrote the applied revision")
	}
	stored, err := repo.GetByID(ctx, first.ID)
	if err != nil || stored.PriceAmount == nil || *stored.PriceAmount != firstPrice {
		t.Fatalf("applied price changed: %v %+v", err, stored)
	}
	// The same second cannot prove which item set is current. Both items are
	// withdrawn from matching and kept as review evidence, never left live.
	if err := repo.RetireMissing(ctx, "equal-rev", rev, []string{"keep"}); err != nil {
		t.Fatal(err)
	}
	for _, id := range []uuid.UUID{first.ID, second.ID} {
		var status, reason string
		var review *time.Time
		if err := db.Pool.QueryRow(ctx, `SELECT listing_status,review_required_at,review_reason FROM offers WHERE id=$1`, id).Scan(&status, &review, &reason); err != nil {
			t.Fatal(err)
		}
		if status != string(domain.ListingStatusExpired) || review == nil || reason != "ambiguous_same_second_revision" {
			t.Fatalf("ambiguous item id=%s status=%q review=%v reason=%q", id, status, review, reason)
		}
	}
	// A replay of the same ambiguous retirement cannot resurrect either item.
	if err := repo.RetireMissing(ctx, "equal-rev", rev, []string{"keep"}); err != nil {
		t.Fatal(err)
	}
	// An unambiguously newer revision also leaves the absent item withdrawn.
	if err := repo.RetireMissing(ctx, "equal-rev", rev.Add(time.Second), []string{"keep"}); err != nil {
		t.Fatal(err)
	}
	var status string
	if err := db.Pool.QueryRow(ctx, `SELECT listing_status FROM offers WHERE id=$1`, second.ID).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != string(domain.ListingStatusExpired) {
		t.Fatalf("newer retirement left item %s", status)
	}
}
