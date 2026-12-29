//go:build audit

package telegram

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/storage/postgres"
)

// clarificationFixture is a real PostgreSQL workspace with one source, buyer,
// interest and offer. It exists to prove the same policy assessment authorizes
// approval and dispatch, not just the pure policy function.
type clarificationFixture struct {
	db           *postgres.DB
	collector    *Collector
	owner        uuid.UUID
	source       *domain.TelegramSource
	offer        *domain.Offer
	interest     *domain.Interest
	conversation *domain.Conversation
	outbound     uuid.UUID
	capToman     *int64
}

func newClarificationFixture(t *testing.T, configure func(*domain.Offer, *domain.Interest)) *clarificationFixture {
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
	schema := "clarify_" + strings.ReplaceAll(uuid.NewString(), "-", "")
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
	if _, err = pool.Exec(ctx, "INSERT INTO users(id,username,role,active) VALUES($1,'clarify-buyer','buyer',true)", owner); err != nil {
		t.Fatal(err)
	}
	product := &domain.Product{ID: uuid.New(), Name: "Clarification sensor", NormalizedName: "clarification sensor", Category: "test"}
	if err = postgres.NewProductRepo(db).Create(ctx, product); err != nil {
		t.Fatal(err)
	}
	offer := &domain.Offer{
		ProductID:        &product.ID,
		SourceMessageID:  "clarify",
		SellerID:         5151,
		Condition:        domain.ConditionNew,
		Quantity:         1,
		PriceCurrency:    domain.CurrencyToman,
		PriceBasis:       "unit",
		ListingStatus:    domain.ListingStatusActive,
		SellerCity:       "تهران",
		SourceRevisionAt: time.Now().UTC().Add(-time.Minute).Truncate(time.Second),
	}
	interest := &domain.Interest{UserID: owner, ProductID: product.ID, BuyEnabled: true}
	if configure != nil {
		configure(offer, interest)
	}
	if err = postgres.NewOfferRepo(db).Create(ctx, offer); err != nil {
		t.Fatal(err)
	}
	source := &domain.TelegramSource{OwnerID: owner, TelegramPeerID: -1005151, Title: "clarification fixture", SourceType: domain.TelegramSourceTypeSupergroup, DetectedType: domain.TelegramSourceTypeSupergroup, IsActive: true, IngestionStatus: domain.IngestionStatusActive}
	if err = postgres.NewTelegramSourceRepo(db).Create(ctx, source); err != nil {
		t.Fatal(err)
	}
	if _, err = pool.Exec(ctx, "UPDATE offers SET source_id=$1 WHERE id=$2", source.ID, offer.ID); err != nil {
		t.Fatal(err)
	}
	if _, err = pool.Exec(ctx, "INSERT INTO source_assignments(source_id,buyer_id) VALUES($1,$2)", source.ID, owner); err != nil {
		t.Fatal(err)
	}
	if err = postgres.NewInterestRepo(db).Create(ctx, interest); err != nil {
		t.Fatal(err)
	}
	if _, err = pool.Exec(ctx, `INSERT INTO source_permissions(source_id,purpose,retention_days,contact_basis,approved_by,expires_at)
		VALUES($1,'contact',30,'synthetic fixture consent',$2,NOW()+INTERVAL '30 days')`, source.ID, owner); err != nil {
		t.Fatal(err)
	}

	conversation := &domain.Conversation{
		ID:            uuid.New(),
		OwnerID:       &owner,
		OfferID:       &offer.ID,
		ProductID:     &product.ID,
		SellerID:      offer.SellerID,
		State:         domain.ConvStateAwaitingApproval,
		Purpose:       domain.PurposePriceClarification,
		DraftKey:      "clarify-fixture:" + uuid.NewString(),
		MissingFields: []domain.MissingField{domain.FieldPrice},
	}
	if err = postgres.NewConversationRepo(db).Create(ctx, conversation); err != nil {
		t.Fatal(err)
	}
	return &clarificationFixture{db: db, collector: newOutboxCollector(t, db, 7001), owner: owner, source: source, offer: offer, interest: interest, conversation: conversation, capToman: interest.MaxPriceAmount}
}

func (f *clarificationFixture) approve(t *testing.T, c *domain.Conversation, greeting string) error {
	t.Helper()
	_, err := postgres.NewConversationRepo(f.db).ApproveConversation(context.Background(), c.ID, f.owner, false, 7001, greeting)
	return err
}

func (f *clarificationFixture) createConversation(t *testing.T, purpose string) *domain.Conversation {
	t.Helper()
	c := &domain.Conversation{
		ID:            uuid.New(),
		OwnerID:       &f.owner,
		OfferID:       &f.offer.ID,
		ProductID:     f.offer.ProductID,
		SellerID:      f.offer.SellerID,
		State:         domain.ConvStateAwaitingApproval,
		Purpose:       purpose,
		DraftKey:      "clarify:" + purpose + ":" + uuid.NewString(),
		MissingFields: []domain.MissingField{domain.FieldPrice},
	}
	if err := postgres.NewConversationRepo(f.db).Create(context.Background(), c); err != nil {
		t.Fatal(err)
	}
	return c
}

// TestMissingPriceOnlyAuthorizesSupervisedClarification proves the full path:
// a listing-intake approval for an unpriced offer fails, the clarification
// approval succeeds, and the fake transport receives exactly that question.
func TestMissingPriceOnlyAuthorizesSupervisedClarification(t *testing.T) {
	cap := int64(100_000)
	f := newClarificationFixture(t, func(o *domain.Offer, i *domain.Interest) {
		i.MaxPriceAmount = &cap
	})
	ctx := context.Background()

	intake := f.createConversation(t, domain.PurposeListingIntake)
	err := f.approve(t, intake, "synthetic intake question")
	if !errors.Is(err, postgres.ErrOfferNoLongerEligible) {
		t.Fatalf("listing intake approval for an unpriced offer = %v, want ErrOfferNoLongerEligible", err)
	}
	var queued int
	if err = f.db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM outbound_messages WHERE conversation_id=$1`, intake.ID).Scan(&queued); err != nil {
		t.Fatal(err)
	}
	if queued != 0 {
		t.Fatalf("refused intake approval queued %d messages", queued)
	}

	approved, err := postgres.NewConversationRepo(f.db).ApproveConversation(ctx, f.conversation.ID, f.owner, false, 7001, "قیمت نهایی این آگهی چقدر است؟")
	if err != nil {
		t.Fatalf("price clarification approval: %v", err)
	}
	if approved.Purpose != domain.PurposePriceClarification || approved.ApprovalPurpose != domain.PurposePriceClarification {
		t.Fatalf("approval purpose = %q/%q", approved.Purpose, approved.ApprovalPurpose)
	}
	if approved.ApprovalPriceAmount != nil {
		t.Fatalf("clarification must bind the unknown price, got %v", *approved.ApprovalPriceAmount)
	}

	dispatchCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err = f.collector.dispatchOne(dispatchCtx); err != nil {
		t.Fatalf("dispatch clarification: %v", err)
	}
	if len(f.collector.mockClient.sentMsgs) != 1 {
		t.Fatalf("fake transport received %d messages, want 1", len(f.collector.mockClient.sentMsgs))
	}
	if got := f.collector.mockClient.sentMsgs[0].Text; !strings.Contains(got, "قیمت نهایی") {
		t.Fatalf("sent text = %q, want the price question", got)
	}
	var status, purpose string
	if err = f.db.Pool.QueryRow(ctx, `SELECT m.status,c.purpose FROM outbound_messages m JOIN conversations c ON c.id=m.conversation_id WHERE c.id=$1`, f.conversation.ID).Scan(&status, &purpose); err != nil {
		t.Fatal(err)
	}
	if status != "sent" || purpose != domain.PurposePriceClarification {
		t.Fatalf("dispatch outcome status=%q purpose=%q", status, purpose)
	}
	if len(f.collector.mockClient.sentMsgs) != 1 {
		t.Fatalf("clarification produced %d sends, want exactly one", len(f.collector.mockClient.sentMsgs))
	}
}

// TestClarificationDoesNotAuthorizeAmbiguityOrExclusion proves a missing amount
// is the only unknown that can leave review: an unknown basis/currency stays a
// review item and a known constraint mismatch never becomes a seller question.
func TestClarificationDoesNotAuthorizeAmbiguityOrExclusion(t *testing.T) {
	cases := []struct {
		name      string
		configure func(*domain.Offer, *domain.Interest)
	}{
		{
			name: "unknown basis with a stated price",
			configure: func(o *domain.Offer, i *domain.Interest) {
				amount := int64(100)
				cap := int64(1000)
				o.PriceAmount = &amount
				o.PriceBasis = "unknown"
				i.MaxPriceAmount = &cap
			},
		},
		{
			name: "unknown currency with a stated price",
			configure: func(o *domain.Offer, i *domain.Interest) {
				amount := int64(100)
				cap := int64(1000)
				o.PriceAmount = &amount
				o.PriceCurrency = domain.CurrencyUnknown
				i.MaxPriceAmount = &cap
			},
		},
		{
			name: "manufacturer mismatch with an unknown price",
			configure: func(o *domain.Offer, i *domain.Interest) {
				cap := int64(1000)
				o.Manufacturer = "B"
				i.MaxPriceAmount = &cap
				i.RequiredAttributes = []byte(`{"manufacturer":"A"}`)
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newClarificationFixture(t, tc.configure)
			err := f.approve(t, f.conversation, "synthetic question")
			if !errors.Is(err, postgres.ErrOfferNoLongerEligible) {
				t.Fatalf("clarification approval = %v, want ErrOfferNoLongerEligible", err)
			}
			if len(f.collector.mockClient.sentMsgs) != 0 {
				t.Fatalf("refused clarification sent %d messages", len(f.collector.mockClient.sentMsgs))
			}
		})
	}
}

// TestRialAndPackBoundaryAuthorizesExactly covers the 1000/1001-rial cap and a
// pack total through approval against real PostgreSQL rows.
func TestRialAndPackBoundaryAuthorizesExactly(t *testing.T) {
	cases := []struct {
		name      string
		configure func(*domain.Offer, *domain.Interest)
		authorize bool
	}{
		{
			name: "exactly at the rial cap",
			configure: func(o *domain.Offer, i *domain.Interest) {
				amount := int64(1000)
				cap := int64(100)
				o.PriceAmount = &amount
				o.PriceCurrency = domain.CurrencyRial
				i.MaxPriceAmount = &cap
			},
			authorize: true,
		},
		{
			name: "one rial above the cap",
			configure: func(o *domain.Offer, i *domain.Interest) {
				amount := int64(1001)
				cap := int64(100)
				o.PriceAmount = &amount
				o.PriceCurrency = domain.CurrencyRial
				i.MaxPriceAmount = &cap
			},
		},
		{
			name: "pack total exactly at the unit cap",
			configure: func(o *domain.Offer, i *domain.Interest) {
				amount := int64(12_000)
				cap := int64(1000)
				pack := 12
				o.PriceAmount = &amount
				o.PriceBasis = "pack"
				o.PackSize = &pack
				o.Quantity = pack
				i.MaxPriceAmount = &cap
			},
			authorize: true,
		},
		{
			name: "pack total one Toman over the unit cap",
			configure: func(o *domain.Offer, i *domain.Interest) {
				amount := int64(12_001)
				cap := int64(1000)
				pack := 12
				o.PriceAmount = &amount
				o.PriceBasis = "pack"
				o.PackSize = &pack
				o.Quantity = pack
				i.MaxPriceAmount = &cap
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newClarificationFixture(t, tc.configure)
			intake := f.createConversation(t, domain.PurposeListingIntake)
			err := f.approve(t, intake, "synthetic intake question")
			if tc.authorize && err != nil {
				t.Fatalf("intake approval: %v", err)
			}
			if !tc.authorize && !errors.Is(err, postgres.ErrOfferNoLongerEligible) {
				t.Fatalf("intake approval = %v, want ErrOfferNoLongerEligible", err)
			}
			if !tc.authorize && len(f.collector.mockClient.sentMsgs) != 0 {
				t.Fatalf("rejected intake sent %d messages", len(f.collector.mockClient.sentMsgs))
			}
		})
	}
}
