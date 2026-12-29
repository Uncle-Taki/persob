//go:build audit

package audit_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"github.com/perso/perso-mind/internal/buyerworkflow"
	"github.com/perso/perso-mind/internal/config"
	"github.com/perso/perso-mind/internal/conversation"
	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/matching"
	"github.com/perso/perso-mind/internal/queue"
	"github.com/perso/perso-mind/internal/storage/mongodb"
	"github.com/perso/perso-mind/internal/storage/postgres"
	"github.com/perso/perso-mind/internal/worker"
)

// TestP1DIntegratedTwoBuyerTwoSellerPurchasingScenario is the P1-D 39-step
// production-path scenario across PostgreSQL, MongoDB, Redis, the real worker,
// HTTP authorization routes, exact approvals and the synthetic effect ledger.
func TestP1DIntegratedTwoBuyerTwoSellerPurchasingScenario(t *testing.T) {
	ctx := context.Background()
	db := database(t, true)
	mongoDB := mongoFixture(t)
	rc := redisFixture(t)
	base, svc := newP1CProductionServer(t, db)
	if err := svc.Bootstrap(ctx, uuid.New(), "p1dintadmin", "P1dAdminPass123!"); err != nil {
		t.Fatal(err)
	}
	admin := newP1CBrowser(t, base)
	admin.login(t, "p1dintadmin", "P1dAdminPass123!")
	ownerA := createP1CUser(t, admin, "buyer", "p1d_int_a", "P1dBuyerPass123!")
	ownerB := createP1CUser(t, admin, "buyer", "p1d_int_b", "P1dBuyerPass123!")
	buyerA := newP1CBrowser(t, base)
	buyerA.login(t, "p1d_int_a", "P1dBuyerPass123!")
	buyerB := newP1CBrowser(t, base)
	buyerB.login(t, "p1d_int_b", "P1dBuyerPass123!")

	// ---- Step 1: Authorized seller source configuration. ----
	t.Log("STEP 01 configure authorized source and buyer assignments")
	code, body := admin.do(t, http.MethodPost, "/api/v1/sources", map[string]any{
		"address": "-1009201", "expected_type": "",
	})
	if code != http.StatusCreated {
		t.Fatalf("create source status=%d body=%s", code, body)
	}
	var source domain.TelegramSource
	decodeP1CData(t, body, &source)
	if source.ID == uuid.Nil || !source.IsActive || source.IngestionStatus != domain.IngestionStatusActive {
		t.Fatalf("source not active: %+v", source)
	}
	current := p1cAssignments(t, admin, source.ID)
	code, body = admin.do(t, http.MethodPut, "/api/v1/sources/"+source.ID.String()+"/assignments",
		map[string]any{"buyer_ids": []uuid.UUID{ownerA, ownerB}, "version": current.Version})
	if code != http.StatusOK {
		t.Fatalf("assign source status=%d body=%s", code, body)
	}
	permRepo := postgres.NewSourcePermissionRepo(db)
	if err := permRepo.Grant(ctx, source.ID, "contact", 30, "synthetic P1-D integrated consent",
		ownerA, time.Now().Add(30*24*time.Hour)); err != nil {
		t.Fatal(err)
	}

	productRepo := postgres.NewProductRepo(db)
	phone := &domain.Product{ID: uuid.New(), Name: "iPhone 15 Pro", NormalizedName: "iphone 15 pro",
		Brand: "Apple", Model: "15 Pro", Category: "Smartphone"}
	if err := productRepo.Create(ctx, phone); err != nil {
		t.Fatal(err)
	}
	if err := productRepo.AddAlias(ctx, &domain.ProductAlias{ProductID: phone.ID, Alias: "آیفون ۱۵ پرو",
		NormalizedAlias: "آیفون ۱۵ پرو", Locale: "fa", AliasType: "alternative_name"}); err != nil {
		t.Fatal(err)
	}

	stream := "audit:p1d-int:" + uuid.NewString()
	group := "p1d-int"
	if err := rc.EnsureConsumerGroup(ctx, stream, group); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = rc.Rdb.Del(context.Background(), stream).Err()
		_ = rc.Rdb.Del(context.Background(), stream+":dead").Err()
	})
	producer := queue.NewProducer(rc, stream)
	messagesRepo := mongodb.NewMessagesRepo(mongoDB)
	extractions := mongodb.NewExtractionRepo(mongoDB)
	cfg := &config.Config{OperatorUserID: ownerA.String(), TelegramAccountID: 7001,
		ConversationMaxQuestions: 3, ConversationFields: []domain.MissingField{domain.FieldWarranty}}
	convRepo := postgres.NewConversationRepo(db)
	sellerRepo := postgres.NewSellerProfileRepo(db)
	manager := conversation.NewManager(cfg, convRepo, nil, postgres.NewAuditRepo(db), nil, nil)
	manager.SetSellerRepo(sellerRepo)
	offerRepo := postgres.NewOfferRepo(db)
	notificationRepo := postgres.NewMatchResultRepo(db)
	processor := worker.NewMessageProcessor(cfg, messagesRepo, extractions, nil, nil,
		matching.NewMatcher(productRepo), offerRepo, productRepo, postgres.NewInterestRepo(db),
		sellerRepo, notificationRepo, manager, nil, nil)
	processor.SetSourceRepo(postgres.NewTelegramSourceRepo(db))
	processor.SetSourcePermissionRepo(permRepo)
	router := conversation.NewInboundRouter(convRepo, manager, sellerRepo, postgres.NewInboundQuarantineRepo(db))

	publish := func(source *domain.TelegramSource, seller, msgID int64, text string,
		date time.Time, edited *time.Time) string {
		t.Helper()
		msg := &domain.TelegramMessage{
			TelegramChatID: source.TelegramPeerID, TelegramMessageID: msgID, TelegramPeerID: source.TelegramPeerID,
			SourceID: source.ID.String(), SourceType: string(source.SourceType), ChatType: "channel",
			ChatTitle: source.Title, SenderID: seller, SenderType: "user",
			SenderDisplayName: fmt.Sprintf("synthetic-seller-%d", seller),
			MessageText:       text, MessageDate: date, EditedDate: edited, ReceivedAt: date,
		}
		if _, err := messagesRepo.UpsertMessageWithOutcome(ctx, msg); err != nil {
			t.Fatal(err)
		}
		id, err := producer.PublishMessage(ctx, msg)
		if err != nil {
			t.Fatal(err)
		}
		if err := messagesRepo.MarkDispatchedWithStream(ctx, msg, id); err != nil {
			t.Fatal(err)
		}
		return fmt.Sprintf("%d_%d", source.TelegramPeerID, msgID)
	}
	consumeNew := func(consumer string, expected int) {
		t.Helper()
		processed := 0
		for processed < expected {
			streams, err := rc.Rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
				Group: group, Consumer: consumer, Streams: []string{stream, ">"},
				Count: int64(expected - processed), Block: 2 * time.Second,
			}).Result()
			if err != nil {
				t.Fatalf("consume stream: %v", err)
			}
			for _, item := range streams {
				for _, entry := range item.Messages {
					raw, ok := entry.Values["payload"].(string)
					if !ok {
						t.Fatalf("stream entry missing payload: %v", entry.Values)
					}
					var payload queue.StreamPayload
					if err := json.Unmarshal([]byte(raw), &payload); err != nil {
						t.Fatal(err)
					}
					if err := processor.ProcessStreamMessage(ctx, entry.ID, &payload); err != nil {
						t.Fatalf("process stream entry %s: %v", entry.ID, err)
					}
					if err := rc.Rdb.XAck(ctx, stream, group, entry.ID).Err(); err != nil {
						t.Fatal(err)
					}
					processed++
				}
			}
		}
	}

	const seller1, seller2 = int64(9101), int64(9102)
	initialRevision := time.Now().UTC().Add(-2 * time.Hour).Truncate(time.Second)
	text95 := "فروش ۲ عدد آیفون ۱۵ پرو ۲۵۶ گیگ قیمت ۹۵ میلیون تومان تهران گارانتی"
	text90 := "فروش ۲ عدد آیفون ۱۵ پرو ۲۵۶ گیگ قیمت ۹۰ میلیون تومان تهران"
	text120 := "فروش ۲ عدد آیفون ۱۵ پرو ۲۵۶ گیگ قیمت ۱۲۰ میلیون تومان تهران"
	textUnknown := "فروش ۲ عدد آیفون ۱۵ پرو ۲۵۶ گیگ تهران"

	// ---- Step 2: Real worker ingestion and extraction. ----
	t.Log("STEP 02 ingest authorized listings through the real worker")
	keys := map[string]string{
		"seller1-95":      publish(&source, seller1, 901, text95, initialRevision, nil),
		"seller2-90":      publish(&source, seller2, 902, text90, initialRevision, nil),
		"seller2-120":     publish(&source, seller2, 903, text120, initialRevision, nil),
		"seller1-unknown": publish(&source, seller1, 904, textUnknown, initialRevision, nil),
	}
	consumeNew("p1d-int-initial", 4)
	for _, key := range keys {
		extracted, err := extractions.GetByMessageID(ctx, key)
		if err != nil || extracted == nil || extracted.Classification != domain.ClassificationSeller {
			t.Fatalf("Mongo extraction %s=%+v err=%v", key, extracted, err)
		}
		var parts [2]int64
		if _, err := fmt.Sscanf(key, "%d_%d", &parts[0], &parts[1]); err != nil {
			t.Fatal(err)
		}
		mongoMsg, err := messagesRepo.GetByChatAndMessageID(ctx, parts[0], parts[1])
		if err != nil || mongoMsg == nil {
			t.Fatalf("Mongo raw message %s=%+v err=%v", key, mongoMsg, err)
		}
	}
	type listedOffer struct {
		ID            uuid.UUID
		SellerID      int64
		PriceAmount   *int64
		PriceCurrency domain.Currency
		PriceBasis    string
		Quantity      int
		SourceMessage string
		Revision      time.Time
		City          string
	}
	loadOffers := func() []listedOffer {
		t.Helper()
		rows, err := db.Pool.Query(ctx, `SELECT id,seller_id,price_amount,COALESCE(price_currency,''),
			COALESCE(price_basis,''),COALESCE(quantity,0),COALESCE(source_message_id,''),source_revision_at,
			COALESCE(seller_city,'')
			FROM offers WHERE product_id=$1 AND listing_status='active' ORDER BY seller_id,price_amount NULLS LAST,id`, phone.ID)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var out []listedOffer
		for rows.Next() {
			var o listedOffer
			var currency string
			if err := rows.Scan(&o.ID, &o.SellerID, &o.PriceAmount, &currency, &o.PriceBasis,
				&o.Quantity, &o.SourceMessage, &o.Revision, &o.City); err != nil {
				t.Fatal(err)
			}
			o.PriceCurrency = domain.Currency(currency)
			out = append(out, o)
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		return out
	}
	offers := loadOffers()
	if len(offers) != 4 {
		t.Fatalf("worker active offers=%d want 4: %+v", len(offers), offers)
	}
	offer95, offer90, offer120, offerUnknown := (*listedOffer)(nil), (*listedOffer)(nil),
		(*listedOffer)(nil), (*listedOffer)(nil)
	for i := range offers {
		o := &offers[i]
		switch {
		case o.SellerID == seller1 && o.PriceAmount != nil && *o.PriceAmount == 95_000_000:
			offer95 = o
		case o.SellerID == seller2 && o.PriceAmount != nil && *o.PriceAmount == 90_000_000:
			offer90 = o
		case o.SellerID == seller2 && o.PriceAmount != nil && *o.PriceAmount == 120_000_000:
			offer120 = o
		case o.SellerID == seller1 && o.PriceAmount == nil:
			offerUnknown = o
		}
	}
	if offer95 == nil || offer90 == nil || offer120 == nil || offerUnknown == nil {
		t.Fatalf("expected worker offers missing: %+v", offers)
	}
	if offer90.PriceBasis != "unit" || offer90.City != "تهران" {
		t.Fatalf("worker normalized offer terms=%+v", *offer90)
	}

	// ---- Steps 3-8: Buyer requirements. ----
	t.Log("STEP 03 submit Persian purchasing requirement for Buyer A")
	code, first := p1dPreview(t, buyerA, "خرید آیفون ۱۵ پرو تا ۱۰۰۰۰۰۰۰۰ تومان تهران", nil)
	if code != http.StatusOK || first.Requirement.Status != domain.RequirementStatusDraft ||
		first.Requirement.CurrentVersion != 1 || first.Preview.Quantity != nil ||
		first.Preview.ProductID == nil || *first.Preview.ProductID != phone.ID ||
		first.Preview.MaxPriceAmount == nil || *first.Preview.MaxPriceAmount != 100_000_000 ||
		first.Preview.MaxPriceCurrency != domain.CurrencyToman {
		t.Fatalf("initial requirement preview status=%d payload=%+v", code, first)
	}
	blockingQuantity := false
	for _, c := range first.Preview.Clarifications {
		if c.Field == "quantity" && c.Blocking {
			blockingQuantity = true
		}
	}
	if !blockingQuantity || first.Preview.Digest == "" {
		t.Fatalf("ambiguous requirement lacked blocking clarification: %+v", first.Preview)
	}

	t.Log("STEP 04 return identifiable preview")
	code, body = buyerA.do(t, http.MethodGet, "/api/v1/requirements/"+first.Requirement.ID.String(), nil)
	if code != http.StatusOK {
		t.Fatalf("read preview status=%d body=%s", code, body)
	}
	var readback domain.OwnerRequirement
	decodeP1CData(t, body, &readback)
	if readback.ID != first.Requirement.ID || readback.Current == nil ||
		readback.Current.Version != 1 || readback.Current.Digest != first.Preview.Digest ||
		readback.Current.RawText != first.Preview.RawText {
		t.Fatalf("preview identity mismatch=%+v", readback)
	}

	t.Log("STEP 05 clarify ambiguous requirement field")
	code, clarified := p1dPreview(t, buyerA,
		"خرید ۲ عدد آیفون ۱۵ پرو تا ۱۰۰۰۰۰۰۰۰ تومان تهران", &first.Requirement.ID)
	if code != http.StatusOK || clarified.Requirement.CurrentVersion != 2 ||
		clarified.Preview.Quantity == nil || *clarified.Preview.Quantity != 2 ||
		clarified.Preview.Unit != "unit" || clarified.Preview.Digest == first.Preview.Digest {
		t.Fatalf("clarified requirement status=%d payload=%+v", code, clarified)
	}

	t.Log("STEP 06 reject confirmation of obsolete preview")
	beforeStale := p1dRequirementSnapshot(t, ctx, db, ownerA, first.Requirement.ID)
	p1dConfirmConflict(t, buyerA, first.Requirement.ID, first.Preview.Version, first.Preview.Digest,
		"requirement version 1 is not current (current=2)")
	var activeCount int
	if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM interests WHERE user_id=$1 AND product_id=$2 AND buy_enabled`,
		ownerA, phone.ID).Scan(&activeCount); err != nil || activeCount != 0 {
		t.Fatalf("obsolete confirmation activated %d interests err=%v", activeCount, err)
	}
	if afterStale := p1dRequirementSnapshot(t, ctx, db, ownerA, first.Requirement.ID); afterStale != beforeStale {
		t.Fatalf("obsolete preview mutation: %s -> %s", beforeStale, afterStale)
	}

	t.Log("STEP 07 confirm exact current requirement")
	code, reqA := p1dConfirm(t, buyerA, first.Requirement.ID, clarified.Preview.Version, clarified.Preview.Digest)
	if code != http.StatusOK || reqA.Status != domain.RequirementStatusConfirmed ||
		reqA.ConfirmedVersion == nil || *reqA.ConfirmedVersion != 2 || reqA.Current == nil ||
		reqA.Current.ActivatedInterestID == nil {
		t.Fatalf("confirm A status=%d requirement=%+v", code, reqA)
	}
	var interestA int64
	if err := db.Pool.QueryRow(ctx, `SELECT version FROM interests WHERE user_id=$1 AND product_id=$2 AND buy_enabled`,
		ownerA, phone.ID).Scan(&interestA); err != nil {
		t.Fatal(err)
	}

	t.Log("STEP 08 create independent requirement for Buyer B")
	code, previewB := p1dPreview(t, buyerB, "خرید ۲ عدد آیفون ۱۵ پرو تا ۱۰۰۰۰۰۰۰۰ تومان تهران", nil)
	if code != http.StatusOK {
		t.Fatalf("preview B status=%d", code)
	}
	code, reqB := p1dConfirm(t, buyerB, previewB.Requirement.ID, previewB.Preview.Version, previewB.Preview.Digest)
	if code != http.StatusOK || reqB.ID == reqA.ID || reqB.ConfirmedVersion == nil ||
		*reqB.ConfirmedVersion != 1 || reqB.Current == nil || reqB.Current.ActivatedInterestID == nil {
		t.Fatalf("confirm B status=%d requirement=%+v", code, reqB)
	}

	// ---- Steps 9-15: Comparison. ----
	t.Log("STEP 09 generate current compatible matches")
	revisedAt := initialRevision.Add(30 * time.Minute)
	publish(&source, seller1, 901, text95, initialRevision, &revisedAt)
	publish(&source, seller2, 902, text90, initialRevision, &revisedAt)
	publish(&source, seller2, 903, text120, initialRevision, &revisedAt)
	publish(&source, seller1, 904, textUnknown, initialRevision, &revisedAt)
	consumeNew("p1d-int-revised", 4)
	for _, b := range []*p1cHTTPBrowser{buyerA, buyerB} {
		code, body = b.do(t, http.MethodGet, "/api/v1/matches?limit=50", nil)
		if code != http.StatusOK {
			t.Fatalf("matches status=%d body=%s", code, body)
		}
		var matches []domain.OfferMatchResult
		decodeP1CData(t, body, &matches)
		if len(matches) != 2 {
			t.Fatalf("buyer %s eligible matches=%d want 2: %+v", b.userID, len(matches), matches)
		}
		for _, m := range matches {
			if m.Decision != "eligible" || m.UserID != b.userID || m.ProductID != phone.ID {
				t.Fatalf("unexpected match %+v", m)
			}
		}
	}
	var workerMatchRows int
	if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM offer_match_results
		WHERE product_id=$1 AND decision='eligible' AND invalidated_at IS NULL AND user_id IN ($2,$3)`,
		phone.ID, ownerA, ownerB).Scan(&workerMatchRows); err != nil || workerMatchRows < 4 {
		t.Fatalf("worker eligible match rows=%d err=%v", workerMatchRows, err)
	}
	// Refresh worker offers after revision for later exact revision assertions.
	offers = loadOffers()
	for i := range offers {
		o := &offers[i]
		switch {
		case o.SellerID == seller1 && o.PriceAmount != nil && *o.PriceAmount == 95_000_000:
			offer95 = o
		case o.SellerID == seller2 && o.PriceAmount != nil && *o.PriceAmount == 90_000_000:
			offer90 = o
		case o.SellerID == seller2 && o.PriceAmount != nil && *o.PriceAmount == 120_000_000:
			offer120 = o
		case o.SellerID == seller1 && o.PriceAmount == nil:
			offerUnknown = o
		}
	}

	t.Log("STEP 10 produce deterministic shortlist")
	shortlistA := p1dBuildShortlist(t, buyerA, reqA.ID)
	if shortlistA.Abstained || shortlistA.RequirementVersion != 2 ||
		shortlistA.CohortKey != "IRR_TOMAN|unit|0" || shortlistA.SampleSize != 2 ||
		len(shortlistA.Items) != 3 || len(shortlistA.Alternatives) != 1 {
		t.Fatalf("shortlist A=%+v", shortlistA)
	}

	t.Log("STEP 11 show comparable price information")
	if shortlistA.Items[0].OfferID != offer90.ID || shortlistA.Items[0].Rank != 1 ||
		shortlistA.Items[0].UnitPriceToman == nil || *shortlistA.Items[0].UnitPriceToman != 90_000_000 ||
		shortlistA.Items[0].Rationale == "" || shortlistA.Alternatives[0].MedianToman == nil ||
		*shortlistA.Alternatives[0].MedianToman != 92_500_000 || shortlistA.Uncertainty == "" {
		t.Fatalf("comparable ranking=%+v alternatives=%+v uncertainty=%q",
			shortlistA.Items, shortlistA.Alternatives, shortlistA.Uncertainty)
	}
	if shortlistA.Items[1].OfferID != offer95.ID || shortlistA.Items[1].Rank != 2 ||
		shortlistA.Items[1].UnitPriceToman == nil || *shortlistA.Items[1].UnitPriceToman != 95_000_000 ||
		shortlistA.Items[1].Rationale == "" {
		t.Fatalf("second comparable item=%+v", shortlistA.Items[1])
	}

	t.Log("STEP 12 exclude incompatible offer")
	for _, item := range shortlistA.Items {
		if item.OfferID == offer120.ID {
			t.Fatalf("over-cap incompatible offer was recommended: %+v", item)
		}
	}

	t.Log("STEP 13 mark incomplete offer as requiring clarification")
	unknownItem := shortlistA.Items[2]
	if unknownItem.OfferID != offerUnknown.ID || !unknownItem.ClarificationRequired ||
		unknownItem.Rationale == "" || len(unknownItem.Unknowns) == 0 || unknownItem.Rank != 0 {
		t.Fatalf("incomplete offer item=%+v", unknownItem)
	}

	t.Log("STEP 14 publish recommendation to the correct owner inbox")
	code, body = buyerA.do(t, http.MethodGet, "/api/v1/inbox", nil)
	if code != http.StatusOK {
		t.Fatalf("inbox A status=%d body=%s", code, body)
	}
	var inboxA []map[string]any
	decodeP1CData(t, body, &inboxA)
	if len(inboxA) != 1 || inboxA[0]["kind"] != "shortlist_ready" ||
		inboxA[0]["requirement_id"] != reqA.ID.String() {
		t.Fatalf("owner A inbox=%+v", inboxA)
	}
	code, body = buyerB.do(t, http.MethodGet, "/api/v1/inbox", nil)
	if code != http.StatusOK {
		t.Fatalf("inbox B status=%d body=%s", code, body)
	}
	var inboxB []map[string]any
	decodeP1CData(t, body, &inboxB)
	if len(inboxB) != 0 {
		t.Fatalf("owner B saw owner A inbox=%+v", inboxB)
	}

	t.Log("STEP 15 verify cross-buyer isolation")
	if code, _ := buyerB.do(t, http.MethodGet, "/api/v1/requirements/"+reqA.ID.String(), nil); code != http.StatusNotFound {
		t.Fatalf("cross-buyer requirement read status=%d", code)
	}
	if code, _ := buyerA.do(t, http.MethodGet, "/api/v1/requirements/"+reqB.ID.String(), nil); code != http.StatusNotFound {
		t.Fatalf("reverse cross-buyer requirement read status=%d", code)
	}
	if code, _ := buyerB.do(t, http.MethodPost, "/api/v1/requirements/"+reqA.ID.String()+"/shortlist", nil); code == http.StatusOK {
		t.Fatal("cross-buyer shortlist succeeded")
	}

	// ---- Steps 16-25: Evidence. ----
	ledger := filepath.Join(t.TempDir(), "p1d-integrated-ledger.jsonl")
	collector := newP1CAuditedCollector(t, db, 7001, syntheticNormalConfig(ledger))
	accepted := 0
	dispatch := func(convID uuid.UUID) int64 {
		t.Helper()
		id := p1dDispatchQueued(t, db, collector, convID)
		accepted++
		return id
	}
	t.Log("STEP 16 generate eligible availability question")
	code, body = buyerA.do(t, http.MethodPost, "/api/v1/requirements/"+reqA.ID.String()+
		"/offers/"+offer90.ID.String()+"/availability", nil)
	if code != http.StatusCreated {
		t.Fatalf("availability draft A status=%d body=%s", code, body)
	}
	var availabilityA struct {
		Conversation domain.Conversation `json:"conversation"`
		Question     string              `json:"question"`
	}
	decodeP1CData(t, body, &availabilityA)
	convA := availabilityA.Conversation
	if convA.Purpose != domain.PurposeAvailabilityCheck || convA.State != domain.ConvStateAwaitingApproval ||
		availabilityA.Question == "" || convA.OwnerID == nil || *convA.OwnerID != ownerA {
		t.Fatalf("availability draft A=%+v", availabilityA)
	}
	if code, _ := buyerB.do(t, http.MethodGet, "/api/v1/conversations/"+convA.ID.String(), nil); code != http.StatusNotFound {
		t.Fatalf("cross-buyer availability read status=%d", code)
	}
	if code, _ := buyerB.do(t, http.MethodPost, "/api/v1/conversations/"+convA.ID.String()+"/approve",
		map[string]string{"message": availabilityA.Question}); code != http.StatusNotFound {
		t.Fatalf("cross-buyer availability approval status=%d", code)
	}

	t.Log("STEP 17 authorize exact question through production route")
	questionA := availabilityA.Question
	code, body = buyerA.do(t, http.MethodPost, "/api/v1/conversations/"+convA.ID.String()+"/approve",
		map[string]string{"message": questionA})
	if code != http.StatusOK {
		t.Fatalf("approve availability A status=%d body=%s", code, body)
	}
	actorA := p1cScenarioApproval(t, db, convA.ID)
	if actorA.question != questionA || actorA.approvalStatus != "used" || actorA.bindingVersion != 1 ||
		actorA.ownerID != ownerA || actorA.peerID != seller2 || actorA.approvalDigest == "" {
		t.Fatalf("availability approval binding=%+v", actorA)
	}

	t.Log("STEP 18 deliver it using only the synthetic transport")
	promptA1 := dispatch(convA.ID)
	entries := readSyntheticLedger(t, ledger)
	if countLedgerState(entries, "accepted") != accepted {
		t.Fatalf("availability A accepted ledger=%+v", entries)
	}
	for _, entry := range entries {
		if entry.State == "request_started" && (entry.ActionID != actorA.outboundID.String() ||
			entry.PeerID != seller2 || entry.Text != questionA) {
			t.Fatalf("availability A ledger request=%+v", entry)
		}
	}

	t.Log("STEP 19 receive a correctly correlated seller response")
	if err := router.HandlePrivateMessage(ctx, 7001,
		p1dInboundReply(910201, promptA1, seller2, "بله")); err != nil {
		t.Fatal(err)
	}
	promptA2 := dispatch(convA.ID)
	if err := router.HandlePrivateMessage(ctx, 7001,
		p1dInboundReply(910202, promptA2, seller2, "بله، موجود است، قیمت ۹۵ میلیون تومان")); err != nil {
		t.Fatal(err)
	}
	if entries = readSyntheticLedger(t, ledger); countLedgerState(entries, "accepted") != accepted {
		t.Fatalf("follow-up accepted ledger=%+v", entries)
	}

	t.Log("STEP 20 persist buyer-scoped availability and price evidence")
	listClaims := func(b *p1cHTTPBrowser, convID uuid.UUID) []domain.SellerClaim {
		t.Helper()
		code, body := b.do(t, http.MethodGet, "/api/v1/conversations/"+convID.String()+"/claims", nil)
		if code != http.StatusOK {
			t.Fatalf("list claims status=%d body=%s", code, body)
		}
		var claims []domain.SellerClaim
		decodeP1CData(t, body, &claims)
		return claims
	}
	claimsA := listClaims(buyerA, convA.ID)
	var availA, priceA *domain.SellerClaim
	for i := range claimsA {
		switch claimsA[i].Field {
		case "availability":
			availA = &claimsA[i]
		case "price":
			priceA = &claimsA[i]
		}
	}
	if len(claimsA) != 2 || availA == nil || priceA == nil ||
		availA.ValueText != "available" || priceA.ValueAmount == nil || *priceA.ValueAmount != 95_000_000 ||
		priceA.Currency != domain.CurrencyToman || availA.Provenance != "seller_message" ||
		availA.ListingRevision == nil ||
		!availA.ListingRevision.Equal(offer90.Revision) {
		t.Fatalf("evidence A claims=%+v", claimsA)
	}
	reviewClaim := func(b *p1cHTTPBrowser, claim domain.SellerClaim, approve bool, note string, version int64) (int, []byte) {
		t.Helper()
		return b.do(t, http.MethodPost, "/api/v1/claims/"+claim.ID.String()+"/review",
			map[string]any{"approve": approve, "note": note, "version": version})
	}
	if code, body := reviewClaim(buyerA, *availA, true, "seller replied available", availA.Version); code != http.StatusOK {
		t.Fatalf("approve availability claim status=%d body=%s", code, body)
	}
	if code, body := reviewClaim(buyerA, *priceA, true, "seller quoted privately", priceA.Version); code != http.StatusOK {
		t.Fatalf("approve price claim status=%d body=%s", code, body)
	}
	var public90 int64
	if err := db.Pool.QueryRow(ctx, `SELECT price_amount FROM offers WHERE id=$1`, offer90.ID).Scan(&public90); err != nil || public90 != 90_000_000 {
		t.Fatalf("private evidence rewrote public offer price=%d err=%v", public90, err)
	}

	t.Log("STEP 21 receive a different private quote for Buyer B")
	code, body = buyerB.do(t, http.MethodPost, "/api/v1/requirements/"+reqB.ID.String()+
		"/offers/"+offer95.ID.String()+"/availability", nil)
	if code != http.StatusCreated {
		t.Fatalf("availability draft B status=%d body=%s", code, body)
	}
	var availabilityB struct {
		Conversation domain.Conversation `json:"conversation"`
		Question     string              `json:"question"`
	}
	decodeP1CData(t, body, &availabilityB)
	convB := availabilityB.Conversation
	if convB.ID == convA.ID || convB.OwnerID == nil || *convB.OwnerID != ownerB {
		t.Fatalf("availability draft B=%+v", availabilityB)
	}
	code, body = buyerB.do(t, http.MethodPost, "/api/v1/conversations/"+convB.ID.String()+"/approve",
		map[string]string{"message": availabilityB.Question})
	if code != http.StatusOK {
		t.Fatalf("approve availability B status=%d body=%s", code, body)
	}
	promptB1 := dispatch(convB.ID)
	if err := router.HandlePrivateMessage(ctx, 7001,
		p1dInboundReply(910101, promptB1, seller1, "بله")); err != nil {
		t.Fatal(err)
	}
	promptB2 := dispatch(convB.ID)
	if err := router.HandlePrivateMessage(ctx, 7001,
		p1dInboundReply(910102, promptB2, seller1, "بله، موجود است، قیمت ۸۹ میلیون تومان")); err != nil {
		t.Fatal(err)
	}
	claimsB := listClaims(buyerB, convB.ID)
	var availB, priceB *domain.SellerClaim
	for i := range claimsB {
		switch claimsB[i].Field {
		case "availability":
			availB = &claimsB[i]
		case "price":
			priceB = &claimsB[i]
		}
	}
	if len(claimsB) != 2 || availB == nil || priceB == nil || availB.ValueText != "available" ||
		priceB.ValueAmount == nil || *priceB.ValueAmount != 89_000_000 ||
		priceB.Currency != domain.CurrencyToman {
		t.Fatalf("evidence B claims=%+v", claimsB)
	}
	quoteB := p1dRecordSellerQuote(t, admin, convB.ID, map[string]any{
		"owner_id": ownerB, "seller_id": seller1, "price_amount": 89_000_000,
		"price_currency": "IRR_TOMAN", "price_basis": "unit", "quantity": 2,
	})
	if quoteB.Version != 1 || quoteB.Round != 1 || quoteB.Direction != "seller" ||
		quoteB.PriceAmount != 89_000_000 || !quoteB.Nonbinding {
		t.Fatalf("private seller quote B=%+v", quoteB)
	}

	t.Log("STEP 22 verify private claims remain isolated")
	if cross := listClaims(buyerB, convA.ID); len(cross) != 0 {
		t.Fatalf("buyer B saw A private claims=%+v", cross)
	}
	if cross := listClaims(buyerA, convB.ID); len(cross) != 0 {
		t.Fatalf("buyer A saw B private claims=%+v", cross)
	}
	if code, _ := reviewClaim(buyerB, *availA, true, "cross buyer", availA.Version+1); code == http.StatusOK {
		t.Fatal("buyer B reviewed buyer A claim")
	}
	if code, _ := reviewClaim(buyerA, *priceB, true, "cross buyer", priceB.Version); code == http.StatusOK {
		t.Fatal("buyer A reviewed buyer B claim")
	}

	t.Log("STEP 23 introduce contradictory evidence")
	code, body = buyerA.do(t, http.MethodPost, "/api/v1/conversations/"+convA.ID.String()+"/claims", map[string]any{
		"offer_id": offer90.ID, "seller_id": seller2, "field": "availability", "value_text": "unavailable",
		"provenance": "seller_message", "evidence_message_id": "p1d-int-conflict-1",
		"source_message_id": offer90.SourceMessage,
	})
	if code != http.StatusCreated {
		t.Fatalf("conflicting claim status=%d body=%s", code, body)
	}
	var conflicting domain.SellerClaim
	decodeP1CData(t, body, &conflicting)
	if !conflicting.Conflict || conflicting.ValueText != "unavailable" {
		t.Fatalf("conflicting claim=%+v", conflicting)
	}

	t.Log("STEP 24 verify prior verification becomes invalid")
	claimsA = listClaims(buyerA, convA.ID)
	var demoted, unavailable *domain.SellerClaim
	for i := range claimsA {
		switch {
		case claimsA[i].Field == "availability" && claimsA[i].ValueText == "available" &&
			claimsA[i].EvidenceMessageID != "p1d-int-conflict-2":
			demoted = &claimsA[i]
		case claimsA[i].Field == "availability" && claimsA[i].ValueText == "unavailable":
			unavailable = &claimsA[i]
		}
	}
	if demoted == nil || unavailable == nil || demoted.Status != domain.ClaimStatusPending ||
		!demoted.Conflict || demoted.Version <= availA.Version || !unavailable.Conflict {
		t.Fatalf("conflict did not invalidate prior verification: demoted=%+v unavailable=%+v",
			demoted, unavailable)
	}
	if _, verified, err := postgres.NewEvidenceRepo(db).VerifiedValue(ctx, ownerA, convA.ID, "availability"); err != nil || verified {
		t.Fatalf("conflict left verified availability ok=%v err=%v", verified, err)
	}

	t.Log("STEP 25 resolve conflict through authorized current-version review")
	if code, _ := reviewClaim(buyerA, *demoted, true, "obsolete review", availA.Version); code == http.StatusOK {
		t.Fatal("stale pre-conflict review version was accepted")
	}
	code, body = buyerA.do(t, http.MethodPost, "/api/v1/conversations/"+convA.ID.String()+"/claims", map[string]any{
		"offer_id": offer90.ID, "seller_id": seller2, "field": "availability", "value_text": "available",
		"provenance": "seller_message", "evidence_message_id": "p1d-int-conflict-2",
		"source_message_id": offer90.SourceMessage,
	})
	if code != http.StatusCreated {
		t.Fatalf("resolution claim status=%d body=%s", code, body)
	}
	var resolution domain.SellerClaim
	decodeP1CData(t, body, &resolution)
	if code, _ := reviewClaim(buyerB, resolution, true, "cross buyer", resolution.Version); code == http.StatusOK {
		t.Fatal("buyer B resolved buyer A conflict")
	}
	code, body = reviewClaim(buyerA, resolution, true, "seller reconfirmed current availability", resolution.Version)
	if code != http.StatusOK {
		t.Fatalf("resolve conflict status=%d body=%s", code, body)
	}
	var resolved domain.SellerClaim
	decodeP1CData(t, body, &resolved)
	if resolved.Status != domain.ClaimStatusApproved || resolved.Conflict ||
		resolved.ReviewedBy == nil || *resolved.ReviewedBy != ownerA {
		t.Fatalf("resolved claim=%+v", resolved)
	}
	claimsA = listClaims(buyerA, convA.ID)
	approvedAvailable := 0
	for _, claim := range claimsA {
		if claim.Field == "availability" && claim.Status == domain.ClaimStatusApproved {
			approvedAvailable++
			if claim.Conflict || claim.ValueText != "available" {
				t.Fatalf("approved availability=%+v", claim)
			}
		}
	}
	if approvedAvailable != 1 {
		t.Fatalf("approved availability count=%d claims=%+v", approvedAvailable, claimsA)
	}

	// ---- Steps 26-33: Negotiation. ----
	t.Log("STEP 26 generate a valid nonbinding counteroffer")
	quoteA := p1dRecordSellerQuote(t, admin, convA.ID, map[string]any{
		"owner_id": ownerA, "seller_id": seller2, "price_amount": 95_000_000,
		"price_currency": "IRR_TOMAN", "price_basis": "unit", "quantity": 2,
	})
	if quoteA.Version != 1 || quoteA.Round != 1 || quoteA.Direction != "seller" ||
		quoteA.ProductID == nil || *quoteA.ProductID != phone.ID ||
		quoteA.ListingRevision == nil || !quoteA.ListingRevision.Equal(offer90.Revision) {
		t.Fatalf("seller quote A=%+v", quoteA)
	}
	counterApproval := p1dCreateActionApproval(t, buyerA, map[string]any{
		"action_type": "counter", "conversation_id": convA.ID, "quote_id": quoteA.ID,
		"price_amount": 88_000_000, "price_currency": "IRR_TOMAN", "price_basis": "unit",
		"quantity": 2, "expires_at": p1cFutureExpiry(),
	})
	if counterApproval.BindingVersion != 1 || counterApproval.ActionDigest == "" ||
		counterApproval.Status != domain.ApprovalStatusPending {
		t.Fatalf("counter approval request=%+v", counterApproval)
	}

	t.Log("STEP 27 reject an over-cap counteroffer")
	if code, _ := buyerA.do(t, http.MethodPost, "/api/v1/action-approvals", map[string]any{
		"action_type": "counter", "conversation_id": convA.ID, "quote_id": quoteA.ID,
		"price_amount": 120_000_000, "price_currency": "IRR_TOMAN", "price_basis": "unit",
		"quantity": 2, "expires_at": p1cFutureExpiry(),
	}); code == http.StatusCreated {
		t.Fatal("over-cap counter approval was created")
	}
	if entries := readSyntheticLedger(t, ledger); countLedgerState(entries, "accepted") != accepted {
		t.Fatalf("over-cap rejection reached transport=%+v", entries)
	}

	t.Log("STEP 28 approve the exact valid counteroffer")
	if code, _ := buyerB.do(t, http.MethodPost, "/api/v1/action-approvals/"+counterApproval.ID.String()+"/approve",
		map[string]string{"digest": counterApproval.ActionDigest}); code != http.StatusNotFound {
		t.Fatalf("cross-buyer counter approval status=%d", code)
	}
	if code, _ := buyerA.do(t, http.MethodPost, "/api/v1/action-approvals/"+counterApproval.ID.String()+"/approve",
		map[string]string{"digest": buyerworkflow.ContentDigest("tampered")}); code == http.StatusOK {
		t.Fatal("tampered digest approved counter")
	}
	counterApproval = p1dApproveAction(t, buyerA, counterApproval)
	if counterApproval.Status != domain.ApprovalStatusApproved {
		t.Fatalf("approved counter=%+v", counterApproval)
	}

	t.Log("STEP 29 receive a materially changed quote")
	revisedQuote := p1dRecordSellerQuote(t, admin, convA.ID, map[string]any{
		"owner_id": ownerA, "seller_id": seller2, "price_amount": 93_000_000,
		"price_currency": "IRR_TOMAN", "price_basis": "unit", "quantity": 2,
	})
	if revisedQuote.Version != 2 || revisedQuote.Round != 1 || revisedQuote.Direction != "seller" ||
		revisedQuote.ID == quoteA.ID {
		t.Fatalf("revised quote=%+v", revisedQuote)
	}
	var staleStatus string
	if err := db.Pool.QueryRow(ctx, `SELECT status FROM action_approvals WHERE id=$1`, counterApproval.ID).
		Scan(&staleStatus); err != nil || staleStatus != domain.ApprovalStatusRevoked {
		t.Fatalf("changed quote left stale approval status=%q err=%v", staleStatus, err)
	}

	t.Log("STEP 30 reject the previous stale approval")
	for _, target := range []uuid.UUID{quoteA.ID, revisedQuote.ID} {
		if code, _ := buyerA.do(t, http.MethodPost, "/api/v1/conversations/"+convA.ID.String()+"/counter",
			map[string]any{"approval_id": counterApproval.ID, "quote_id": target,
				"price_amount": 88_000_000, "price_currency": "IRR_TOMAN", "price_basis": "unit", "quantity": 2}); code == http.StatusCreated {
			t.Fatalf("stale counter approval was accepted for quote %s", target)
		}
	}

	t.Log("STEP 31 review and authorize current permitted counteroffer")
	currentApproval := p1dApproveAction(t, buyerA, p1dCreateActionApproval(t, buyerA, map[string]any{
		"action_type": "counter", "conversation_id": convA.ID, "quote_id": revisedQuote.ID,
		"price_amount": 89_000_000, "price_currency": "IRR_TOMAN", "price_basis": "unit",
		"quantity": 2, "expires_at": p1cFutureExpiry(),
	}))
	if currentApproval.ID == counterApproval.ID || currentApproval.Status != domain.ApprovalStatusApproved ||
		currentApproval.QuoteVersion != 2 {
		t.Fatalf("current counter approval=%+v", currentApproval)
	}

	t.Log("STEP 32 deliver authorized action through synthetic transport")
	code, body = buyerA.do(t, http.MethodPost, "/api/v1/conversations/"+convA.ID.String()+"/counter",
		map[string]any{"approval_id": currentApproval.ID, "quote_id": revisedQuote.ID,
			"price_amount": 89_000_000, "price_currency": "IRR_TOMAN", "price_basis": "unit", "quantity": 2})
	if code != http.StatusCreated {
		t.Fatalf("counter status=%d body=%s", code, body)
	}
	var buyerQuote domain.SellerQuote
	decodeP1CData(t, body, &buyerQuote)
	if buyerQuote.Version != 3 || buyerQuote.Round != 2 || buyerQuote.Direction != "buyer" ||
		!buyerQuote.Nonbinding || !buyerQuote.Exhausted || buyerQuote.PriceAmount != 89_000_000 {
		t.Fatalf("buyer counter quote=%+v", buyerQuote)
	}
	var counterOutbound uuid.UUID
	if err := db.Pool.QueryRow(ctx, `SELECT id FROM outbound_messages WHERE conversation_id=$1
		AND status='queued' ORDER BY created_at DESC,id DESC LIMIT 1`, convA.ID).Scan(&counterOutbound); err != nil {
		t.Fatalf("queued counter outbound: %v", err)
	}
	dispatch(convA.ID)
	qtyTwo := 2
	expectedCounter := buyerworkflow.CounterMessage(89_000_000, "IRR_TOMAN", "unit", nil, &qtyTwo, 2)
	foundCounter, foundAccepted := false, false
	for _, entry := range readSyntheticLedger(t, ledger) {
		if entry.ActionID != counterOutbound.String() {
			continue
		}
		switch entry.State {
		case "request_started":
			foundCounter = true
			if entry.PeerID != seller2 || entry.Text != expectedCounter {
				t.Fatalf("counter ledger request=%+v", entry)
			}
		case "accepted":
			foundAccepted = true
		}
	}
	if !foundCounter || !foundAccepted || accepted != 5 {
		t.Fatalf("counter transport effect missing found=%v accepted=%v count=%d",
			foundCounter, foundAccepted, accepted)
	}

	t.Log("STEP 33 verify bounded negotiation state")
	code, body = buyerA.do(t, http.MethodGet, "/api/v1/conversations/"+convA.ID.String()+"/quotes", nil)
	if code != http.StatusOK {
		t.Fatalf("list A quotes status=%d body=%s", code, body)
	}
	var quotesA []domain.SellerQuote
	decodeP1CData(t, body, &quotesA)
	if len(quotesA) != 3 || quotesA[0].Status != domain.QuoteStatusSuperseded ||
		quotesA[1].Status != domain.QuoteStatusCountered || quotesA[2].ID != buyerQuote.ID ||
		quotesA[2].Round != 2 || quotesA[2].MaxRounds != 2 || !quotesA[2].Exhausted {
		t.Fatalf("bounded quotes A=%+v", quotesA)
	}
	if code, _ := buyerA.do(t, http.MethodPost, "/api/v1/action-approvals", map[string]any{
		"action_type": "counter", "conversation_id": convA.ID, "quote_id": revisedQuote.ID,
		"price_amount": 88_000_000, "price_currency": "IRR_TOMAN", "price_basis": "unit",
		"quantity": 2, "expires_at": p1cFutureExpiry(),
	}); code == http.StatusCreated {
		t.Fatal("counter approval created past bounded negotiation")
	}

	// ---- Steps 34-39: Outcome and replay. ----
	t.Log("STEP 34 record Buyer A owner-reported purchase outcome")
	if code, _ := buyerB.do(t, http.MethodPost, "/api/v1/action-approvals", map[string]any{
		"action_type": "outcome", "conversation_id": convA.ID, "outcome": "bought",
		"notes": "cross buyer outcome", "expires_at": p1cFutureExpiry(),
	}); code == http.StatusCreated {
		t.Fatal("buyer B created outcome approval for A conversation")
	}
	buyApproval := p1dApproveAction(t, buyerA, p1dCreateActionApproval(t, buyerA, map[string]any{
		"action_type": "outcome", "conversation_id": convA.ID, "outcome": "bought",
		"notes": "مالک خرید از فروشنده دوم را گزارش کرد", "expires_at": p1cFutureExpiry(),
	}))
	code, body = p1dPostOutcome(t, buyerA, convA.ID, buyApproval.ID, "bought", "مالک خرید از فروشنده دوم را گزارش کرد")
	if code != http.StatusOK {
		t.Fatalf("bought outcome status=%d body=%s", code, body)
	}
	var boughtOutcome domain.ConversationOutcome
	decodeP1CData(t, body, &boughtOutcome)
	if boughtOutcome.Outcome != domain.OutcomeBought || boughtOutcome.ConversationID != convA.ID ||
		boughtOutcome.SellerID != seller2 || boughtOutcome.ReportedBy != ownerA {
		t.Fatalf("bought outcome=%+v", boughtOutcome)
	}
	var convStateA string
	if err := db.Pool.QueryRow(ctx, `SELECT state FROM conversations WHERE id=$1`, convA.ID).
		Scan(&convStateA); err != nil || convStateA != string(domain.ConvStateCompleted) {
		t.Fatalf("conversation A state=%q err=%v", convStateA, err)
	}

	t.Log("STEP 35 record Buyer B decline/abandonment with obsolete queued action")
	bCounterApproval := p1dApproveAction(t, buyerB, p1dCreateActionApproval(t, buyerB, map[string]any{
		"action_type": "counter", "conversation_id": convB.ID, "quote_id": quoteB.ID,
		"price_amount": 87_000_000, "price_currency": "IRR_TOMAN", "price_basis": "unit",
		"quantity": 2, "expires_at": p1cFutureExpiry(),
	}))
	code, body = buyerB.do(t, http.MethodPost, "/api/v1/conversations/"+convB.ID.String()+"/counter",
		map[string]any{"approval_id": bCounterApproval.ID, "quote_id": quoteB.ID,
			"price_amount": 87_000_000, "price_currency": "IRR_TOMAN", "price_basis": "unit", "quantity": 2})
	if code != http.StatusCreated {
		t.Fatalf("B counter status=%d body=%s", code, body)
	}
	var queuedBOutbound uuid.UUID
	if err := db.Pool.QueryRow(ctx, `SELECT id FROM outbound_messages WHERE conversation_id=$1
		AND status='queued' ORDER BY created_at DESC,id DESC LIMIT 1`, convB.ID).Scan(&queuedBOutbound); err != nil {
		t.Fatalf("queued B counter outbound: %v", err)
	}
	abandonApproval := p1dApproveAction(t, buyerB, p1dCreateActionApproval(t, buyerB, map[string]any{
		"action_type": "outcome", "conversation_id": convB.ID, "outcome": "abandoned",
		"notes": "مالک این مذاکره را رها کرد", "expires_at": p1cFutureExpiry(),
	}))
	code, body = p1dPostOutcome(t, buyerB, convB.ID, abandonApproval.ID, "abandoned", "مالک این مذاکره را رها کرد")
	if code != http.StatusOK {
		t.Fatalf("abandoned outcome status=%d body=%s", code, body)
	}
	var convStateB string
	if err := db.Pool.QueryRow(ctx, `SELECT state FROM conversations WHERE id=$1`, convB.ID).
		Scan(&convStateB); err != nil || convStateB != string(domain.ConvStateCancelled) {
		t.Fatalf("conversation B state=%q err=%v", convStateB, err)
	}

	t.Log("STEP 36 verify obsolete queued actions are cancelled")
	var canceledStatus, cancelReason string
	if err := db.Pool.QueryRow(ctx, `SELECT status,COALESCE(cancel_reason,'') FROM outbound_messages WHERE id=$1`,
		queuedBOutbound).Scan(&canceledStatus, &cancelReason); err != nil ||
		canceledStatus != "cancelled" || cancelReason != "outcome_recorded" {
		t.Fatalf("obsolete queued counter status=%q reason=%q err=%v", canceledStatus, cancelReason, err)
	}
	if err := collector.DispatchOnceAudit(ctx); err != nil {
		t.Fatal(err)
	}
	if entries := readSyntheticLedger(t, ledger); countLedgerState(entries, "accepted") != accepted {
		t.Fatalf("cancelled queued action reached transport=%+v", entries)
	}

	t.Log("STEP 37 replay relevant seller replies and action requests")
	if err := router.HandlePrivateMessage(ctx, 7001,
		p1dInboundReply(910202, promptA2, seller2, "بله، موجود است، قیمت ۹۵ میلیون تومان")); err != nil {
		t.Fatal(err)
	}
	if replayClaims := listClaims(buyerA, convA.ID); len(replayClaims) != len(claimsA) {
		t.Fatalf("replayed seller reply changed claims: %d -> %d", len(claimsA), len(replayClaims))
	}
	if code, _ := admin.do(t, http.MethodPost, "/api/v1/conversations/"+convA.ID.String()+"/quotes", map[string]any{
		"owner_id": ownerA, "seller_id": seller2, "price_amount": 93_000_000,
		"price_currency": "IRR_TOMAN", "price_basis": "unit", "quantity": 2,
	}); code == http.StatusCreated {
		t.Fatal("replayed seller quote mutated completed negotiation")
	}
	if code, _ := buyerA.do(t, http.MethodPost, "/api/v1/conversations/"+convA.ID.String()+"/counter",
		map[string]any{"approval_id": currentApproval.ID, "quote_id": revisedQuote.ID,
			"price_amount": 89_000_000, "price_currency": "IRR_TOMAN", "price_basis": "unit", "quantity": 2}); code == http.StatusCreated {
		t.Fatal("replayed counter approval was accepted")
	}
	if code, _ := p1dPostOutcome(t, buyerA, convA.ID, buyApproval.ID, "bought", "مالک خرید از فروشنده دوم را گزارش کرد"); code == http.StatusOK {
		t.Fatal("replayed outcome was accepted")
	}
	if code, _ := p1dPostOutcome(t, buyerB, convB.ID, abandonApproval.ID, "abandoned", "مالک این مذاکره را رها کرد"); code == http.StatusOK {
		t.Fatal("replayed B outcome was accepted")
	}

	t.Log("STEP 38 verify no duplicate effects or outcomes")
	entries = readSyntheticLedger(t, ledger)
	if countLedgerState(entries, "request_started") != 5 || countLedgerState(entries, "accepted") != 5 ||
		countLedgerState(entries, "response_returned") != 5 || len(entries) != 15 {
		t.Fatalf("duplicate external effects ledger=%+v", entries)
	}
	var outcomes, bought, abandoned int
	if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*),
		COUNT(*) FILTER (WHERE outcome='bought'),COUNT(*) FILTER (WHERE outcome='abandoned')
		FROM conversation_outcomes WHERE owner_id IN ($1,$2)`, ownerA, ownerB).
		Scan(&outcomes, &bought, &abandoned); err != nil || outcomes != 2 || bought != 1 || abandoned != 1 {
		t.Fatalf("outcomes total=%d bought=%d abandoned=%d err=%v", outcomes, bought, abandoned, err)
	}
	if code, body := buyerA.do(t, http.MethodGet, "/api/v1/conversations/"+convA.ID.String()+"/quotes", nil); code != http.StatusOK {
		t.Fatalf("quotes A after replay status=%d body=%s", code, body)
	} else {
		var replayQuotes []domain.SellerQuote
		decodeP1CData(t, body, &replayQuotes)
		if len(replayQuotes) != 3 {
			t.Fatalf("replayed quotes count=%d", len(replayQuotes))
		}
	}
	if code, body := buyerB.do(t, http.MethodGet, "/api/v1/inbox", nil); code != http.StatusOK {
		t.Fatalf("inbox B after workflow status=%d body=%s", code, body)
	} else {
		var stillInboxB []map[string]any
		decodeP1CData(t, body, &stillInboxB)
		if len(stillInboxB) != 0 {
			t.Fatalf("buyer B inbox leaked=%+v", stillInboxB)
		}
	}

	t.Log("STEP 39 verify payment and actual purchasing execution remain disabled")
	code, body = buyerA.do(t, http.MethodPost, "/api/v1/requirements/"+reqA.ID.String()+
		"/offers/"+offer95.ID.String()+"/availability", nil)
	if code != http.StatusCreated {
		t.Fatalf("post-outcome availability draft status=%d body=%s", code, body)
	}
	var disabledDraft struct {
		Conversation domain.Conversation `json:"conversation"`
		Question     string              `json:"question"`
	}
	decodeP1CData(t, body, &disabledDraft)
	code, body = buyerA.do(t, http.MethodPost, "/api/v1/conversations/"+disabledDraft.Conversation.ID.String()+"/approve",
		map[string]string{"message": disabledDraft.Question})
	if code != http.StatusOK {
		t.Fatalf("disabled-path contact approval status=%d body=%s", code, body)
	}
	var outboundBefore int
	if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM outbound_messages WHERE conversation_id=$1`,
		disabledDraft.Conversation.ID).Scan(&outboundBefore); err != nil {
		t.Fatal(err)
	}
	commitment := p1dApproveAction(t, buyerA, p1dCreateActionApproval(t, buyerA, map[string]any{
		"action_type": "purchase_commitment", "conversation_id": disabledDraft.Conversation.ID,
		"content": "commit to purchase immediately at any price", "expires_at": p1cFutureExpiry(),
	}))
	var outboundAfter int
	if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM outbound_messages WHERE conversation_id=$1`,
		disabledDraft.Conversation.ID).Scan(&outboundAfter); err != nil || outboundAfter != outboundBefore {
		t.Fatalf("commitment approval created outbound %d -> %d err=%v", outboundBefore, outboundAfter, err)
	}
	var commitmentStatus string
	if err := db.Pool.QueryRow(ctx, `SELECT status FROM action_approvals WHERE id=$1`, commitment.ID).
		Scan(&commitmentStatus); err != nil || commitmentStatus != domain.ApprovalStatusApproved {
		t.Fatalf("commitment approval status=%q err=%v", commitmentStatus, err)
	}
	if code, _ := buyerA.do(t, http.MethodPost, "/api/v1/action-approvals", map[string]any{
		"action_type": "payment", "conversation_id": disabledDraft.Conversation.ID,
		"content": "pay seller immediately", "expires_at": p1cFutureExpiry(),
	}); code == http.StatusCreated {
		t.Fatal("payment action approval was accepted")
	}
	if entries := readSyntheticLedger(t, ledger); len(entries) != 15 {
		t.Fatalf("disabled path reached synthetic transport=%+v", entries)
	}
}
