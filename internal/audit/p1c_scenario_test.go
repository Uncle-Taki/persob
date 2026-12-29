//go:build audit

package audit_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"path/filepath"
	"strings"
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
	"github.com/perso/perso-mind/internal/telegram"
	"github.com/perso/perso-mind/internal/worker"
)

const (
	p1cScenarioBuyerAPassword = "P1cBuyerPass123!"
	p1cScenarioBuyerBPassword = "P1cBuyerPass123!"
	p1cScenarioSeller1        = int64(6101)
	p1cScenarioSeller2        = int64(6102)
)

type p1cScenarioActor struct {
	approvalID         uuid.UUID
	outboundID         uuid.UUID
	question           string
	approvalDigest     string
	contentDigest      string
	promptDigest       string
	actionIdentity     uuid.UUID
	ownerID            uuid.UUID
	approvedBy         uuid.UUID
	approvalStatus     string
	consumedEntityType string
	consumedEntityID   *uuid.UUID
	peerID             int64
	accountID          int64
	requirementID      *uuid.UUID
	requirementVersion *int
	offerID            *uuid.UUID
	bindingVersion     int
}

func p1cScenarioApproval(t *testing.T, db *postgres.DB, convID uuid.UUID) p1cScenarioActor {
	t.Helper()
	var out p1cScenarioActor
	if err := db.Pool.QueryRow(context.Background(), `SELECT id,owner_id,approved_by,action_digest,status,
		consumed_entity_type,consumed_entity_id,telegram_account_id,peer_id,requirement_id,requirement_version,
		offer_id,binding_version,action_identity
		FROM action_approvals WHERE action_type='contact' AND conversation_id=$1
		ORDER BY created_at DESC LIMIT 1`, convID).Scan(
		&out.approvalID, &out.ownerID, &out.approvedBy, &out.approvalDigest, &out.approvalStatus,
		&out.consumedEntityType, &out.consumedEntityID, &out.accountID, &out.peerID,
		&out.requirementID, &out.requirementVersion, &out.offerID, &out.bindingVersion, &out.actionIdentity); err != nil {
		t.Fatalf("load contact approval for %s: %v", convID, err)
	}
	var text string
	if err := db.Pool.QueryRow(context.Background(), `SELECT id,text,approval_id::text,action_digest,content_digest
		FROM outbound_messages WHERE conversation_id=$1 AND approval_id=$2
		ORDER BY created_at DESC LIMIT 1`, convID, out.approvalID).
		Scan(&out.outboundID, &text, new(string), &out.promptDigest, &out.contentDigest); err != nil {
		t.Fatalf("load outbound for %s: %v", convID, err)
	}
	out.question = text
	return out
}

func p1cScenarioQueueHistory(t *testing.T, b *p1cHTTPBrowser, convID uuid.UUID, conv *domain.Conversation) map[string]map[string]any {
	t.Helper()
	code, body := b.do(t, http.MethodGet, "/api/v1/conversations/"+convID.String(), nil)
	if code != http.StatusOK {
		t.Fatalf("conversation history status=%d body=%s", code, body)
	}
	var payload struct {
		Conversation domain.Conversation `json:"conversation"`
		Messages     []map[string]any    `json:"messages"`
	}
	decodeP1CData(t, body, &payload)
	if conv != nil {
		*conv = payload.Conversation
	}
	out := map[string]map[string]any{}
	for _, msg := range payload.Messages {
		if id, _ := msg["id"].(string); id != "" {
			out[id] = msg
		}
	}
	return out
}

// TestP1CCrossWorkstreamDeliveryAuthorizationScenario is the P1-C 28-step
// production-path scenario. It drives real PostgreSQL, MongoDB and Redis,
// synthetic Telegram crawl/worker ingestion, the real HTTP identity/router
// stack, a real child dispatcher process killed after transport acceptance,
// and a durable independent transport effect ledger.
func TestP1CCrossWorkstreamDeliveryAuthorizationScenario(t *testing.T) {
	ctx := context.Background()
	db := database(t, true)
	mongoDB := mongoFixture(t)
	rc := redisFixture(t)

	base, svc := newP1CProductionServer(t, db)
	if err := svc.Bootstrap(ctx, uuid.New(), "p1cadmin", "P1cAdminPass123!"); err != nil {
		t.Fatal(err)
	}
	admin := newP1CBrowser(t, base)
	admin.login(t, "p1cadmin", "P1cAdminPass123!")
	ownerA := createP1CUser(t, admin, "buyer", "p1cscenarioa", p1cScenarioBuyerAPassword)
	ownerB := createP1CUser(t, admin, "buyer", "p1cscenariob", p1cScenarioBuyerBPassword)
	buyerA := newP1CBrowser(t, base)
	buyerA.login(t, "p1cscenarioa", p1cScenarioBuyerAPassword)
	buyerB := newP1CBrowser(t, base)
	buyerB.login(t, "p1cscenariob", p1cScenarioBuyerBPassword)

	// The deterministic extractor produces "iPhone 15 Pro"; the purchaser
	// requirement uses the Persian catalog alias for the same product.
	productRepo := postgres.NewProductRepo(db)
	product := &domain.Product{ID: uuid.New(), Name: "iPhone 15 Pro", NormalizedName: "iphone 15 pro",
		Brand: "Apple", Model: "15 Pro", Category: "Smartphone"}
	if err := productRepo.Create(ctx, product); err != nil {
		t.Fatal(err)
	}
	if err := productRepo.AddAlias(ctx, &domain.ProductAlias{ProductID: product.ID,
		Alias: "آیفون ۱۵ پرو", NormalizedAlias: "آیفون ۱۵ پرو", Locale: "fa", AliasType: "alternative_name"}); err != nil {
		t.Fatal(err)
	}

	// ---- Step 1: Configure authorized Telegram sources. ----
	t.Log("STEP 01 configure authorized Telegram sources")
	createSource := func(address string) *domain.TelegramSource {
		code, body := admin.do(t, http.MethodPost, "/api/v1/sources", map[string]any{
			"address": address, "expected_type": "",
		})
		if code != http.StatusCreated {
			t.Fatalf("create source %s status=%d body=%s", address, code, body)
		}
		var source domain.TelegramSource
		decodeP1CData(t, body, &source)
		if source.ID == uuid.Nil || source.TelegramPeerID == 0 || !source.IsActive ||
			source.IngestionStatus != domain.IngestionStatusActive {
			t.Fatalf("created source not active: %+v", source)
		}
		return &source
	}
	source1 := createSource("-1009101")
	source2 := createSource("-1009102")
	assignBuyers := func(sourceID uuid.UUID, buyerIDs []uuid.UUID) p1cAssignmentState {
		current := p1cAssignments(t, admin, sourceID)
		code, body := admin.do(t, http.MethodPut, "/api/v1/sources/"+sourceID.String()+"/assignments",
			map[string]any{"buyer_ids": buyerIDs, "version": current.Version})
		if code != http.StatusOK {
			t.Fatalf("assign source %s status=%d body=%s", sourceID, code, body)
		}
		var state p1cAssignmentState
		decodeP1CData(t, body, &state)
		return state
	}
	assignBuyers(source1.ID, []uuid.UUID{ownerA, ownerB})
	assignBuyers(source2.ID, []uuid.UUID{ownerA, ownerB})
	permRepo := postgres.NewSourcePermissionRepo(db)
	for _, source := range []*domain.TelegramSource{source1, source2} {
		if err := permRepo.Grant(ctx, source.ID, "contact", 30,
			"synthetic P1-C scenario consent", ownerA, time.Now().Add(30*24*time.Hour)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Pool.Exec(ctx, `INSERT INTO telegram_peer_cache(peer_id,access_hash,telegram_account_id)
		VALUES($1,123456789,7001),($2,123456790,7001)
		ON CONFLICT(peer_id) DO UPDATE SET access_hash=EXCLUDED.access_hash,telegram_account_id=EXCLUDED.telegram_account_id`,
		p1cScenarioSeller1, p1cScenarioSeller2); err != nil {
		t.Fatal(err)
	}

	// Production queue and worker pipeline backed by real MongoDB/Redis.
	stream := "audit:p1c-scenario:" + uuid.NewString()
	group := "p1c-scenario"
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
	manager := conversation.NewManager(cfg, convRepo, nil, postgres.NewAuditRepo(db), nil, nil)
	manager.SetSellerRepo(postgres.NewSellerProfileRepo(db))
	offerRepo := postgres.NewOfferRepo(db)
	processor := worker.NewMessageProcessor(cfg, messagesRepo, extractions, nil, nil,
		matching.NewMatcher(productRepo), offerRepo, productRepo, postgres.NewInterestRepo(db),
		postgres.NewSellerProfileRepo(db), postgres.NewMatchResultRepo(db), manager, nil, nil)
	processor.SetSourceRepo(postgres.NewTelegramSourceRepo(db))
	processor.SetSourcePermissionRepo(permRepo)

	publish := func(source *domain.TelegramSource, seller int64, msgID int64, text string, date time.Time, edited *time.Time) {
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
	}
	consumeNew := func(consumer string, expected int) int {
		processed := 0
		for processed < expected {
			streams, err := rc.Rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
				Group: group, Consumer: consumer, Streams: []string{stream, ">"},
				Count: int64(expected - processed), Block: 2 * time.Second,
			}).Result()
			if err != nil {
				t.Fatalf("consume scenario stream: %v", err)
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
		return processed
	}

	// ---- Step 2: Ingest valid listings and produce compatible opportunities. ----
	t.Log("STEP 02 ingest valid listings and produce compatible opportunities")
	initialRevision := time.Now().UTC().Add(-2 * time.Hour).Truncate(time.Second)
	seller1Text := "فروش ۱ عدد آیفون ۱۵ پرو ۲۵۶ گیگ قیمت ۹۷ میلیون تومان تهران"
	seller2Text := "فروش ۱ عدد آیفون ۱۵ پرو ۲۵۶ گیگ قیمت ۹۶ میلیون تومان تهران"
	publish(source1, p1cScenarioSeller1, 701, seller1Text, initialRevision, nil)
	publish(source2, p1cScenarioSeller2, 702, seller2Text, initialRevision, nil)
	if n := consumeNew("p1c-scenario-initial", 2); n != 2 {
		t.Fatalf("initial listing consume=%d want 2", n)
	}
	for _, pair := range []struct {
		seller int64
		text   string
	}{{p1cScenarioSeller1, seller1Text}, {p1cScenarioSeller2, seller2Text}} {
		var offerCount int
		if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM offers o JOIN products p ON p.id=o.product_id
			WHERE o.seller_id=$1 AND p.id=$2 AND o.listing_status='active'`, pair.seller, product.ID).Scan(&offerCount); err != nil {
			t.Fatal(err)
		}
		if offerCount != 1 {
			t.Fatalf("seller %d active compatible offer count=%d want 1", pair.seller, offerCount)
		}
		var chatID int64
		if pair.seller == p1cScenarioSeller1 {
			chatID = source1.TelegramPeerID
		} else {
			chatID = source2.TelegramPeerID
		}
		extracted, err := extractions.GetByMessageID(ctx, fmt.Sprintf("%d_%d", chatID, map[int64]int64{p1cScenarioSeller1: 701, p1cScenarioSeller2: 702}[pair.seller]))
		if err != nil || extracted == nil || extracted.Classification != domain.ClassificationSeller {
			t.Fatalf("Mongo extraction for seller %d: %+v err=%v", pair.seller, extracted, err)
		}
		mongoMsg, err := messagesRepo.GetByChatAndMessageID(ctx, chatID, map[int64]int64{p1cScenarioSeller1: 701, p1cScenarioSeller2: 702}[pair.seller])
		if err != nil || mongoMsg == nil || mongoMsg.MessageText != pair.text {
			t.Fatalf("Mongo raw message for seller %d: %+v err=%v", pair.seller, mongoMsg, err)
		}
	}
	// Both assigned buyers can see both active catalog-compatible opportunities.
	offerIDsByBuyer := func(b *p1cHTTPBrowser) map[uuid.UUID]bool {
		code, body := b.do(t, http.MethodGet, "/api/v1/offers?limit=50&product_id="+product.ID.String(), nil)
		if code != http.StatusOK {
			t.Fatalf("buyer offers status=%d body=%s", code, body)
		}
		return p1cOfferIDSet(t, body)
	}
	offersA := offerIDsByBuyer(buyerA)
	offersB := offerIDsByBuyer(buyerB)
	if len(offersA) != 2 || len(offersB) != 2 {
		t.Fatalf("initial opportunities A=%v B=%v", offersA, offersB)
	}

	// ---- Step 3: Create a purchasing requirement for each buyer. ----
	t.Log("STEP 03 create a purchasing requirement for each buyer")
	requirementText := "خرید ۱ عدد آیفون ۱۵ پرو تا ۹۸۰۰۰۰۰۰ تومان تهران تا ۳ روز"
	previewRequirement := func(b *p1cHTTPBrowser) *domain.OwnerRequirement {
		code, body := b.do(t, http.MethodPost, "/api/v1/requirements/preview", map[string]any{"text": requirementText})
		if code != http.StatusOK {
			t.Fatalf("preview requirement status=%d body=%s", code, body)
		}
		var payload struct {
			Requirement domain.OwnerRequirement `json:"requirement"`
		}
		decodeP1CData(t, body, &payload)
		if payload.Requirement.Status == "confirmed" || payload.Requirement.Current == nil ||
			payload.Requirement.Current.ProductID == nil || *payload.Requirement.Current.ProductID != product.ID ||
			payload.Requirement.Current.Quantity == nil || *payload.Requirement.Current.Quantity != 1 {
			t.Fatalf("preview requirement not exact draft: %+v", payload.Requirement)
		}
		return &payload.Requirement
	}
	reqA := previewRequirement(buyerA)
	reqB := previewRequirement(buyerB)
	var activeInterests int
	if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM interests WHERE product_id=$1 AND buy_enabled`, product.ID).Scan(&activeInterests); err != nil {
		t.Fatal(err)
	}
	if activeInterests != 0 {
		t.Fatalf("unconfirmed requirements activated %d interests", activeInterests)
	}

	// ---- Step 4: Confirm the exact requirement versions. ----
	t.Log("STEP 04 confirm exact requirement versions")
	confirmRequirement := func(b *p1cHTTPBrowser, req *domain.OwnerRequirement) *domain.OwnerRequirement {
		version := req.CurrentVersion
		digest := req.Current.Digest
		code, body := b.do(t, http.MethodPost, "/api/v1/requirements/"+req.ID.String()+"/confirm",
			map[string]any{"version": version, "digest": digest})
		if code != http.StatusOK {
			t.Fatalf("confirm requirement status=%d body=%s", code, body)
		}
		var confirmed domain.OwnerRequirement
		decodeP1CData(t, body, &confirmed)
		if confirmed.Status != domain.RequirementStatusConfirmed || confirmed.ConfirmedVersion == nil ||
			*confirmed.ConfirmedVersion != version || confirmed.Current == nil ||
			confirmed.Current.Version != version || confirmed.Current.Digest != digest ||
			confirmed.Current.ActivatedInterestID == nil {
			t.Fatalf("confirmed requirement mismatch: %+v", confirmed)
		}
		return &confirmed
	}
	reqA = confirmRequirement(buyerA, reqA)
	reqB = confirmRequirement(buyerB, reqB)
	if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM interests WHERE product_id=$1 AND buy_enabled`, product.ID).Scan(&activeInterests); err != nil || activeInterests != 2 {
		t.Fatalf("confirmed requirements activated %d interests err=%v", activeInterests, err)
	}

	// ---- Step 5: Generate eligible contact drafts. ----
	t.Log("STEP 05 generate eligible contact drafts")
	revisedRevision := initialRevision.Add(30 * time.Minute)
	publish(source1, p1cScenarioSeller1, 701, seller1Text, initialRevision, &revisedRevision)
	publish(source2, p1cScenarioSeller2, 702, seller2Text, initialRevision, &revisedRevision)
	if n := consumeNew("p1c-scenario-revised", 2); n != 2 {
		t.Fatalf("revised listing consume=%d want 2", n)
	}
	for _, b := range []*p1cHTTPBrowser{buyerA, buyerB} {
		code, body := b.do(t, http.MethodGet, "/api/v1/matches?limit=50", nil)
		if code != http.StatusOK {
			t.Fatalf("matches status=%d body=%s", code, body)
		}
		var matches []domain.OfferMatchResult
		decodeP1CData(t, body, &matches)
		if len(matches) != 2 {
			t.Fatalf("eligible matches=%d want 2: %+v", len(matches), matches)
		}
		for _, m := range matches {
			if m.Decision != "eligible" || m.UserID != b.userID || m.ProductID != product.ID {
				t.Fatalf("unexpected match %+v", m)
			}
		}
	}
	convFor := func(owner uuid.UUID, sourceID uuid.UUID, seller int64) *domain.Conversation {
		var id uuid.UUID
		if err := db.Pool.QueryRow(ctx, `SELECT c.id FROM conversations c JOIN offers o ON o.id=c.offer_id
			WHERE c.owner_id=$1 AND o.source_id=$2 AND c.seller_id=$3
			  AND c.state='AWAITING_APPROVAL' AND c.invalidated_at IS NULL
			ORDER BY c.created_at DESC LIMIT 1`, owner, sourceID, seller).Scan(&id); err != nil {
			t.Fatalf("load draft conversation owner=%s source=%s seller=%d: %v", owner, sourceID, seller, err)
		}
		c, err := convRepo.GetByID(ctx, id)
		if err != nil || c == nil {
			t.Fatalf("draft conversation %s: %+v err=%v", id, c, err)
		}
		if c.OwnerID == nil || *c.OwnerID != owner || c.OfferID == nil {
			t.Fatalf("draft binding mismatch: %+v", c)
		}
		return c
	}
	convA1 := convFor(ownerA, source1.ID, p1cScenarioSeller1)
	convB1 := convFor(ownerB, source1.ID, p1cScenarioSeller1)
	convA2 := convFor(ownerA, source2.ID, p1cScenarioSeller2)
	convB2 := convFor(ownerB, source2.ID, p1cScenarioSeller2)
	if convA1.ID == convB1.ID || convA1.ID == convA2.ID || convB2.ID == convA1.ID || convB2.ID == convA2.ID {
		t.Fatal("draft conversations are not distinct per buyer/source")
	}

	// ---- Step 6: Verify cross-buyer isolation. ----
	t.Log("STEP 06 verify cross-buyer isolation")
	if code, body := buyerB.do(t, http.MethodGet, "/api/v1/conversations/"+convA1.ID.String(), nil); code != http.StatusNotFound {
		t.Fatalf("cross-buyer conversation read status=%d body=%s", code, body)
	}
	if code, body := buyerA.do(t, http.MethodGet, "/api/v1/conversations/"+convB1.ID.String(), nil); code != http.StatusNotFound {
		t.Fatalf("cross-buyer reverse conversation read status=%d body=%s", code, body)
	}
	if code, body := buyerB.do(t, http.MethodGet, "/api/v1/requirements/"+reqA.ID.String(), nil); code != http.StatusNotFound {
		t.Fatalf("cross-buyer requirement read status=%d body=%s", code, body)
	}
	if code, body := buyerA.do(t, http.MethodPost, "/api/v1/requirements/"+reqB.ID.String()+"/abandon", nil); code != http.StatusNotFound {
		t.Fatalf("cross-buyer requirement mutation status=%d body=%s", code, body)
	}
	if code, body := buyerB.do(t, http.MethodPost, "/api/v1/conversations/"+convA1.ID.String()+"/approve",
		map[string]string{"message": "cross buyer"}); code != http.StatusNotFound {
		t.Fatalf("cross-buyer approval status=%d body=%s", code, body)
	}
	for _, pair := range []struct {
		b    *p1cHTTPBrowser
		conv map[uuid.UUID]bool
		req  map[uuid.UUID]bool
	}{
		{buyerA, map[uuid.UUID]bool{convA1.ID: true, convA2.ID: true}, map[uuid.UUID]bool{reqA.ID: true}},
		{buyerB, map[uuid.UUID]bool{convB1.ID: true, convB2.ID: true}, map[uuid.UUID]bool{reqB.ID: true}},
	} {
		code, body := pair.b.do(t, http.MethodGet, "/api/v1/conversations?limit=100", nil)
		if code != http.StatusOK {
			t.Fatalf("conversation list status=%d body=%s", code, body)
		}
		gotConv := p1cConversationIDSet(t, body)
		if len(gotConv) != 2 {
			t.Fatalf("conversation list isolation got=%v want=%v", gotConv, pair.conv)
		}
		for id := range pair.conv {
			if !gotConv[id] {
				t.Fatalf("conversation list omitted own %s got=%v", id, gotConv)
			}
		}
		code, body = pair.b.do(t, http.MethodGet, "/api/v1/requirements", nil)
		if code != http.StatusOK {
			t.Fatalf("requirements list status=%d body=%s", code, body)
		}
		gotReq := p1cRequirementIDSet(t, body)
		if len(gotReq) != 1 {
			t.Fatalf("requirement isolation got=%v", gotReq)
		}
		for id := range pair.req {
			if !gotReq[id] {
				t.Fatalf("requirement list omitted own %s got=%v", id, gotReq)
			}
		}
	}

	// ---- Step 7: Authorize one exact seller question. ----
	t.Log("STEP 07 authorize one exact seller question")
	authorizeQuestion := func(b *p1cHTTPBrowser, conv *domain.Conversation, question string) p1cScenarioActor {
		code, body := b.do(t, http.MethodPost, "/api/v1/conversations/"+conv.ID.String()+"/approve",
			map[string]string{"message": question})
		if code != http.StatusOK {
			t.Fatalf("authorize exact question status=%d body=%s", code, body)
		}
		actor := p1cScenarioApproval(t, db, conv.ID)
		if actor.question != question || actor.ownerID != b.userID || actor.approvedBy != b.userID ||
			actor.approvalStatus != "used" || actor.consumedEntityType != "conversation" ||
			actor.consumedEntityID == nil || *actor.consumedEntityID != conv.ID ||
			actor.bindingVersion != 1 || actor.approvalDigest == "" || actor.actionIdentity != actor.approvalID ||
			actor.accountID != 7001 || actor.peerID != conv.SellerID ||
			actor.requirementID == nil || actor.requirementVersion == nil || actor.offerID == nil ||
			actor.contentDigest != buyerworkflow.ContentDigest(question) ||
			actor.promptDigest != buyerworkflow.PromptDigest(actor.approvalDigest, actor.outboundID, actor.contentDigest) {
			t.Fatalf("exact question approval binding invalid: %+v", actor)
		}
		return actor
	}
	questionA1 := "سلام، آیا آیفون ۱۵ پرو با گارانتی موجود است؟"
	actionA1 := authorizeQuestion(buyerA, convA1, questionA1)
	var outboundStatus, outboundText string
	if err := db.Pool.QueryRow(ctx, `SELECT status,text FROM outbound_messages WHERE id=$1`, actionA1.outboundID).
		Scan(&outboundStatus, &outboundText); err != nil {
		t.Fatal(err)
	}
	if outboundStatus != "queued" || outboundText != questionA1 {
		t.Fatalf("queued action status=%s text=%q", outboundStatus, outboundText)
	}

	// ---- Step 8: Attempt to alter the authorized message. ----
	t.Log("STEP 08 attempt to alter the authorized message")
	ledger := filepath.Join(t.TempDir(), "p1c-scenario-effects.jsonl")
	altered := questionA1 + " (تغییر یافته)"
	if _, err := db.Pool.Exec(ctx, `UPDATE outbound_messages SET text=$2 WHERE id=$1`, actionA1.outboundID, altered); err != nil {
		t.Fatal(err)
	}

	// ---- Step 9: Verify the altered action is rejected. ----
	t.Log("STEP 09 verify the altered action is rejected")
	collector := newP1CAuditedCollector(t, db, 7001, syntheticNormalConfig(ledger))
	if err := collector.DispatchOnceAudit(ctx); err != nil {
		t.Fatal(err)
	}
	if entries := readSyntheticLedger(t, ledger); len(entries) != 0 {
		t.Fatalf("altered authorized action reached transport: %+v", entries)
	}
	var cancelReason string
	if err := db.Pool.QueryRow(ctx, `SELECT status,COALESCE(cancel_reason,'') FROM outbound_messages WHERE id=$1`, actionA1.outboundID).
		Scan(&outboundStatus, &cancelReason); err != nil {
		t.Fatal(err)
	}
	if outboundStatus != "cancelled" || cancelReason != "claim_invalidated" {
		t.Fatalf("altered action status=%s reason=%s", outboundStatus, cancelReason)
	}
	var actionA1ApprovalStatus string
	if err := db.Pool.QueryRow(ctx, `SELECT status FROM action_approvals WHERE id=$1`, actionA1.approvalID).Scan(&actionA1ApprovalStatus); err != nil || actionA1ApprovalStatus != "used" {
		t.Fatalf("altered action approval status=%q err=%v", actionA1ApprovalStatus, err)
	}

	// ---- Step 10: Claim the valid authorized action. ----
	t.Log("STEP 10 claim the valid authorized action")
	questionA2 := "سلام، آیا آیفون ۱۵ پرو ۲۵۶ گیگ با گارانتی و موجودی یک عدد دارید؟"
	actionA2 := authorizeQuestion(buyerA, convA2, questionA2)
	var initialGeneration int64
	if err := db.Pool.QueryRow(ctx, `SELECT claim_generation FROM outbound_messages WHERE id=$1`, actionA2.outboundID).
		Scan(&initialGeneration); err != nil {
		t.Fatal(err)
	}
	schema := currentAuditSchema(t, db)
	dir := t.TempDir()
	signalPath := filepath.Join(dir, "signal.jsonl")
	barrierPath := filepath.Join(dir, "release")
	fixture := &p1cOutboxFixture{db: db, owner: ownerA, source: source2, product: product,
		request: reqA, conv: convA2, outbound: actionA2.outboundID}
	child := startDispatcherChild(t, fixture, schema, ledger, telegram.SyntheticFaultBlockAfterAccepted, signalPath, barrierPath)
	waitFor(t, 15*time.Second, "valid action claim and transport acceptance", func() bool {
		var status string
		var marker *time.Time
		var generation int64
		if err := db.Pool.QueryRow(ctx, `SELECT status,send_started_at,claim_generation FROM outbound_messages WHERE id=$1`, actionA2.outboundID).
			Scan(&status, &marker, &generation); err != nil {
			return false
		}
		return status == "sending" && marker != nil && generation > initialGeneration &&
			countLedgerState(readSyntheticLedger(t, ledger), "accepted") == 1
	})
	waitForSignal(t, signalPath, "after_accepted", 10*time.Second)

	// ---- Step 11: Simulate external transport acceptance. ----
	t.Log("STEP 11 simulate external transport acceptance")
	entries := readSyntheticLedger(t, ledger)
	if countLedgerState(entries, "request_started") != 1 || countLedgerState(entries, "accepted") != 1 ||
		countLedgerState(entries, "response_returned") != 0 {
		t.Fatalf("accepted ledger state: %+v", entries)
	}
	for _, entry := range entries {
		if entry.ActionID != actionA2.outboundID.String() {
			t.Fatalf("ledger action identity mismatch: %+v", entry)
		}
		if entry.State == "request_started" && (entry.PeerID != p1cScenarioSeller2 || entry.Text != questionA2) {
			t.Fatalf("ledger request content mismatch: %+v", entry)
		}
	}

	// ---- Step 12: Kill the dispatcher before local result persistence. ----
	t.Log("STEP 12 kill the dispatcher before local result persistence")
	child.kill(t)
	// Age the dead synthetic claim past the production five-minute threshold so
	// this scenario tests recovery without a five-minute wait.
	if _, err := db.Pool.Exec(ctx, `UPDATE outbound_messages
		SET claimed_at=NOW()-INTERVAL '6 minutes',send_started_at=NOW()-INTERVAL '6 minutes'
		WHERE id=$1`, actionA2.outboundID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(ctx, `UPDATE outbound_exchanges
		SET lease_until=NOW()-INTERVAL '1 second' WHERE outbound_id=$1 AND state='sending'`, actionA2.outboundID); err != nil {
		t.Fatal(err)
	}
	if recovered, err := postgres.NewConversationRepo(db).RecoverAbandonedClaims(ctx); err != nil || recovered != 1 {
		t.Fatalf("maintenance recovery of cross-workstream claim=%d err=%v", recovered, err)
	}
	var preRestartMarker *time.Time
	if err := db.Pool.QueryRow(ctx, `SELECT status,send_started_at FROM outbound_messages WHERE id=$1`, actionA2.outboundID).
		Scan(&outboundStatus, &preRestartMarker); err != nil {
		t.Fatal(err)
	}
	if outboundStatus != "uncertain" || preRestartMarker == nil {
		t.Fatalf("independent maintenance recovery status=%s marker=%v", outboundStatus, preRestartMarker)
	}

	// ---- Step 13: Restart the dispatcher. ----
	t.Log("STEP 13 restart the dispatcher")
	replacement := startDispatcherChild(t, fixture, schema, ledger, telegram.SyntheticFaultNormal, signalPath, barrierPath)
	waitFor(t, 20*time.Second, "restarted dispatcher preserves uncertainty", func() bool {
		var status string
		if err := db.Pool.QueryRow(ctx, `SELECT status FROM outbound_messages WHERE id=$1`, actionA2.outboundID).Scan(&status); err != nil {
			return false
		}
		return status == "uncertain"
	})

	// ---- Step 14: Verify the uncertain state remains visible. ----
	t.Log("STEP 14 verify uncertain state remains visible")
	var durableConv domain.Conversation
	history := p1cScenarioQueueHistory(t, buyerA, convA2.ID, &durableConv)
	if durableConv.State != domain.ConvStatePaused {
		t.Fatalf("uncertain conversation state=%s want PAUSED", durableConv.State)
	}
	uncertainEntry, ok := history[actionA2.outboundID.String()]
	if !ok {
		t.Fatalf("owner-visible history missing outbound action %s: %v", actionA2.outboundID, history)
	}
	if uncertainEntry["status"] != "uncertain" || uncertainEntry["delivered"] != false ||
		strings.TrimSpace(fmt.Sprint(uncertainEntry["uncertain_reason"])) == "" ||
		strings.TrimSpace(fmt.Sprint(uncertainEntry["last_error"])) == "" {
		t.Fatalf("owner-visible uncertain entry not explicit: %+v", uncertainEntry)
	}
	var reason string
	var marker *time.Time
	if err := db.Pool.QueryRow(ctx, `SELECT status,uncertain_reason,send_started_at FROM outbound_messages WHERE id=$1`, actionA2.outboundID).
		Scan(&outboundStatus, &reason, &marker); err != nil {
		t.Fatal(err)
	}
	if outboundStatus != "uncertain" || reason == "" || marker == nil {
		t.Fatalf("durable uncertain row status=%s reason=%q marker=%v", outboundStatus, reason, marker)
	}

	// ---- Step 15: Verify the external effect is not automatically repeated. ----
	t.Log("STEP 15 verify external effect is not automatically repeated")
	time.Sleep(600 * time.Millisecond)
	entries = readSyntheticLedger(t, ledger)
	if countLedgerState(entries, "request_started") != 1 || countLedgerState(entries, "accepted") != 1 ||
		countLedgerState(entries, "response_returned") != 0 {
		t.Fatalf("replacement repeated or altered external effects: %+v", entries)
	}
	replacement.kill(t)
	var recoveryAudits int
	if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM audit_logs WHERE action='outbound.claim_recovered' AND entity_id=$1`,
		actionA2.outboundID.String()).Scan(&recoveryAudits); err != nil || recoveryAudits != 1 {
		t.Fatalf("recovery audit count=%d err=%v", recoveryAudits, err)
	}

	// ---- Step 16: Reject disposition by an unauthorized user. ----
	t.Log("STEP 16 reject disposition by an unauthorized user")
	disposition := map[string]any{"outbound_id": actionA2.outboundID, "disposition": "sent",
		"evidence": "synthetic transport ledger accepted action " + actionA2.outboundID.String()}
	for _, b := range []*p1cHTTPBrowser{buyerA, buyerB} {
		code, body := b.do(t, http.MethodPost, "/api/v1/conversations/"+convA2.ID.String()+"/delivery", disposition)
		if code != http.StatusForbidden {
			t.Fatalf("unauthorized disposition status=%d body=%s", code, body)
		}
	}
	var dispositionAudits int
	if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM audit_logs WHERE action='outbound.delivery_disposition'`).Scan(&dispositionAudits); err != nil || dispositionAudits != 0 {
		t.Fatalf("unauthorized disposition created audit=%d err=%v", dispositionAudits, err)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT status FROM outbound_messages WHERE id=$1`, actionA2.outboundID).Scan(&outboundStatus); err != nil || outboundStatus != "uncertain" {
		t.Fatalf("unauthorized disposition changed status=%s err=%v", outboundStatus, err)
	}

	// ---- Step 17: Record an authorized and audited disposition. ----
	t.Log("STEP 17 record an authorized and audited disposition")
	code, body := admin.do(t, http.MethodPost, "/api/v1/conversations/"+convA2.ID.String()+"/delivery", disposition)
	if code != http.StatusOK {
		t.Fatalf("authorized disposition status=%d body=%s", code, body)
	}
	var resolved struct {
		OutboundID uuid.UUID `json:"outbound_id"`
		Status     string    `json:"status"`
		Idempotent bool      `json:"idempotent"`
	}
	decodeP1CData(t, body, &resolved)
	if resolved.OutboundID != actionA2.outboundID || resolved.Status != "sent" || resolved.Idempotent {
		t.Fatalf("authorized disposition response=%+v", resolved)
	}
	var auditActor uuid.UUID
	var auditEvidence, auditDisposition string
	if err := db.Pool.QueryRow(ctx, `SELECT actor_id,payload->>'evidence',payload->>'disposition'
		FROM audit_logs WHERE action='outbound.delivery_disposition' AND entity_id=$1`,
		actionA2.outboundID.String()).Scan(&auditActor, &auditEvidence, &auditDisposition); err != nil {
		t.Fatal(err)
	}
	if auditActor != admin.userID || auditDisposition != "sent" || auditEvidence != disposition["evidence"] {
		t.Fatalf("disposition audit actor=%s disposition=%s evidence=%q", auditActor, auditDisposition, auditEvidence)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT status FROM outbound_messages WHERE id=$1`, actionA2.outboundID).Scan(&outboundStatus); err != nil || outboundStatus != "sent" {
		t.Fatalf("disposition did not resolve outbound status=%s err=%v", outboundStatus, err)
	}
	history = p1cScenarioQueueHistory(t, buyerA, convA2.ID, &durableConv)
	if sentEntry, ok := history[actionA2.outboundID.String()]; !ok || sentEntry["status"] != "sent" || sentEntry["delivered"] != true {
		t.Fatalf("owner-visible sent entry invalid: %+v", sentEntry)
	}

	// ---- Step 18: Verify duplicate disposition is idempotent. ----
	t.Log("STEP 18 verify duplicate disposition is idempotent")
	code, body = admin.do(t, http.MethodPost, "/api/v1/conversations/"+convA2.ID.String()+"/delivery", disposition)
	if code != http.StatusOK {
		t.Fatalf("duplicate disposition status=%d body=%s", code, body)
	}
	decodeP1CData(t, body, &resolved)
	if resolved.Status != "sent" || !resolved.Idempotent {
		t.Fatalf("duplicate disposition response=%+v", resolved)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM audit_logs WHERE action='outbound.delivery_disposition'`).Scan(&dispositionAudits); err != nil || dispositionAudits != 1 {
		t.Fatalf("duplicate disposition audit count=%d err=%v", dispositionAudits, err)
	}
	if entries := readSyntheticLedger(t, ledger); len(entries) != 2 {
		t.Fatalf("disposition changed external ledger: %+v", entries)
	}

	// ---- Step 19: Create another independently authorized action. ----
	t.Log("STEP 19 create another independently authorized action")
	questionB1 := "سلام، آیفون ۱۵ پرو ۲۵۶ گیگ موجود است؟"
	actionB1 := authorizeQuestion(buyerB, convB1, questionB1)
	if actionB1.outboundID == actionA2.outboundID || actionB1.approvalID == actionA2.approvalID ||
		actionB1.approvalDigest == actionA2.approvalDigest || actionB1.ownerID != ownerB ||
		actionB1.peerID != p1cScenarioSeller1 {
		t.Fatalf("second action not independent: %+v vs A2=%+v", actionB1, actionA2)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT status FROM outbound_messages WHERE id=$1`, actionB1.outboundID).Scan(&outboundStatus); err != nil || outboundStatus != "queued" {
		t.Fatalf("second action outbound status=%s err=%v", outboundStatus, err)
	}

	// ---- Step 20: Revoke source access before transport starts. ----
	t.Log("STEP 20 revoke source access before transport starts")
	assignments := p1cAssignments(t, admin, source1.ID)
	code, body = admin.do(t, http.MethodPut, "/api/v1/sources/"+source1.ID.String()+"/assignments",
		map[string]any{"buyer_ids": []uuid.UUID{ownerA}, "version": assignments.Version})
	if code != http.StatusOK {
		t.Fatalf("revoke buyer B source access status=%d body=%s", code, body)
	}
	afterAssignments := p1cAssignments(t, admin, source1.ID)
	if len(afterAssignments.BuyerIDs) != 1 || afterAssignments.BuyerIDs[0] != ownerA ||
		afterAssignments.Version != assignments.Version+1 {
		t.Fatalf("assignments after revocation=%+v", afterAssignments)
	}
	if code, body := buyerB.do(t, http.MethodGet, "/api/v1/sources/"+source1.ID.String(), nil); code != http.StatusForbidden {
		t.Fatalf("revoked buyer source detail status=%d body=%s", code, body)
	}
	if code, body := buyerB.do(t, http.MethodGet, "/api/v1/conversations/"+convB1.ID.String(), nil); code != http.StatusNotFound {
		t.Fatalf("revoked buyer conversation read status=%d body=%s", code, body)
	}
	var invalidatedReason, b1CancelReason string
	var b1Revoked bool
	if err := db.Pool.QueryRow(ctx, `SELECT COALESCE(invalidated_reason,'') FROM conversations WHERE id=$1`, convB1.ID).Scan(&invalidatedReason); err != nil {
		t.Fatal(err)
	}
	if invalidatedReason != "source_assignment_replaced" {
		t.Fatalf("revoked conversation invalidated_reason=%q", invalidatedReason)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT status,COALESCE(cancel_reason,'') FROM outbound_messages WHERE id=$1`, actionB1.outboundID).
		Scan(&outboundStatus, &b1CancelReason); err != nil {
		t.Fatal(err)
	}
	if outboundStatus != "cancelled" || b1CancelReason != "source_assignment_changed" {
		t.Fatalf("revoked queued action status=%s reason=%s", outboundStatus, b1CancelReason)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT revoked_at IS NOT NULL FROM action_approvals WHERE id=$1`, actionB1.approvalID).Scan(&b1Revoked); err != nil || !b1Revoked {
		t.Fatalf("revoked action approval revoked=%v err=%v", b1Revoked, err)
	}

	// ---- Step 21: Verify zero new effects. ----
	t.Log("STEP 21 verify zero new effects")
	collector = newP1CAuditedCollector(t, db, 7001, syntheticNormalConfig(ledger))
	if err := collector.DispatchOnceAudit(ctx); err != nil {
		t.Fatal(err)
	}
	entries = readSyntheticLedger(t, ledger)
	if len(entries) != 2 || countLedgerState(entries, "request_started") != 1 || countLedgerState(entries, "accepted") != 1 {
		t.Fatalf("revoked source action produced external effects: %+v", entries)
	}
	for _, entry := range entries {
		if entry.ActionID == actionB1.outboundID.String() {
			t.Fatalf("revoked queued action reached transport: %+v", entry)
		}
	}

	// ---- Step 22: Create an eligible action for another authorized source. ----
	t.Log("STEP 22 create an eligible action for another authorized source")
	if code, body := buyerB.do(t, http.MethodGet, "/api/v1/sources/"+source2.ID.String(), nil); code != http.StatusOK {
		t.Fatalf("authorized second source detail status=%d body=%s", code, body)
	}
	questionB2 := "سلام، آیا آیفون ۱۵ پرو ۲۵۶ گیگ با گارانتی موجود است؟"
	actionB2 := authorizeQuestion(buyerB, convB2, questionB2)
	if actionB2.ownerID != ownerB || actionB2.peerID != p1cScenarioSeller2 ||
		actionB2.outboundID == actionA2.outboundID || actionB2.actionIdentity == actionB1.actionIdentity {
		t.Fatalf("third action binding invalid: %+v", actionB2)
	}

	// ---- Step 23: Activate emergency halt. ----
	t.Log("STEP 23 activate emergency halt")
	code, body = admin.do(t, http.MethodPost, "/api/v1/controls/halt", map[string]any{
		"enabled": true, "reason": "P1-C scenario emergency halt",
	})
	if code != http.StatusOK {
		t.Fatalf("enable halt status=%d body=%s", code, body)
	}
	for _, b := range []*p1cHTTPBrowser{buyerA, buyerB, admin} {
		code, body = b.do(t, http.MethodGet, "/api/v1/controls/halt", nil)
		if code != http.StatusOK {
			t.Fatalf("halt status visibility=%d body=%s", code, body)
		}
		var halt struct {
			Enabled bool   `json:"enabled"`
			Reason  string `json:"reason"`
		}
		decodeP1CData(t, body, &halt)
		if !halt.Enabled || halt.Reason != "P1-C scenario emergency halt" {
			t.Fatalf("halt not visible/persisted: %+v", halt)
		}
	}
	var b2Revoked bool
	var b2HaltCancel string
	if err := db.Pool.QueryRow(ctx, `SELECT revoked_at IS NOT NULL FROM action_approvals WHERE id=$1`, actionB2.approvalID).Scan(&b2Revoked); err != nil || !b2Revoked {
		t.Fatalf("halt did not revoke stale approval revoked=%v err=%v", b2Revoked, err)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT status,COALESCE(cancel_reason,'') FROM outbound_messages WHERE id=$1`, actionB2.outboundID).
		Scan(&outboundStatus, &b2HaltCancel); err != nil {
		t.Fatal(err)
	}
	if outboundStatus != "cancelled" || b2HaltCancel != "emergency_halt" {
		t.Fatalf("halted final dispatch status=%s reason=%s", outboundStatus, b2HaltCancel)
	}

	// ---- Step 24: Verify final dispatch is blocked. ----
	t.Log("STEP 24 verify final dispatch is blocked")
	collector = newP1CAuditedCollector(t, db, 7001, syntheticNormalConfig(ledger))
	if err := collector.DispatchOnceAudit(ctx); err != nil {
		t.Fatal(err)
	}
	entries = readSyntheticLedger(t, ledger)
	if len(entries) != 2 || countLedgerState(entries, "accepted") != 1 {
		t.Fatalf("halted dispatch produced effects: %+v", entries)
	}
	for _, entry := range entries {
		if entry.ActionID == actionB2.outboundID.String() {
			t.Fatalf("halted final dispatch reached transport: %+v", entry)
		}
	}

	// ---- Step 25: Restart the application. ----
	t.Log("STEP 25 restart the application")
	restartBase, _ := newP1CProductionServer(t, db)
	restartedAdmin := newP1CBrowser(t, restartBase)
	restartedAdmin.login(t, "p1cadmin", "P1cAdminPass123!")
	restartedBuyerB := newP1CBrowser(t, restartBase)
	restartedBuyerB.login(t, "p1cscenariob", p1cScenarioBuyerBPassword)

	// ---- Step 26: Verify the emergency halt persists. ----
	t.Log("STEP 26 verify emergency halt persists")
	for _, b := range []*p1cHTTPBrowser{restartedAdmin, restartedBuyerB} {
		code, body = b.do(t, http.MethodGet, "/api/v1/controls/halt", nil)
		if code != http.StatusOK {
			t.Fatalf("restarted halt GET status=%d body=%s", code, body)
		}
		var halt struct {
			Enabled bool   `json:"enabled"`
			Reason  string `json:"reason"`
		}
		decodeP1CData(t, body, &halt)
		if !halt.Enabled || halt.Reason != "P1-C scenario emergency halt" {
			t.Fatalf("halt did not persist across restart: %+v", halt)
		}
	}

	// ---- Step 27: Reactivate through the authorized control path. ----
	t.Log("STEP 27 reactivate through authorized control path")
	if code, body = restartedBuyerB.do(t, http.MethodPost, "/api/v1/controls/halt", map[string]any{"enabled": false, "reason": "buyer cannot reactivate"}); code != http.StatusForbidden {
		t.Fatalf("buyer halt reactivation status=%d body=%s", code, body)
	}
	code, body = restartedAdmin.do(t, http.MethodPost, "/api/v1/controls/halt", map[string]any{
		"enabled": false, "reason": "P1-C scenario complete",
	})
	if code != http.StatusOK {
		t.Fatalf("reactivate halt status=%d body=%s", code, body)
	}
	code, body = restartedAdmin.do(t, http.MethodGet, "/api/v1/controls/halt", nil)
	if code != http.StatusOK {
		t.Fatalf("post-reactivation halt GET status=%d body=%s", code, body)
	}
	var finalHalt struct {
		Enabled bool   `json:"enabled"`
		Reason  string `json:"reason"`
	}
	decodeP1CData(t, body, &finalHalt)
	if finalHalt.Enabled || finalHalt.Reason != "P1-C scenario complete" {
		t.Fatalf("halt reactivation state=%+v", finalHalt)
	}

	// ---- Step 28: Verify stale approvals do not become valid again. ----
	t.Log("STEP 28 verify stale approvals do not become valid again")
	code, body = restartedBuyerB.do(t, http.MethodPost, "/api/v1/action-approvals/"+actionB2.approvalID.String()+"/approve",
		map[string]string{"digest": actionB2.approvalDigest})
	if code < 400 {
		t.Fatalf("stale halted approval was accepted after reactivation status=%d body=%s", code, body)
	}
	collector = newP1CAuditedCollector(t, db, 7001, syntheticNormalConfig(ledger))
	if err := collector.DispatchOnceAudit(ctx); err != nil {
		t.Fatal(err)
	}
	entries = readSyntheticLedger(t, ledger)
	if len(entries) != 2 || countLedgerState(entries, "request_started") != 1 || countLedgerState(entries, "accepted") != 1 ||
		countLedgerState(entries, "response_returned") != 0 {
		t.Fatalf("stale approval dispatch changed ledger: %+v", entries)
	}
	for _, entry := range entries {
		if entry.ActionID != actionA2.outboundID.String() {
			t.Fatalf("unexpected transport action after reactivation: %+v", entry)
		}
	}
	if err := db.Pool.QueryRow(ctx, `SELECT status,COALESCE(cancel_reason,'') FROM outbound_messages WHERE id=$1`, actionB2.outboundID).
		Scan(&outboundStatus, &b2HaltCancel); err != nil {
		t.Fatal(err)
	}
	if outboundStatus != "cancelled" || b2HaltCancel != "emergency_halt" {
		t.Fatalf("stale approval outbound reactivated status=%s reason=%s", outboundStatus, b2HaltCancel)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT revoked_at IS NOT NULL FROM action_approvals WHERE id=$1`, actionB2.approvalID).Scan(&b2Revoked); err != nil || !b2Revoked {
		t.Fatalf("stale halted approval revocation lost revoked=%v err=%v", b2Revoked, err)
	}

	// ---- Cross-cutting durable assertions. ----
	var contactAudits, sourceAudits, haltEnabledAudits, haltDisabledAudits int
	if err := db.Pool.QueryRow(ctx, `SELECT
		(SELECT COUNT(*) FROM audit_logs WHERE action='conversation.contact_approved'),
		(SELECT COUNT(*) FROM audit_logs WHERE action='source.assignments.replace'),
		(SELECT COUNT(*) FROM audit_logs WHERE action='system.halt_enabled'),
		(SELECT COUNT(*) FROM audit_logs WHERE action='system.halt_disabled')`).
		Scan(&contactAudits, &sourceAudits, &haltEnabledAudits, &haltDisabledAudits); err != nil {
		t.Fatal(err)
	}
	if contactAudits != 4 || sourceAudits < 3 || haltEnabledAudits != 1 || haltDisabledAudits != 1 {
		t.Fatalf("audit trail counts contact=%d source=%d halt_on=%d halt_off=%d",
			contactAudits, sourceAudits, haltEnabledAudits, haltDisabledAudits)
	}
	var a2Status, a2ConsumedType string
	var a2ConsumedID *uuid.UUID
	if err := db.Pool.QueryRow(ctx, `SELECT status,consumed_entity_type,consumed_entity_id FROM action_approvals WHERE id=$1`, actionA2.approvalID).
		Scan(&a2Status, &a2ConsumedType, &a2ConsumedID); err != nil {
		t.Fatal(err)
	}
	if a2Status != "used" || a2ConsumedType != "conversation" || a2ConsumedID == nil || *a2ConsumedID != convA2.ID {
		t.Fatalf("durable approval consumption status=%s type=%s id=%v", a2Status, a2ConsumedType, a2ConsumedID)
	}
	if err := db.Pool.QueryRow(ctx, `SELECT status,claim_generation FROM outbound_messages WHERE id=$1`, actionA2.outboundID).
		Scan(&outboundStatus, new(int64)); err != nil || outboundStatus != "sent" {
		t.Fatalf("final durable outbound status=%s err=%v", outboundStatus, err)
	}
	fmt.Printf("P1C_SCENARIO_COMPLETE ledger_entries=%d accepted=%d audit_contact=%d audit_source=%d audit_halt_on=%d audit_halt_off=%d\n",
		len(entries), countLedgerState(entries, "accepted"), contactAudits, sourceAudits, haltEnabledAudits, haltDisabledAudits)
}
