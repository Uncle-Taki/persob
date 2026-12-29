package worker

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/perso/perso-mind/internal/analytics"
	"github.com/perso/perso-mind/internal/config"
	"github.com/perso/perso-mind/internal/conversation"
	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/extraction"
	"github.com/perso/perso-mind/internal/llm"
	"github.com/perso/perso-mind/internal/matching"
	"github.com/perso/perso-mind/internal/policy"

	"github.com/perso/perso-mind/internal/queue"
	"github.com/perso/perso-mind/internal/storage/mongodb"
	"github.com/perso/perso-mind/internal/storage/postgres"
)

type workspaceSourceGate interface {
	AllowWorkspaceExternalProcessing(context.Context, int64) (bool, error)
	SourceForPeer(context.Context, int64) (*uuid.UUID, error)
	ReserveLLMRequest(context.Context, int) (bool, error)
}

type sourcePermissionGate interface {
	Allows(context.Context, uuid.UUID, string) (bool, error)
	Retention(context.Context, uuid.UUID, string) (int, error)
}

type MessageProcessor struct {
	sourceRepo           workspaceSourceGate
	sourcePermissionRepo sourcePermissionGate

	cfg                *config.Config
	messagesRepo       *mongodb.MessagesRepo
	extractionRepo     *mongodb.ExtractionRepo
	llmExtractionsRepo *mongodb.LLMExtractionsRepo
	jobsRepo           *mongodb.JobsRepo
	extractor          *extraction.Extractor
	matcher            *matching.Matcher
	offerRepo          *postgres.OfferRepo
	productRepo        *postgres.ProductRepo
	interestRepo       *postgres.InterestRepo
	sellerProfileRepo  *postgres.SellerProfileRepo
	matchResultRepo    *postgres.MatchResultRepo
	convManager        *conversation.Manager
	analyticsEngine    *analytics.Engine
	llmProvider        llm.Provider
}

func NewMessageProcessor(
	cfg *config.Config,
	messagesRepo *mongodb.MessagesRepo,
	extractionRepo *mongodb.ExtractionRepo,
	llmExtractionsRepo *mongodb.LLMExtractionsRepo,
	jobsRepo *mongodb.JobsRepo,
	matcher *matching.Matcher,
	offerRepo *postgres.OfferRepo,
	productRepo *postgres.ProductRepo,
	interestRepo *postgres.InterestRepo,
	sellerProfileRepo *postgres.SellerProfileRepo,
	matchResultRepo *postgres.MatchResultRepo,
	convManager *conversation.Manager,
	analyticsEngine *analytics.Engine,
	llmProvider llm.Provider,
) *MessageProcessor {
	return &MessageProcessor{
		cfg:                cfg,
		messagesRepo:       messagesRepo,
		extractionRepo:     extractionRepo,
		llmExtractionsRepo: llmExtractionsRepo,
		jobsRepo:           jobsRepo,
		extractor:          extraction.NewExtractor(),
		matcher:            matcher,
		offerRepo:          offerRepo,
		productRepo:        productRepo,
		interestRepo:       interestRepo,
		sellerProfileRepo:  sellerProfileRepo,
		matchResultRepo:    matchResultRepo,
		convManager:        convManager,
		analyticsEngine:    analyticsEngine,
		llmProvider:        llmProvider,
	}
}

// ProcessStreamMessage is the callback executed for each incoming message from Redis Stream
func (p *MessageProcessor) ProcessStreamMessage(ctx context.Context, msgID string, payload *queue.StreamPayload) error {
	slog.Info("processing message from stream",
		"stream_msg_id", msgID,
		"chat_id", payload.TelegramChatID,
		"msg_id", payload.TelegramMessageID,
	)

	// 1. Fetch or construct TelegramMessage domain object
	msg := payload.Message
	if msg == nil {
		var err error
		msg, err = p.messagesRepo.GetByChatAndMessageID(ctx, payload.TelegramChatID, payload.TelegramMessageID)
		if err != nil {
			return fmt.Errorf("load legacy queued message: %w", err)
		}
		if msg == nil {
			return fmt.Errorf("legacy queued message is missing")
		}
	}
	if msg.Deleted {
		revision := msg.MessageDate
		if msg.EditedDate != nil {
			revision = *msg.EditedDate
		}
		if err := p.offerRepo.RetireMissingReason(ctx, fmt.Sprintf("%d_%d", msg.TelegramChatID, msg.TelegramMessageID), revision, []string{}, "listing_deleted"); err != nil {
			return err
		}
		return p.messagesRepo.UpdateRevisionProcessingStatus(ctx, msg, domain.ProcessingStatusProcessed)
	}

	// 2. Perform deterministic classification and extraction
	extracted := p.extractor.ExtractFromMessage(msg)

	// 3. Optional LLM enrichment if enabled & permitted
	allowed, err := p.externalProcessingAllowed(ctx, msg)
	if err != nil {
		return err
	}
	if allowed && p.llmProvider != nil {
		slog.Debug("invoking llm extraction provider for message", "chat_id", msg.TelegramChatID, "msg_id", msg.TelegramMessageID)
		llmResp, llmErr := p.llmProvider.ExtractMarketplaceInfo(ctx, msg.MessageText)
		if llmErr != nil {
			slog.Warn("llm extraction failed, falling back to deterministic extraction", "provider", p.llmProvider.Name())
		} else {
			extracted = llm.MergeDeterministicAndLLM(extracted, llmResp)

			// Keep the structured result without duplicating raw provider payloads.
			if p.llmExtractionsRepo != nil {
				llmExt := &domain.LLMExtraction{
					MessageID: fmt.Sprintf("%d_%d", msg.TelegramChatID, msg.TelegramMessageID),
					ModelName: p.llmProvider.Name(),
					CreatedAt: time.Now().UTC(),
				}
				for _, prod := range llmResp.Products {
					llmExt.ExtractedProducts = append(llmExt.ExtractedProducts, domain.ExtractedProduct{
						Name:         prod.Name,
						Brand:        prod.Brand,
						Manufacturer: prod.Manufacturer,
						Model:        prod.Model,
						Variant:      prod.Variant,
						Condition:    prod.Condition,
						Quantity:     prod.Quantity,
						Confidence:   prod.Confidence,
						EvidenceSpan: prod.EvidenceSpan,
					})
				}
				for _, pr := range llmResp.Prices {
					llmExt.ExtractedPrices = append(llmExt.ExtractedPrices, domain.ExtractedPrice{
						Amount:       pr.Amount,
						Currency:     pr.Currency,
						Raw:          pr.Raw,
						Negotiable:   pr.Negotiable,
						Confidence:   pr.Confidence,
						EvidenceSpan: pr.EvidenceSpan,
					})
				}
				_ = p.llmExtractionsRepo.Save(ctx, llmExt)
			}
		}
	}

	extracted.SourceRevisionAt = msg.MessageDate
	if msg.EditedDate != nil {
		extracted.SourceRevisionAt = *msg.EditedDate
	}
	// 4. Save extracted result to MongoDB
	if err := p.extractionRepo.SaveExtraction(ctx, extracted); err != nil {
		return fmt.Errorf("save extracted message: %w", err)
	}

	// 5. Handle Seller advertisement workflow
	if extracted.Classification == domain.ClassificationSeller && len(extracted.ExtractedProducts) > 0 {
		if err := p.handleSellerAdvertisement(ctx, msg, extracted); err != nil {
			slog.Error("error handling seller advertisement", "error", err)
			_ = p.messagesRepo.UpdateRevisionProcessingStatus(ctx, msg, domain.ProcessingStatusFailed)
			return err
		}
	} else if extracted.Classification == domain.ClassificationBuyer {
		slog.Info("classified message as buyer request, storing without creating offer",
			"chat_id", msg.TelegramChatID, "msg_id", msg.TelegramMessageID)
	}

	if extracted.Classification != domain.ClassificationSeller || len(extracted.ExtractedProducts) == 0 {
		revision := msg.MessageDate
		if msg.EditedDate != nil {
			revision = *msg.EditedDate
		}
		if err := p.offerRepo.RetireMissingReason(ctx, fmt.Sprintf("%d_%d", msg.TelegramChatID, msg.TelegramMessageID), revision, []string{}, "listing_not_offered"); err != nil {
			return err
		}
	}
	// 6. Mark processing status as processed in MongoDB
	return p.messagesRepo.UpdateRevisionProcessingStatus(ctx, msg, domain.ProcessingStatusProcessed)
}

func (p *MessageProcessor) handleSellerAdvertisement(
	ctx context.Context,
	msg *domain.TelegramMessage,
	ext *domain.ExtractedMessage,
) error {
	// Location
	var city, area, locText string
	if ext.Location != nil {
		city = ext.Location.City
		area = ext.Location.Area
		locText = ext.Location.LocationText
	}

	// 1. Upsert Seller Profile into PostgreSQL
	isOptedOut := false
	if p.sellerProfileRepo != nil && msg.SenderID != 0 {
		sellerProfile := &domain.SellerProfile{
			SellerID:    msg.SenderID,
			Username:    msg.SenderUsername,
			DisplayName: msg.SenderDisplayName,
			City:        city,
			TehranArea:  area,
			TotalOffers: len(ext.ExtractedProducts),
		}
		if err := p.sellerProfileRepo.Upsert(ctx, sellerProfile); err != nil {
			return fmt.Errorf("upsert seller profile: %w", err)
		}

		if prof, err := p.sellerProfileRepo.GetByID(ctx, msg.SenderID); err == nil && prof != nil {
			isOptedOut = prof.OptedOut
		}
	}

	sourceMsgID := fmt.Sprintf("%d_%d", msg.TelegramChatID, msg.TelegramMessageID)

	// 2. Process every extracted product (Multi-product support)
	items := extraction.ListingItems(msg, ext)
	revision := msg.MessageDate
	if msg.EditedDate != nil {
		revision = *msg.EditedDate
	}
	if revision.IsZero() {
		revision = msg.ReceivedAt
	}
	var sourceID *uuid.UUID
	if p.sourceRepo != nil {
		var err error
		sourceID, err = p.sourceRepo.SourceForPeer(ctx, msg.TelegramChatID)
		if err != nil {
			return fmt.Errorf("resolve shared source: %w", err)
		}
	}
	// Contactability and contact authority are properties of this seller/source,
	// not of a single item. Check them once before any draft intent is built.
	canDraft := !isOptedOut && msg.SenderID != 0
	if canDraft && msg.SenderType != "" && msg.SenderType != "user" {
		canDraft = false
	}
	if canDraft && p.sellerProfileRepo != nil {
		contactable, checkErr := p.sellerProfileRepo.ContactablePeer(ctx, p.cfg.TelegramAccountID, msg.SenderID)
		if checkErr != nil {
			return fmt.Errorf("check peer contactability: %w", checkErr)
		}
		canDraft = contactable
	}
	if canDraft && p.sourcePermissionRepo != nil && sourceID != nil {
		contactAllowed, checkErr := p.sourcePermissionRepo.Allows(ctx, *sourceID, "contact")
		if checkErr != nil {
			return fmt.Errorf("check source contact permission: %w", checkErr)
		}
		canDraft = contactAllowed
	}
	draftFields := p.cfg.ConversationFields
	if len(draftFields) == 0 {
		draftFields = []domain.MissingField{domain.FieldPrice, domain.FieldCity, domain.FieldTehranArea}
	}
	revisionInput := &postgres.ListingRevision{
		SourceMessageID: sourceMsgID,
		RevisionAt:      revision,
		RawRevisionKey:  domain.RevisionKey(msg),
	}
	productIDs := map[uuid.UUID]bool{}
	for _, item := range items {
		extProd := item.Product
		// Match against catalog products
		matchRes, err := p.matcher.MatchSellerProduct(ctx, &extProd)
		if err != nil {
			return fmt.Errorf("match catalog: %w", err)
		}

		var productID *uuid.UUID
		if matchRes != nil && matchRes.Matched && matchRes.VariantMatched {
			productID = &matchRes.ProductID
			slog.Info("matched seller product to catalog",
				"product_name", matchRes.ProductName,
				"match_level", matchRes.Level,
				"confidence", matchRes.Confidence,
			)
		}

		// Determine price for this item. A listing without a stated price keeps
		// an unknown currency instead of manufacturing a Toman amount.
		var priceAmount *int64
		priceCurrency := domain.CurrencyUnknown
		var priceRaw string
		var priceConfidence float64

		if item.Price != nil {
			pr := item.Price
			priceAmount = &pr.Amount
			priceCurrency = pr.Currency
			priceRaw = pr.Raw
			priceConfidence = pr.Confidence
		}

		basis, packSize := extraction.DetectPriceBasis(extProd.EvidenceSpan+" "+msg.MessageText, extProd.PackSize, extProd.Unit)

		offer := &domain.Offer{
			ID:            uuid.New(),
			SourceItemKey: item.Key, SourceRevisionAt: revision, SourcePublishedAt: &msg.MessageDate, SourceID: sourceID,
			ProductID:            productID,
			SourceMessageID:      sourceMsgID,
			SellerID:             msg.SenderID,
			Brand:                extProd.Brand,
			Manufacturer:         extProd.Manufacturer,
			Model:                extProd.Model,
			Condition:            extProd.Condition,
			Quantity:             extProd.Quantity,
			PriceAmount:          priceAmount,
			PriceCurrency:        priceCurrency,
			PriceRaw:             priceRaw,
			PriceConfidence:      priceConfidence,
			Branded:              ext.Branded,
			BrandedKnown:         ext.BrandedKnown,
			SellerCity:           city,
			SellerArea:           area,
			SellerLocationText:   locText,
			ListingStatus:        domain.ListingStatusActive,
			ExtractionConfidence: ext.Confidence,
			PriceBasis:           basis,
			PackSize:             packSize,
		}

		if matchRes != nil && extProd.Variant != "" {
			value := matchRes.VariantMatched
			offer.VariantMatch = &value
		}
		revisionInput.Items = append(revisionInput.Items, offer)

		// 3. Match against buyer interests. One interest snapshot serves
		// matches and drafts, and one policy assessment per interest keeps both
		// decisions identical. Matches and draft intents are not written here:
		// ApplyListingRevision commits them with the items they describe.
		var assignedInterests []domain.Interest
		assessments := make(map[uuid.UUID]policy.Assessment)
		if productID != nil && sourceID != nil && p.interestRepo != nil {
			assignedInterests, err = p.interestRepo.FindAssignedInterestsByProductID(ctx, *productID, *sourceID)
			if err != nil {
				return fmt.Errorf("load purchase interests: %w", err)
			}
		}
		if productID != nil {
			productIDs[*productID] = true
		}
		if p.matchResultRepo != nil && productID != nil {
			for _, interest := range assignedInterests {
				assessment := policy.EvaluateInterest(interest, offer)
				assessments[interest.ID] = assessment
				score := 85.0
				if offer.Condition == domain.ConditionNew || offer.Condition == domain.ConditionLikeNew {
					score += 10.0
				}
				if offer.PriceAmount != nil && *offer.PriceAmount > 0 {
					score += 5.0
				}
				revisionInput.Matches = append(revisionInput.Matches, &domain.OfferMatchResult{
					ID:               uuid.New(),
					OfferID:          offer.ID,
					InterestID:       &interest.ID,
					UserID:           interest.UserID,
					ProductID:        *productID,
					MatchScore:       score,
					MatchExplanation: fmt.Sprintf("Matched %s (%s): %s", extProd.Name, extProd.Condition, assessment.Reason),
					Decision:         string(assessment.Decision),
					DecisionReason:   assessment.Reason,
					MatchedAttributes: map[string]interface{}{
						"brand":     offer.Brand,
						"model":     offer.Model,
						"condition": string(offer.Condition),
					},
					UnmatchedAttributes: map[string]interface{}{},
					CreatedAt:           time.Now().UTC(),
				})
			}
		}

		// 4. Build one supervised draft intent for every currently assigned
		// buyer whose enabled buying interest is eligible for this offer. The
		// transaction writes the intent atomically with the listing revision.
		if canDraft && productID != nil && sourceID != nil && p.interestRepo != nil && p.convManager != nil {
			var missingFields []domain.MissingField
			for _, field := range draftFields {
				missing := false
				switch field {
				case domain.FieldPrice:
					missing = offer.PriceAmount == nil || *offer.PriceAmount == 0
				case domain.FieldCondition:
					missing = offer.Condition == domain.ConditionUnknown
				case domain.FieldBranded:
					missing = !offer.BrandedKnown
				case domain.FieldManufacturer:
					missing = offer.Manufacturer == ""
				case domain.FieldWarranty:
					missing = !offer.WarrantyKnown
				case domain.FieldExpiration:
					missing = offer.ExpirationDate == nil
				case domain.FieldCity:
					missing = offer.SellerCity == ""
				case domain.FieldTehranArea:
					missing = offer.SellerCity == "تهران" && offer.SellerArea == ""
				}
				if missing {
					missingFields = append(missingFields, field)
				}
			}
			if len(missingFields) > 0 || hasUnknownPriceInterest(assessments) {
				for _, interest := range assignedInterests {
					assessment := assessments[interest.ID]
					purpose, fields := draftPurpose(assessment, missingFields)
					if purpose == "" || interest.UserID == uuid.Nil {
						continue
					}
					intent, draftErr := p.convManager.DraftIntent(ctx, intakeOffer(offer, &interest.UserID), fields, purpose)
					if draftErr != nil {
						return fmt.Errorf("initialize buyer-scoped conversation for %s: %w", interest.UserID, draftErr)
					}
					if intent != nil {
						revisionInput.Drafts = append(revisionInput.Drafts, intent)
					}
				}
			}
		}
	}

	result, err := p.offerRepo.ApplyListingRevision(ctx, revisionInput)
	if err != nil {
		return fmt.Errorf("persist listing revision: %w", err)
	}
	if !result.Applied {
		slog.Info("listing revision was not applied",
			"source_id", sourceMsgID, "replay", result.Replay, "stale", result.Stale,
			"ambiguous", result.Ambiguous, "items", len(revisionInput.Items))
		return nil
	}
	slog.Info("persisted listing revision", "source_id", sourceMsgID, "items", len(revisionInput.Items),
		"matches", len(revisionInput.Matches), "drafts", len(revisionInput.Drafts))
	if p.analyticsEngine != nil {
		for pID := range productIDs {
			go func(pID uuid.UUID) {
				calcCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				_, _ = p.analyticsEngine.CalculateProductStatistics(calcCtx, pID)
			}(pID)
		}
	}
	return nil
}

// externalProcessingAllowed is fail-closed. It requires the legacy workspace
// switch, exact provenance, and a live source-purpose grant before any content
// leaves the process. A missing or unknown source is denied.
func (p *MessageProcessor) externalProcessingAllowed(ctx context.Context, msg *domain.TelegramMessage) (bool, error) {
	if !p.cfg.LLMEnabled || p.sourceRepo == nil || len([]rune(msg.MessageText)) > 6000 {
		return false, nil
	}
	allowed, err := p.sourceRepo.AllowWorkspaceExternalProcessing(ctx, msg.TelegramChatID)
	if err != nil || !allowed {
		return false, err
	}
	if p.sourcePermissionRepo == nil {
		return false, nil
	}
	sourceID, err := p.sourceRepo.SourceForPeer(ctx, msg.TelegramChatID)
	if err != nil || sourceID == nil {
		return false, err
	}
	allowed, err = p.sourcePermissionRepo.Allows(ctx, *sourceID, "external_processing")
	if err != nil || !allowed {
		return false, err
	}
	// The approved source retention must actually be enforced for the derived
	// records this processing creates. Zero (keep forever) or a longer global
	// window than the approval allows is a denial, not a warning.
	approvedDays, err := p.sourcePermissionRepo.Retention(ctx, *sourceID, "external_processing")
	if err != nil || approvedDays <= 0 {
		return false, err
	}
	if p.cfg.RetentionDays <= 0 || p.cfg.RetentionDays > approvedDays {
		slog.Warn("external processing denied: configured retention exceeds source approval",
			"configured_days", p.cfg.RetentionDays, "approved_days", approvedDays)
		return false, nil
	}
	return p.sourceRepo.ReserveLLMRequest(ctx, 30)
}

func (p *MessageProcessor) SetSourceRepo(r *postgres.TelegramSourceRepo) { p.sourceRepo = r }

func (p *MessageProcessor) SetSourcePermissionRepo(r *postgres.SourcePermissionRepo) {
	p.sourcePermissionRepo = r
}

// A shared listing has no buyer owner. The existing supervised operator intake
// creates an explicitly attributed request; buyer fan-out belongs to step 3B/7.
func intakeOffer(offer *domain.Offer, owner *uuid.UUID) *domain.Offer {
	copy := *offer
	copy.OwnerID = owner
	return &copy
}

func hasUnknownPriceInterest(assessments map[uuid.UUID]policy.Assessment) bool {
	for _, assessment := range assessments {
		if assessment.IsPriceUnknown() {
			return true
		}
	}
	return false
}

// draftPurpose converts the single policy assessment into the supervised
// question the buyer is allowed to approve. Match results and drafts consume
// the same assessment, so an excluded interest never gets a clarification
// draft merely because the listing price is missing.
func draftPurpose(assessment policy.Assessment, missing []domain.MissingField) (string, []domain.MissingField) {
	switch {
	case policy.AuthorizesPurpose(domain.PurposeListingIntake, assessment) && len(missing) > 0:
		return domain.PurposeListingIntake, missing
	case policy.AuthorizesPurpose(domain.PurposePriceClarification, assessment):
		return domain.PurposePriceClarification, []domain.MissingField{domain.FieldPrice}
	case assessment.IsAvailabilityUnknown():
		return domain.PurposeAvailabilityCheck, []domain.MissingField{domain.FieldAvailability}
	default:
		return "", nil
	}
}
