package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/perso/perso-mind/internal/buyerworkflow"
	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/policy"
)

type ConversationRepo struct {
	db *DB
}

func NewConversationRepo(db *DB) *ConversationRepo {
	return &ConversationRepo{db: db}
}

func (r *ConversationRepo) Create(ctx context.Context, c *domain.Conversation) error {
	if c.ID == uuid.Nil {
		c.ID = uuid.New()
	}
	if c.DraftKey == "" && c.OfferID != nil {
		c.DraftKey = c.OfferID.String()
	}
	if c.State == "" {
		c.State = domain.ConvStateNew
	}
	if c.MaxQuestions <= 0 {
		c.MaxQuestions = 3
	}
	if c.Purpose == "" {
		c.Purpose = domain.PurposeListingIntake
	}
	if !domain.ValidPurpose(c.Purpose) {
		return fmt.Errorf("unsupported conversation purpose %q", c.Purpose)
	}

	missingJSON, err := json.Marshal(c.MissingFields)
	if err != nil {
		missingJSON = []byte("[]")
	}
	collectedJSON, err := json.Marshal(c.CollectedData)
	if err != nil {
		collectedJSON = []byte("{}")
	}

	query := `
		INSERT INTO conversations (
			id, offer_id, seller_id, product_id, state, consent_granted,
			approved_by_user_id, approved_at, questions_asked_count, max_questions,
			missing_fields, collected_data, notes,owner_id,draft_key,origin_key,purpose
		) VALUES (
			$1, $2, $3, $4, $5, $6,
			$7, $8, $9, $10,
			$11, $12, $13,$14,NULLIF($15,''),NULLIF($16,''),$17
		)
		ON CONFLICT DO NOTHING
 RETURNING id,created_at,updated_at
	`
	err = r.db.Pool.QueryRow(ctx, query,
		c.ID, c.OfferID, c.SellerID, c.ProductID, c.State, c.ConsentGranted,
		c.ApprovedByUserID, c.ApprovedAt, c.QuestionsAskedCount, c.MaxQuestions,
		missingJSON, collectedJSON, c.Notes, c.OwnerID, c.DraftKey, c.OriginKey, c.Purpose,
	).Scan(&c.ID, &c.CreatedAt, &c.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return r.db.Pool.QueryRow(ctx, `SELECT id,created_at,updated_at FROM conversations WHERE draft_key=$1 OR origin_key=$2 ORDER BY created_at LIMIT 1`, c.DraftKey, c.OriginKey).Scan(&c.ID, &c.CreatedAt, &c.UpdatedAt)
	}
	return err
}

func (r *ConversationRepo) GetByID(ctx context.Context, id uuid.UUID) (*domain.Conversation, error) {
	query := `
		SELECT c.id, c.offer_id, c.seller_id, c.product_id, c.state, c.consent_granted,
		       c.approved_by_user_id, c.approved_at, c.questions_asked_count, c.max_questions,
		       c.missing_fields, c.collected_data, c.notes, c.created_at, c.updated_at,c.owner_id,c.version,COALESCE(c.draft_key,''),
		       c.interest_id,c.approval_offer_revision_at,COALESCE(c.approval_source_message_id,''),COALESCE(c.approval_source_item_key,''),
		       c.approval_interest_version,c.approval_expires_at,c.approval_purpose,c.approval_policy_version,
		       COALESCE(c.approval_telegram_account_id,0),COALESCE(c.approval_peer_id,0),
		       c.approval_requirement_id,c.approval_requirement_version,
		       c.approval_action_digest,c.approval_action_id,c.approval_price_amount,
		       COALESCE(c.approval_price_currency,''),COALESCE(c.approval_price_basis,''),
		       c.approval_pack_size,COALESCE(c.approval_quantity,0),
		       c.approval_legacy,c.purpose,c.invalidated_at,COALESCE(c.invalidated_reason,''),
		       COALESCE(co.outcome,''), p.name, p.category
		FROM conversations c
		LEFT JOIN products p ON c.product_id = p.id
		LEFT JOIN conversation_outcomes co ON co.conversation_id = c.id
		WHERE c.id = $1
	`
	var c domain.Conversation
	var missingBytes, collectedBytes []byte
	var pName, pCat *string

	err := r.db.Pool.QueryRow(ctx, query, id).Scan(
		&c.ID, &c.OfferID, &c.SellerID, &c.ProductID, &c.State, &c.ConsentGranted,
		&c.ApprovedByUserID, &c.ApprovedAt, &c.QuestionsAskedCount, &c.MaxQuestions,
		&missingBytes, &collectedBytes, &c.Notes, &c.CreatedAt, &c.UpdatedAt, &c.OwnerID, &c.Version, &c.DraftKey,
		&c.InterestID, &c.ApprovalOfferRevisionAt, &c.ApprovalSourceMessageID, &c.ApprovalSourceItemKey,
		&c.ApprovalInterestVersion, &c.ApprovalExpiresAt, &c.ApprovalPurpose, &c.ApprovalPolicyVersion,
		&c.ApprovalTelegramAccountID, &c.ApprovalPeerID,
		&c.ApprovalRequirementID, &c.ApprovalRequirementVersion,
		&c.ApprovalActionDigest, &c.ApprovalActionID, &c.ApprovalPriceAmount,
		&c.ApprovalPriceCurrency, &c.ApprovalPriceBasis, &c.ApprovalPackSize, &c.ApprovalQuantity,
		&c.ApprovalLegacy, &c.Purpose, &c.InvalidatedAt, &c.InvalidatedReason,
		&c.Outcome, &pName, &pCat,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("get conversation: %w", err)
	}

	_ = json.Unmarshal(missingBytes, &c.MissingFields)
	decoder := json.NewDecoder(bytes.NewReader(collectedBytes))
	decoder.UseNumber()
	_ = decoder.Decode(&c.CollectedData)

	if c.ProductID != nil && pName != nil {
		c.Product = &domain.Product{
			ID:       *c.ProductID,
			Name:     *pName,
			Category: *pCat,
		}
	}

	return &c, nil
}

func (r *ConversationRepo) GetByOfferID(ctx context.Context, offerID uuid.UUID) (*domain.Conversation, error) {
	query := `
		SELECT id FROM conversations WHERE offer_id = $1 ORDER BY created_at DESC LIMIT 1
	`
	var id uuid.UUID
	err := r.db.Pool.QueryRow(ctx, query, offerID).Scan(&id)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	return r.GetByID(ctx, id)
}

func (r *ConversationRepo) UpdateState(ctx context.Context, id uuid.UUID, state domain.ConversationState, notes string) error {
	query := `
		UPDATE conversations 
		SET state = $1, notes = COALESCE(NULLIF($2, ''), notes), updated_at = NOW() 
		WHERE id = $3
	`
	_, err := r.db.Pool.Exec(ctx, query, state, notes, id)
	return err
}

// EnsureAvailabilityConversation creates or returns the owner's single live
// availability-verification draft for one eligible offer and confirmed
// requirement. The draft cannot authorize anything until the owner approves an
// exact question bound to this listing revision.
func (r *ConversationRepo) EnsureAvailabilityConversation(ctx context.Context, ownerID, requirementID, offerID uuid.UUID) (*domain.Conversation, error) {
	if ownerID == uuid.Nil || requirementID == uuid.Nil || offerID == uuid.Nil {
		return nil, fmt.Errorf("owner, requirement and offer are required")
	}
	tx, err := r.db.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	if err = requireActiveBuyerTx(ctx, tx, ownerID); err != nil {
		return nil, err
	}
	var productID, interestID uuid.UUID
	var interest domain.Interest
	var requirementProduct uuid.UUID
	var requiredRaw []byte
	if err = tx.QueryRow(ctx, `SELECT rv.product_id,rv.activated_interest_id,i.id,i.user_id,i.product_id,i.version,
		i.buy_enabled,i.max_price_amount,i.price_basis,i.min_quantity,COALESCE(i.preferred_city,''),i.required_attributes
		FROM owner_requirements r
		JOIN owner_requirement_versions rv ON rv.requirement_id=r.id AND rv.version=r.confirmed_version AND rv.status='confirmed'
		JOIN interests i ON i.id=rv.activated_interest_id AND i.user_id=r.owner_id
		WHERE r.id=$1 AND r.owner_id=$2 AND i.version=rv.activated_interest_version AND i.buy_enabled=true
		FOR SHARE OF r,rv,i`, requirementID, ownerID).Scan(&requirementProduct, &interestID,
		&interest.ID, &interest.UserID, &interest.ProductID, &interest.Version, &interest.BuyEnabled,
		&interest.MaxPriceAmount, &interest.PriceBasis, &interest.MinQuantity, &interest.PreferredCity, &requiredRaw); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("active confirmed requirement not found")
		}
		return nil, err
	}
	interest.RequiredAttributes = requiredRaw
	_ = interestID
	_ = productID
	var offer domain.Offer
	var listingStatus string
	var revision time.Time
	var sourceActive, sourcePresent bool
	var ingestionStatus string
	var expiry, listingExpiry *time.Time
	if err = tx.QueryRow(ctx, `SELECT o.id,o.seller_id,o.product_id,o.brand,o.manufacturer,o.model,o.condition,
		o.quantity,o.price_amount,o.price_currency,COALESCE(o.price_basis,''),o.pack_size,COALESCE(o.seller_city,''),
		o.listing_status,o.expiration_date,o.listing_expires_at,o.source_revision_at,
		o.source_message_id,o.source_item_key,
		ts.is_active,ts.deleted_at IS NULL,ts.ingestion_status
		FROM offers o
		JOIN telegram_sources ts ON ts.workspace_id=o.workspace_id AND ts.id=o.source_id
		JOIN source_assignments sa ON sa.workspace_id=o.workspace_id AND sa.source_id=o.source_id AND sa.buyer_id=$3
		JOIN source_permissions p ON p.source_id=o.source_id AND p.purpose='contact'
		LEFT JOIN seller_profiles sp ON sp.seller_id=o.seller_id
		WHERE o.id=$1 AND o.product_id=$2 AND ts.is_active=true AND ts.deleted_at IS NULL
		  AND ts.ingestion_status='active' AND ts.reconciliation_required_at IS NULL
		  AND p.revoked_at IS NULL AND p.expires_at>NOW() AND btrim(p.contact_basis)<>''
		  AND NOT COALESCE(sp.opted_out,false) AND NOT (COALESCE(sp.cooldown_until,NOW()-INTERVAL '1 second')>NOW())
		FOR SHARE OF o,ts,sa,p`, offerID, requirementProduct, ownerID).Scan(&offer.ID, &offer.SellerID,
		&offer.ProductID, &offer.Brand, &offer.Manufacturer, &offer.Model, &offer.Condition,
		&offer.Quantity, &offer.PriceAmount, &offer.PriceCurrency, &offer.PriceBasis, &offer.PackSize,
		&offer.SellerCity, &listingStatus, &expiry, &listingExpiry, &revision,
		&offer.SourceMessageID, &offer.SourceItemKey,
		&sourceActive, &sourcePresent, &ingestionStatus); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("offer not found or not eligible for availability verification")
		}
		return nil, err
	}
	now := time.Now().UTC()
	if listingStatus != string(domain.ListingStatusActive) || !sourceActive || !sourcePresent ||
		ingestionStatus != string(domain.IngestionStatusActive) ||
		(expiry != nil && !expiry.After(now)) || (listingExpiry != nil && !listingExpiry.After(now)) {
		return nil, ErrOfferNoLongerEligible
	}
	offer.ListingStatus = domain.ListingStatusActive
	offer.SourceRevisionAt = revision
	if halted, haltErr := haltActiveTx(ctx, tx); haltErr != nil {
		return nil, haltErr
	} else if halted {
		return nil, ErrApprovalHalted
	}
	assessment := policy.EvaluateInterest(interest, &offer)
	if !policy.AuthorizesPurpose(domain.PurposeAvailabilityCheck, assessment) {
		return nil, fmt.Errorf("offer is not eligible for an availability question")
	}
	var unavailable bool
	if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM seller_claims sc
		JOIN conversations c ON c.id=sc.conversation_id
		WHERE sc.offer_id=$1 AND sc.owner_id=$2 AND sc.field='availability'
		  AND sc.status='approved' AND NOT sc.conflict AND sc.value_text='unavailable'
		  AND (sc.expires_at IS NULL OR sc.expires_at>NOW())
		  AND (sc.listing_revision IS NULL OR sc.listing_revision=$3)
		  AND c.owner_id=$2)`, offerID, ownerID, revision).Scan(&unavailable); err != nil {
		return nil, err
	}
	if unavailable {
		return nil, fmt.Errorf("verified availability marks this offer unavailable")
	}
	var id uuid.UUID
	err = tx.QueryRow(ctx, `SELECT id FROM conversations WHERE owner_id=$1 AND offer_id=$2
		AND purpose=$3 AND invalidated_at IS NULL
		AND state NOT IN ('COMPLETED','DECLINED','OPTED_OUT','CLOSED','CANCELLED')
		ORDER BY created_at DESC LIMIT 1`, ownerID, offerID, domain.PurposeAvailabilityCheck).Scan(&id)
	if err == nil {
		if err = tx.Commit(ctx); err != nil {
			return nil, err
		}
		return r.GetByID(ctx, id)
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return nil, err
	}
	draftKey := fmt.Sprintf("%s:%d:%s", ownerID, offer.SellerID, domain.PurposeAvailabilityCheck)
	originKey := domain.DraftOriginKey(ownerID, &offer)
	if originKey == "" {
		originKey = fmt.Sprintf("%s:%s:%d", ownerID, offerID, revision.UnixNano())
	}
	err = tx.QueryRow(ctx, `INSERT INTO conversations(id,offer_id,seller_id,product_id,state,consent_granted,
		approved_by_user_id,approved_at,questions_asked_count,max_questions,missing_fields,collected_data,
		notes,owner_id,draft_key,origin_key,purpose)
		VALUES($1,$2,$3,$4,'AWAITING_APPROVAL',false,NULL,NULL,0,1,'["availability"]'::jsonb,'{}'::jsonb,
		'Owner-requested availability verification',$5,$6,$7,$8)
		ON CONFLICT DO NOTHING RETURNING id`, uuid.New(), offerID, offer.SellerID, requirementProduct,
		ownerID, draftKey, originKey, domain.PurposeAvailabilityCheck).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		err = tx.QueryRow(ctx, `SELECT id FROM conversations WHERE owner_id=$1 AND offer_id=$2
			AND purpose=$3 AND invalidated_at IS NULL
			AND state NOT IN ('COMPLETED','DECLINED','OPTED_OUT','CLOSED','CANCELLED')
			ORDER BY created_at DESC LIMIT 1`, ownerID, offerID, domain.PurposeAvailabilityCheck).Scan(&id)
	}
	if err != nil {
		return nil, fmt.Errorf("create availability request: %w", err)
	}
	if _, err = tx.Exec(ctx, `INSERT INTO audit_logs(actor_id,action,entity_type,entity_id,payload)
		VALUES($1,'conversation.availability_requested','conversation',$2,$3)`, ownerID.String(), id.String(),
		map[string]any{"offer_id": offerID, "requirement_id": requirementID}); err != nil {
		return nil, err
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}
	return r.GetByID(ctx, id)
}

// Approve is the pre-binding API. It cannot name an authenticated executor or
// snapshot approved terms, so it fails closed instead of creating an approval
// that dispatch could later assign to an arbitrary account.
func (r *ConversationRepo) Approve(ctx context.Context, id uuid.UUID, userID uuid.UUID) error {
	return fmt.Errorf("approval requires an exact Telegram account binding")
}

// ErrOfferNoLongerEligible is returned when an approval can no longer describe
// current, active terms. Callers must require a fresh approval instead of
// weakening the check.
var ErrOfferNoLongerEligible = errors.New("offer is no longer eligible for approval")

// ApproveConversation binds one approval to the exact listing revision, buyer
// requirement version, approved pricing terms, authenticated executor, purpose
// and deadline. It re-evaluates the buyer policy inside the same transaction
// and queues the greeting only after the binding succeeds.
func (r *ConversationRepo) ApproveConversation(ctx context.Context, id, actor uuid.UUID, administrator bool, telegramAccountID int64, greeting string) (*domain.Conversation, error) {
	if telegramAccountID <= 0 {
		return nil, fmt.Errorf("approval requires an authenticated Telegram account")
	}
	tx, err := r.db.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)

	var owner uuid.UUID
	var state domain.ConversationState
	var seller int64
	var version int64
	var purpose string
	var optOut bool
	var cooldown *time.Time
	var interest domain.Interest
	var offer domain.Offer
	var listingStatus, ingestionStatus string
	var sourceActive, sourcePresent bool
	var expiry, listingExpiry *time.Time
	var requirementID *uuid.UUID
	var requirementVersion *int
	err = tx.QueryRow(ctx, `
		SELECT c.owner_id,c.state,c.seller_id,c.version,c.purpose,
		       COALESCE(sp.opted_out,false),sp.cooldown_until,
		       i.id,i.version,i.buy_enabled,i.max_price_amount,i.price_basis,i.min_quantity,COALESCE(i.preferred_city,''),i.required_attributes,
		       o.id,o.price_amount,o.price_currency,COALESCE(o.price_basis,''),o.pack_size,COALESCE(o.quantity,0),COALESCE(o.seller_city,''),
		       COALESCE(o.brand,''),COALESCE(o.model,''),COALESCE(o.manufacturer,''),COALESCE(o.condition,''),
		       COALESCE(o.listing_status,''),o.expiration_date,o.listing_expires_at,
		       o.source_revision_at,COALESCE(o.source_message_id,''),COALESCE(o.source_item_key,''),
		       ts.is_active,ts.deleted_at IS NULL,ts.ingestion_status,
		       (SELECT rv.requirement_id FROM owner_requirement_versions rv
		        WHERE rv.activated_interest_id=i.id AND rv.status='confirmed'
		        ORDER BY rv.confirmed_at DESC LIMIT 1),
		       (SELECT rv.version FROM owner_requirement_versions rv
		        WHERE rv.activated_interest_id=i.id AND rv.status='confirmed'
		        ORDER BY rv.confirmed_at DESC LIMIT 1)
		FROM conversations c
		JOIN users u ON u.id=c.owner_id AND u.active AND u.role='buyer'
		JOIN interests i ON i.user_id=c.owner_id AND i.product_id=c.product_id AND i.buy_enabled
		JOIN offers o ON o.id=c.offer_id AND o.seller_id=c.seller_id
		JOIN telegram_sources ts ON ts.id=o.source_id AND ts.workspace_id=o.workspace_id
		JOIN source_assignments sa ON sa.workspace_id=o.workspace_id AND sa.source_id=o.source_id AND sa.buyer_id=u.id
		LEFT JOIN seller_profiles sp ON sp.seller_id=c.seller_id
		WHERE c.id=$1
		FOR UPDATE OF c,i,o
	`, id).Scan(&owner, &state, &seller, &version, &purpose, &optOut, &cooldown,
		&interest.ID, &interest.Version, &interest.BuyEnabled, &interest.MaxPriceAmount, &interest.PriceBasis, &interest.MinQuantity, &interest.PreferredCity, &interest.RequiredAttributes,
		&offer.ID, &offer.PriceAmount, &offer.PriceCurrency, &offer.PriceBasis, &offer.PackSize, &offer.Quantity, &offer.SellerCity,
		&offer.Brand, &offer.Model, &offer.Manufacturer, &offer.Condition,
		&listingStatus, &expiry, &listingExpiry,
		&offer.SourceRevisionAt, &offer.SourceMessageID, &offer.SourceItemKey,
		&sourceActive, &sourcePresent, &ingestionStatus, &requirementID, &requirementVersion)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("buyer account, interest, source grant, or offer is no longer active")
	}
	if err != nil {
		return nil, fmt.Errorf("load approval terms: %w", err)
	}
	if !administrator && owner != actor {
		return nil, fmt.Errorf("conversation not authorized")
	}
	if seller <= 0 {
		return nil, fmt.Errorf("approval requires a verified Telegram peer")
	}
	if state != domain.ConvStateAwaitingApproval {
		return nil, fmt.Errorf("conversation is not awaiting approval")
	}
	if optOut || (cooldown != nil && cooldown.After(time.Now())) {
		return nil, fmt.Errorf("seller is not eligible for outreach")
	}
	if listingStatus != string(domain.ListingStatusActive) || !sourceActive || !sourcePresent || ingestionStatus != string(domain.IngestionStatusActive) {
		return nil, ErrOfferNoLongerEligible
	}
	now := time.Now().UTC()
	if (expiry != nil && !expiry.After(now)) || (listingExpiry != nil && !listingExpiry.After(now)) {
		return nil, ErrOfferNoLongerEligible
	}
	if !domain.ValidPurpose(purpose) {
		return nil, fmt.Errorf("conversation purpose cannot authorize outreach")
	}
	offer.ListingStatus = domain.ListingStatusActive
	assessment := policy.EvaluateInterest(interest, &offer)
	if !policy.AuthorizesPurpose(purpose, assessment) {
		return nil, ErrOfferNoLongerEligible
	}
	if halted, haltErr := haltActiveTx(ctx, tx); haltErr != nil {
		return nil, haltErr
	} else if halted {
		return nil, ErrApprovalHalted
	}
	approvalExpires := now.Add(24 * time.Hour)
	const policyVersion = "purchasing-v1"
	approvalID := uuid.New()
	terms := buyerworkflow.ContactTerms(purpose, greeting, policyVersion)
	actionDigest, err := buyerworkflow.ActionDigest(buyerworkflow.ActionBinding{
		ActionType: "contact", Purpose: purpose, WorkspaceID: domain.WorkspaceID,
		OwnerID: owner, ConversationID: &id, TelegramAccountID: telegramAccountID,
		PeerID: seller, RequirementID: requirementID, RequirementVersion: requirementVersion,
		OfferID: &offer.ID, ListingRevision: &offer.SourceRevisionAt,
		ActionIdentity: approvalID, ExpiresAt: approvalExpires, Terms: terms, Content: greeting,
	})
	if err != nil {
		return nil, err
	}
	if _, err = tx.Exec(ctx, `INSERT INTO action_approvals(id,owner_id,workspace_id,action_type,action_purpose,
		conversation_id,telegram_account_id,peer_id,requirement_id,requirement_version,offer_id,listing_revision,
		action_identity,binding_version,action_digest,terms,status,expires_at,approved_by,approved_at,
		used_at,consumed_entity_type,consumed_entity_id)
		VALUES($1,$2,$3,'contact',$4,$5,$6,$7,$8,$9,$10,$11,$12,1,$13,$14,'used',$15,$16,$17,$18,
		  'conversation',$19)`,
		approvalID, owner, domain.WorkspaceID, purpose, id, telegramAccountID, seller,
		requirementID, requirementVersion, offer.ID, offer.SourceRevisionAt, approvalID,
		actionDigest, terms, approvalExpires, actor, now, now, id); err != nil {
		return nil, fmt.Errorf("record contact approval: %w", err)
	}
	tag, err := tx.Exec(ctx, `
		UPDATE conversations SET state='AWAITING_CONSENT',approved_by_user_id=$2,approved_at=$3,
		  interest_id=$4,approval_offer_revision_at=$5,approval_source_message_id=$6,approval_source_item_key=$7,
		  approval_interest_version=$8,approval_expires_at=$9,approval_purpose=$10,approval_policy_version=$11,
		  approval_telegram_account_id=$12,approval_peer_id=$13,
		  approval_requirement_id=$14,approval_requirement_version=$15,
		  approval_action_id=$16,approval_action_digest=$17,
		  approval_price_amount=$18,approval_price_currency=$19,approval_price_basis=$20,
		  approval_pack_size=$21,approval_quantity=$22,
		  approval_legacy=false,version=version+1,updated_at=NOW()
		WHERE id=$1 AND version=$23 AND state='AWAITING_APPROVAL'
	`, id, actor, now, interest.ID, offer.SourceRevisionAt, offer.SourceMessageID, offer.SourceItemKey,
		interest.Version, approvalExpires, purpose, policyVersion, telegramAccountID, seller,
		requirementID, requirementVersion, approvalID, actionDigest,
		offer.PriceAmount, offer.PriceCurrency, offer.PriceBasis, offer.PackSize, offer.Quantity, version)
	if err != nil {
		return nil, fmt.Errorf("bind approval: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return nil, fmt.Errorf("conversation changed; reload and retry")
	}
	if greeting != "" {
		outboundID := uuid.New()
		contentDigest := buyerworkflow.ContentDigest(greeting)
		promptDigest := buyerworkflow.PromptDigest(actionDigest, outboundID, contentDigest)
		if _, err = tx.Exec(ctx, `INSERT INTO outbound_messages(id,conversation_id,seller_id,text,telegram_account_id,
			approval_id,action_digest,content_digest)
			VALUES($1,$2,$3,$4,$5,$6,$7,$8)`,
			outboundID, id, seller, greeting, telegramAccountID, approvalID, promptDigest, contentDigest); err != nil {
			return nil, err
		}
	}
	if _, err = tx.Exec(ctx, `INSERT INTO audit_logs(actor_id,action,entity_type,entity_id,payload)
		VALUES($1,'conversation.contact_approved','conversation',$2,$3)`, actor.String(), id.String(),
		map[string]any{"approval_id": approvalID, "action_digest": actionDigest,
			"action_type": "contact", "purpose": purpose, "telegram_account_id": telegramAccountID,
			"peer_id": seller, "expires_at": approvalExpires, "administrator": administrator}); err != nil {
		return nil, err
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}
	return r.GetByID(ctx, id)
}

func (r *ConversationRepo) IncrementQuestions(ctx context.Context, id uuid.UUID) error {
	query := `
		UPDATE conversations 
		SET questions_asked_count = questions_asked_count + 1, updated_at = NOW() 
		WHERE id = $1
	`
	_, err := r.db.Pool.Exec(ctx, query, id)
	return err
}

func (r *ConversationRepo) UpdateCollectedData(ctx context.Context, id uuid.UUID, collected map[string]any, remaining []domain.MissingField) error {
	cBytes, _ := json.Marshal(collected)
	mBytes, _ := json.Marshal(remaining)
	query := `
		UPDATE conversations 
		SET collected_data = $1, missing_fields = $2, updated_at = NOW() 
		WHERE id = $3
	`
	_, err := r.db.Pool.Exec(ctx, query, cBytes, mBytes, id)
	return err
}

func (r *ConversationRepo) List(ctx context.Context, state string, limit, offset int) ([]domain.Conversation, int64, error) {
	return r.ListOwned(ctx, state, limit, offset, nil)
}
func (r *ConversationRepo) ListOwned(ctx context.Context, state string, limit, offset int, owner *uuid.UUID) ([]domain.Conversation, int64, error) {
	where := "WHERE 1=1"
	args := []any{}
	pIdx := 1
	if owner != nil {
		where += " AND c.owner_id=$1"
		args = append(args, *owner)
		pIdx++
	}
	if state != "" {
		where += fmt.Sprintf(" AND c.state = $%d", pIdx)
		args = append(args, state)
		pIdx++
	}

	var count int64
	countQ := "SELECT COUNT(*) FROM conversations c " + where
	if err := r.db.Pool.QueryRow(ctx, countQ, args...).Scan(&count); err != nil {
		return nil, 0, err
	}

	if limit <= 0 {
		limit = 20
	}

	query := fmt.Sprintf(`
		SELECT c.id, c.offer_id, c.seller_id, c.product_id, c.state, c.consent_granted,
		       c.approved_by_user_id, c.approved_at, c.questions_asked_count, c.max_questions,
		       c.missing_fields, c.collected_data, c.notes, c.created_at, c.updated_at,c.owner_id,c.version,COALESCE(c.draft_key,''),
		       COALESCE(co.outcome,''), p.name, p.category
		FROM conversations c
		LEFT JOIN products p ON c.product_id = p.id
		LEFT JOIN conversation_outcomes co ON co.conversation_id = c.id
		%s
		ORDER BY c.created_at DESC
		LIMIT $%d OFFSET $%d
	`, where, pIdx, pIdx+1)

	args = append(args, limit, offset)

	rows, err := r.db.Pool.Query(ctx, query, args...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	var list []domain.Conversation
	for rows.Next() {
		var c domain.Conversation
		var missingBytes, collectedBytes []byte
		var pName, pCat *string

		if err := rows.Scan(
			&c.ID, &c.OfferID, &c.SellerID, &c.ProductID, &c.State, &c.ConsentGranted,
			&c.ApprovedByUserID, &c.ApprovedAt, &c.QuestionsAskedCount, &c.MaxQuestions,
			&missingBytes, &collectedBytes, &c.Notes, &c.CreatedAt, &c.UpdatedAt, &c.OwnerID, &c.Version, &c.DraftKey,
			&c.Outcome, &pName, &pCat,
		); err != nil {
			return nil, 0, err
		}
		_ = json.Unmarshal(missingBytes, &c.MissingFields)
		decoder := json.NewDecoder(bytes.NewReader(collectedBytes))
		decoder.UseNumber()
		_ = decoder.Decode(&c.CollectedData)
		if c.ProductID != nil && pName != nil {
			c.Product = &domain.Product{
				ID:       *c.ProductID,
				Name:     *pName,
				Category: *pCat,
			}
		}
		list = append(list, c)
	}
	return list, count, nil
}

// ListVisibleToUser exposes only requests whose current source grant still
// includes the buyer. Owner IDs alone are historical attribution and cannot
// bypass a revoked assignment.
func (r *ConversationRepo) ListVisibleToUser(ctx context.Context, userID uuid.UUID, state string, limit, offset int) ([]domain.Conversation, int64, error) {
	if limit <= 0 {
		limit = 20
	}
	if offset < 0 {
		offset = 0
	}
	stateClause := ""
	args := []any{userID}
	if state != "" {
		stateClause = " AND c.state=$2"
		args = append(args, state)
	}
	visible := conversationBuyerVisibility
	var total int64
	if err := r.db.Pool.QueryRow(ctx, "SELECT COUNT(*) FROM conversations c WHERE "+visible+stateClause, args...).Scan(&total); err != nil {
		return nil, 0, err
	}
	args = append(args, limit, offset)
	idx := 2
	if state != "" {
		idx = 3
	}
	rows, err := r.db.Pool.Query(ctx, fmt.Sprintf("SELECT c.id FROM conversations c WHERE %s%s ORDER BY c.created_at DESC LIMIT $%d OFFSET $%d", visible, stateClause, idx, idx+1), args...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	var list []domain.Conversation
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			return nil, 0, err
		}
		conversation, err := r.GetByID(ctx, id)
		if err != nil {
			return nil, 0, err
		}
		if conversation != nil {
			list = append(list, *conversation)
		}
	}
	return list, total, rows.Err()
}

// HasCurrentBuyerGrant rechecks buyer activity, interest and source assignment before approval.
func (r *ConversationRepo) HasCurrentBuyerGrant(ctx context.Context, conversationID uuid.UUID) (bool, error) {
	var allowed bool
	err := r.db.Pool.QueryRow(ctx, `
  SELECT EXISTS (
   SELECT 1 FROM conversations c
   JOIN conversation_requests cr ON cr.conversation_id=c.id AND cr.user_id=c.owner_id
   JOIN users u ON u.id=cr.user_id AND u.active=true AND u.role='buyer'
   JOIN offers o ON o.id=c.offer_id
   JOIN telegram_sources s ON s.id=o.source_id AND s.workspace_id=o.workspace_id AND s.is_active=true AND s.deleted_at IS NULL AND s.ingestion_status='active'
   JOIN source_assignments sa ON sa.workspace_id=o.workspace_id AND sa.source_id=o.source_id AND sa.buyer_id=cr.user_id
   JOIN interests i ON i.user_id=cr.user_id AND i.product_id=c.product_id AND i.buy_enabled=true
   WHERE c.id=$1 AND o.seller_id=c.seller_id AND `+eligibleOffer+`
  )`, conversationID).Scan(&allowed)
	return allowed, err
}

const conversationBuyerVisibility = `EXISTS (
	SELECT 1 FROM conversation_requests cr
	JOIN users u ON u.id=cr.user_id AND u.active AND u.role='buyer'
	JOIN offers o ON o.id=cr.offer_id
	JOIN telegram_sources ts ON ts.workspace_id=o.workspace_id AND ts.id=o.source_id
	JOIN source_assignments sa ON sa.workspace_id=o.workspace_id AND sa.source_id=o.source_id AND sa.buyer_id=u.id
	WHERE cr.conversation_id=c.id AND cr.user_id=$1 AND c.owner_id=u.id
	  AND ts.is_active AND ts.deleted_at IS NULL AND ts.ingestion_status='active'
)`

func (r *ConversationRepo) GetByIDForUser(ctx context.Context, id, userID uuid.UUID) (*domain.Conversation, error) {
	var exists bool
	err := r.db.Pool.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM conversations c WHERE c.id=$2 AND "+conversationBuyerVisibility+")", userID, id).Scan(&exists)
	if err != nil || !exists {
		return nil, err
	}
	return r.GetByID(ctx, id)
}

// RecoverAbandonedClaims turns expired dispatch leases into bounded recovery:
// rows that never passed the send-start marker return to the queue (or become
// visibly exhausted), while rows that may have reached the transport become
// reviewed uncertainty and are never resent automatically.
func (r *ConversationRepo) RecoverAbandonedClaims(ctx context.Context) (int64, error) {
	tx, err := r.db.Pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)
	rows, err := tx.Query(ctx, `
		SELECT c.id FROM conversations c
		WHERE c.id IN (
			SELECT m.conversation_id FROM outbound_messages m
			LEFT JOIN outbound_exchanges e ON e.outbound_id=m.id
			WHERE m.status='sending'
			  AND (
			    (e.state='sending' AND e.lease_until IS NOT NULL AND e.lease_until<NOW())
			    OR (e.id IS NULL AND COALESCE(m.send_started_at,m.claimed_at) < NOW()-INTERVAL '5 minutes')
			  )
		)
		ORDER BY c.id LIMIT 100
		FOR UPDATE`)
	if err != nil {
		return 0, err
	}
	var conversationIDs []uuid.UUID
	for rows.Next() {
		var conversationID uuid.UUID
		if err = rows.Scan(&conversationID); err != nil {
			rows.Close()
			return 0, err
		}
		conversationIDs = append(conversationIDs, conversationID)
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return 0, err
	}
	if len(conversationIDs) == 0 {
		return 0, tx.Commit(ctx)
	}
	rows, err = tx.Query(ctx, `
		SELECT m.id,m.conversation_id,m.claim_generation,m.send_started_at,m.recovery_count,m.text,
		       c.state,c.invalidated_at,c.approved_at
		FROM outbound_messages m JOIN conversations c ON c.id=m.conversation_id
		LEFT JOIN outbound_exchanges e ON e.outbound_id=m.id
		WHERE m.status='sending' AND m.conversation_id=ANY($1::uuid[])
		  AND (
		    (e.state='sending' AND e.lease_until IS NOT NULL AND e.lease_until<NOW())
		    OR (e.id IS NULL AND COALESCE(m.send_started_at,m.claimed_at) < NOW()-INTERVAL '5 minutes')
		  )
		ORDER BY m.created_at,m.id FOR UPDATE OF m`, conversationIDs)
	if err != nil {
		return 0, err
	}
	type claimRow struct {
		id, conversationID uuid.UUID
		generation         int64
		sendStarted        *time.Time
		recoveryCount      int
		text               string
		state              string
		invalidated        *time.Time
		approvedAt         *time.Time
	}
	var claims []claimRow
	for rows.Next() {
		var c claimRow
		if err = rows.Scan(&c.id, &c.conversationID, &c.generation, &c.sendStarted,
			&c.recoveryCount, &c.text, &c.state, &c.invalidated, &c.approvedAt); err != nil {
			rows.Close()
			return 0, err
		}
		claims = append(claims, c)
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return 0, err
	}
	recovered := int64(0)
	paused := map[uuid.UUID]bool{}
	audit := make([]map[string]any, 0, len(claims))
	for _, c := range claims {
		recovered++
		if c.sendStarted != nil {
			// The durable marker proves transport may have started. Keep the
			// claim generation and evidence, but never blind-resend.
			if _, err = tx.Exec(ctx, `UPDATE outbound_messages
				SET status='uncertain',uncertain_reason='claim_lease_expired',
				    last_error='Delivery outcome requires review'
				WHERE id=$1 AND status='sending' AND claim_generation=$2`,
				c.id, c.generation); err != nil {
				return 0, err
			}
			if _, err = tx.Exec(ctx, `UPDATE outbound_exchanges SET state='uncertain',lease_until=NULL,updated_at=NOW()
				WHERE outbound_id=$1 AND state='sending'`, c.id); err != nil {
				return 0, err
			}
			paused[c.conversationID] = true
			audit = append(audit, map[string]any{"outbound_id": c.id, "conversation_id": c.conversationID,
				"outcome": "uncertain", "reason": "claim_lease_expired", "generation": c.generation})
			continue
		}
		active := c.invalidated == nil && c.approvedAt != nil &&
			(c.state == "AWAITING_CONSENT" || c.state == "WAITING_FOR_REPLY" || c.state == "ACTIVE")
		switch {
		case c.state == "PAUSED":
			if _, err = tx.Exec(ctx, `UPDATE outbound_messages
				SET status='cancelled',cancel_reason='paused',claimed_at=NULL,send_started_at=NULL,
				    last_error='Recovered abandoned unsent claim'
				WHERE id=$1 AND status='sending' AND claim_generation=$2`, c.id, c.generation); err != nil {
				return 0, err
			}
			_, _ = tx.Exec(ctx, `UPDATE outbound_exchanges SET state='failed',lease_until=NULL,updated_at=NOW() WHERE outbound_id=$1`, c.id)
			audit = append(audit, map[string]any{"outbound_id": c.id, "conversation_id": c.conversationID,
				"outcome": "cancelled", "reason": "paused", "generation": c.generation})
		case !active:
			if _, err = tx.Exec(ctx, `UPDATE outbound_messages
				SET status='cancelled',cancel_reason='claim_recovered_inactive',claimed_at=NULL,send_started_at=NULL,
				    last_error='Recovered abandoned unsent claim'
				WHERE id=$1 AND status='sending' AND claim_generation=$2`, c.id, c.generation); err != nil {
				return 0, err
			}
			_, _ = tx.Exec(ctx, `UPDATE outbound_exchanges SET state='failed',lease_until=NULL,updated_at=NOW() WHERE outbound_id=$1`, c.id)
			audit = append(audit, map[string]any{"outbound_id": c.id, "conversation_id": c.conversationID,
				"outcome": "cancelled", "reason": "claim_recovered_inactive", "generation": c.generation})
		case c.recoveryCount+1 >= 3:
			if _, err = tx.Exec(ctx, `UPDATE outbound_messages
				SET status='exhausted',recovery_count=recovery_count+1,claimed_at=NULL,send_started_at=NULL,
				    last_error='Dispatch recovery limit exhausted'
				WHERE id=$1 AND status='sending' AND claim_generation=$2`, c.id, c.generation); err != nil {
				return 0, err
			}
			_, _ = tx.Exec(ctx, `UPDATE outbound_exchanges SET state='failed',lease_until=NULL,updated_at=NOW() WHERE outbound_id=$1`, c.id)
			paused[c.conversationID] = true
			audit = append(audit, map[string]any{"outbound_id": c.id, "conversation_id": c.conversationID,
				"outcome": "exhausted", "reason": "recovery_limit", "generation": c.generation})
		default:
			if _, err = tx.Exec(ctx, `UPDATE outbound_messages
				SET status='queued',recovery_count=recovery_count+1,claimed_at=NULL,send_started_at=NULL,
				    cancel_reason=NULL,available_at=NOW(),last_error='Recovered abandoned unsent claim'
				WHERE id=$1 AND status='sending' AND claim_generation=$2`, c.id, c.generation); err != nil {
				return 0, err
			}
			_, _ = tx.Exec(ctx, `UPDATE outbound_exchanges SET state='failed',lease_until=NULL,updated_at=NOW() WHERE outbound_id=$1`, c.id)
			audit = append(audit, map[string]any{"outbound_id": c.id, "conversation_id": c.conversationID,
				"outcome": "queued", "reason": "provably_unsent", "generation": c.generation})
		}
	}
	for conversationID := range paused {
		if _, err = tx.Exec(ctx, `UPDATE conversations SET state='PAUSED',
			notes=COALESCE(notes,'')||' | Delivery outcome requires review',version=version+1,updated_at=NOW()
			WHERE id=$1 AND state NOT IN ('COMPLETED','DECLINED','OPTED_OUT','CANCELLED','PAUSED')`, conversationID); err != nil {
			return 0, err
		}
	}
	for _, payload := range audit {
		raw, _ := json.Marshal(payload)
		if _, err = tx.Exec(ctx, `INSERT INTO audit_logs(actor_id,action,entity_type,entity_id,payload)
			VALUES('00000000-0000-0000-0000-000000000000','outbound.claim_recovered','outbound_message',$1,$2)`,
			payload["outbound_id"].(uuid.UUID).String(), raw); err != nil {
			return 0, err
		}
	}
	if err = tx.Commit(ctx); err != nil {
		return 0, err
	}
	return recovered, nil
}

// Pause stops new delivery and cancels every prompt that is provably unsent.
// It holds the conversation lock, so a dispatch either finished recording its
// outcome or has not started its RPC. An abandoned sending row is review work.
func (r *ConversationRepo) Pause(ctx context.Context, id uuid.UUID) error {
	release, err := r.db.ConversationLock(ctx, id)
	if err != nil {
		return err
	}
	defer release.Release()
	tx, err := r.db.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	var state domain.ConversationState
	if err = tx.QueryRow(ctx, `SELECT state FROM conversations WHERE id=$1 FOR UPDATE`, id).Scan(&state); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("conversation not found")
		}
		return err
	}
	if state == domain.ConvStateCompleted || state == domain.ConvStateDeclined ||
		state == domain.ConvStateOptedOut || state == domain.ConvStateCancelled {
		return fmt.Errorf("conversation is already closed")
	}
	if state == domain.ConvStatePaused {
		return nil
	}
	if _, err = tx.Exec(ctx, `UPDATE conversations SET state='PAUSED',version=version+1,updated_at=NOW() WHERE id=$1`, id); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `UPDATE outbound_messages SET status='cancelled',cancel_reason='paused',claimed_at=NULL
		WHERE conversation_id=$1 AND status IN ('queued','failed') AND send_started_at IS NULL`, id); err != nil {
		return err
	}
	// A claim that never passed the send-start marker is provably unsent and
	// can be cancelled under the conversation lock. A marked claim may have
	// reached the transport and is visible uncertainty instead.
	if _, err = tx.Exec(ctx, `UPDATE outbound_messages SET status='cancelled',cancel_reason='paused',
		claimed_at=NULL,send_started_at=NULL,last_error='Conversation paused before transport'
		WHERE conversation_id=$1 AND status='sending' AND send_started_at IS NULL`, id); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `UPDATE outbound_exchanges e SET state='failed',lease_until=NULL,updated_at=NOW()
		FROM outbound_messages m WHERE e.outbound_id=m.id AND m.conversation_id=$1
		  AND m.status='cancelled' AND m.cancel_reason='paused' AND e.state='sending'`, id); err != nil {
		return err
	}
	var inFlight int
	if err = tx.QueryRow(ctx, `SELECT COUNT(*) FROM outbound_messages WHERE conversation_id=$1 AND status='sending' AND send_started_at IS NOT NULL`, id).Scan(&inFlight); err != nil {
		return err
	}
	if inFlight > 0 {
		if _, err = tx.Exec(ctx, `UPDATE outbound_messages SET status='uncertain',
			uncertain_reason='paused_after_claim',last_error='Delivery outcome requires review'
			WHERE conversation_id=$1 AND status='sending' AND send_started_at IS NOT NULL`, id); err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, `UPDATE outbound_exchanges e SET state='uncertain',lease_until=NULL,updated_at=NOW()
			FROM outbound_messages m WHERE e.outbound_id=m.id AND m.conversation_id=$1 AND m.status='uncertain' AND e.state='sending'`, id); err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, `UPDATE conversations SET notes=COALESCE(notes,'')||' | Delivery outcome requires review',version=version+1,updated_at=NOW() WHERE id=$1`, id); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

// Resume restores a paused conversation and revives at most one prompt that
// was cancelled before send start. A claim already sent or still in flight is
// never resent automatically, and an ambiguous delivery blocks resume.
func (r *ConversationRepo) Resume(ctx context.Context, id uuid.UUID) (*domain.Conversation, error) {
	release, err := r.db.ConversationLock(ctx, id)
	if err != nil {
		return nil, err
	}
	defer release.Release()
	tx, err := r.db.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	var state domain.ConversationState
	var approvedAt *time.Time
	var consent bool
	var delivered int
	var seller, approvalAccount, approvalPeer int64
	var approvalLegacy bool
	var approvalExpires *time.Time
	if err = tx.QueryRow(ctx, `SELECT state,approved_at,consent_granted,seller_id,
		approval_legacy,COALESCE(approval_telegram_account_id,0),COALESCE(approval_peer_id,0),approval_expires_at,
		(SELECT COUNT(*) FROM outbound_messages m WHERE m.conversation_id=conversations.id AND m.status='sent' AND m.responded_at IS NULL)
		FROM conversations WHERE id=$1 FOR UPDATE`, id).
		Scan(&state, &approvedAt, &consent, &seller, &approvalLegacy, &approvalAccount, &approvalPeer, &approvalExpires, &delivered); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("conversation not found")
		}
		return nil, err
	}
	if state != domain.ConvStatePaused {
		return nil, fmt.Errorf("only paused conversations can be resumed")
	}
	var uncertain int
	if err = tx.QueryRow(ctx, `SELECT COUNT(*) FROM outbound_messages WHERE conversation_id=$1 AND status='uncertain'`, id).Scan(&uncertain); err != nil {
		return nil, err
	}
	if uncertain > 0 {
		return nil, fmt.Errorf("delivery outcome requires review before resume")
	}
	now := time.Now().UTC()
	approvalUsable := approvedAt != nil && !approvalLegacy && approvalAccount > 0 &&
		approvalPeer == seller && approvalExpires != nil && approvalExpires.After(now)
	if approvalUsable {
		var bindingLive bool
		if err = tx.QueryRow(ctx, `SELECT EXISTS(
			SELECT 1 FROM conversations c
			JOIN action_approvals a ON a.id=c.approval_action_id
			JOIN users u ON u.id=c.owner_id AND u.active=true AND u.role='buyer'
			JOIN interests i ON i.id=c.interest_id AND i.user_id=c.owner_id AND i.buy_enabled=true
			JOIN offers o ON o.id=c.offer_id AND o.seller_id=c.seller_id
			JOIN telegram_sources ts ON ts.id=o.source_id AND ts.workspace_id=o.workspace_id
			JOIN source_assignments sa ON sa.workspace_id=o.workspace_id AND sa.source_id=o.source_id AND sa.buyer_id=c.owner_id
			WHERE c.id=$1 AND a.binding_version=1 AND a.status='used' AND a.used_at IS NOT NULL
			  AND a.revoked_at IS NULL AND a.expires_at>NOW()
			  AND a.owner_id=c.owner_id AND a.workspace_id=o.workspace_id
			  AND a.action_type='contact' AND a.action_purpose=c.purpose
			  AND a.conversation_id=c.id AND a.telegram_account_id=$2 AND a.peer_id=c.seller_id
			  AND a.action_digest=c.approval_action_digest
			  AND a.requirement_id IS NOT DISTINCT FROM c.approval_requirement_id
			  AND a.requirement_version IS NOT DISTINCT FROM c.approval_requirement_version
			  AND a.offer_id=o.id AND a.listing_revision=o.source_revision_at
			  AND c.invalidated_at IS NULL
			  AND c.state IN ('AWAITING_CONSENT','WAITING_FOR_REPLY','ACTIVE','PAUSED')
			  AND c.approval_offer_revision_at=o.source_revision_at
			  AND c.approval_interest_version=i.version
			  AND o.listing_status='active' AND (o.expiration_date IS NULL OR o.expiration_date>NOW())
			  AND ts.is_active=true AND ts.deleted_at IS NULL AND ts.ingestion_status='active'
			  AND EXISTS(SELECT 1 FROM source_permissions p WHERE p.source_id=o.source_id AND p.purpose='contact'
			             AND p.revoked_at IS NULL AND p.expires_at>NOW() AND btrim(p.contact_basis)<>'')
			  AND NOT EXISTS(SELECT 1 FROM system_controls sc WHERE sc.name='outreach_halt' AND sc.enabled)
		)`, id, approvalAccount).Scan(&bindingLive); err != nil {
			return nil, err
		}
		if !bindingLive {
			approvalUsable = false
		}
	}
	var target domain.ConversationState
	switch {
	case !approvalUsable:
		// No exact, live approval remains. Resume only restores the operator
		// review state; a fresh approval is required before any prompt can run.
		target = domain.ConvStateAwaitingApproval
	case delivered > 0:
		// A paused conversation may still have a delivered, unanswered prompt.
		// Resuming returns to waiting for that reply; the consent flag cannot
		// erase an already-delivered message.
		target = domain.ConvStateWaitingForReply
	case !consent:
		target = domain.ConvStateAwaitingConsent
	default:
		// An exhausted or cancelled question was never delivered. Waiting for a
		// reply to it would hide the conversation from every valid next action.
		target = domain.ConvStateActive
	}
	if !approvalUsable && approvedAt != nil {
		// The old approval can never authorize another effect. Close delivered
		// exchanges explicitly so a fresh approval is not blocked by an old
		// unanswered prompt, while keeping the rows as delivery evidence.
		if _, err = tx.Exec(ctx, `UPDATE outbound_messages SET responded_at=NOW()
			WHERE conversation_id=$1 AND status='sent' AND responded_at IS NULL`, id); err != nil {
			return nil, err
		}
		if _, err = tx.Exec(ctx, `UPDATE outbound_exchanges e SET state='expired',lease_until=NULL,updated_at=NOW()
			FROM outbound_messages m WHERE e.outbound_id=m.id AND m.conversation_id=$1
			  AND e.state IN ('sending','sent')`, id); err != nil {
			return nil, err
		}
	}
	if _, err = tx.Exec(ctx, `UPDATE conversations SET state=$2,version=version+1,updated_at=NOW() WHERE id=$1`, id, target); err != nil {
		return nil, err
	}
	if approvalUsable {
		if _, err = tx.Exec(ctx, `UPDATE outbound_messages SET status='queued',cancel_reason=NULL,claimed_at=NULL,
			send_started_at=NULL,uncertain_reason=NULL,resume_count=resume_count+1,available_at=NOW()
			WHERE id=(
			  SELECT id FROM outbound_messages
			  WHERE conversation_id=$1 AND status='cancelled'
			    AND cancel_reason IN ('paused','operator_confirmed_unsent')
			    AND send_started_at IS NULL AND resume_count=0 AND attempts<3
			    AND approval_id IS NOT NULL AND action_digest<>'' AND content_digest<>''
			  ORDER BY created_at DESC,id DESC LIMIT 1 FOR UPDATE
			)`, id); err != nil {
			return nil, err
		}
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}
	return r.GetByID(ctx, id)
}

// Cancel ends operator contact without claiming that the seller declined.
func (r *ConversationRepo) Cancel(ctx context.Context, id uuid.UUID) error {
	release, err := r.db.ConversationLock(ctx, id)
	if err != nil {
		return err
	}
	defer release.Release()
	tx, err := r.db.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	var state domain.ConversationState
	if err = tx.QueryRow(ctx, `SELECT state FROM conversations WHERE id=$1 FOR UPDATE`, id).Scan(&state); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("conversation not found")
		}
		return err
	}
	if state == domain.ConvStateCompleted || state == domain.ConvStateDeclined ||
		state == domain.ConvStateOptedOut || state == domain.ConvStateCancelled {
		return nil
	}
	if _, err = tx.Exec(ctx, `UPDATE conversations SET state='CANCELLED',approval_expires_at=NULL,draft_key=NULL,version=version+1,updated_at=NOW() WHERE id=$1`, id); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `UPDATE outbound_messages SET status='cancelled',cancel_reason='operator_cancelled',claimed_at=NULL
		WHERE conversation_id=$1 AND status IN ('queued','failed') AND send_started_at IS NULL`, id); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `UPDATE outbound_messages SET status='cancelled',cancel_reason='operator_cancelled',
		claimed_at=NULL,send_started_at=NULL,last_error='Conversation cancelled before transport'
		WHERE conversation_id=$1 AND status='sending' AND send_started_at IS NULL`, id); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `UPDATE outbound_exchanges e SET state='failed',lease_until=NULL,updated_at=NOW()
		FROM outbound_messages m WHERE e.outbound_id=m.id AND m.conversation_id=$1
		  AND m.status='cancelled' AND m.cancel_reason='operator_cancelled' AND e.state='sending'`, id); err != nil {
		return err
	}
	// An abandoned claim under the conversation lock may have reached Telegram
	// before a crash; preserve it as review work rather than deleting evidence.
	var inFlight int
	if err = tx.QueryRow(ctx, `SELECT COUNT(*) FROM outbound_messages WHERE conversation_id=$1 AND status='sending' AND send_started_at IS NOT NULL`, id).Scan(&inFlight); err != nil {
		return err
	}
	if inFlight > 0 {
		if _, err = tx.Exec(ctx, `UPDATE outbound_messages SET status='uncertain',
			uncertain_reason='cancelled_after_claim',last_error='Delivery outcome requires review'
			WHERE conversation_id=$1 AND status='sending' AND send_started_at IS NOT NULL`, id); err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, `UPDATE conversations SET notes=COALESCE(notes,'')||' | Delivery outcome requires review',version=version+1,updated_at=NOW() WHERE id=$1`, id); err != nil {
			return err
		}
	}
	if _, err = tx.Exec(ctx, `UPDATE outbound_exchanges e SET state='stopped',lease_until=NULL,updated_at=NOW()
		FROM outbound_messages m WHERE e.outbound_id=m.id AND m.conversation_id=$1 AND e.state IN ('sending','sent','uncertain')`, id); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// SaveProgress atomically advances state and queues its outgoing message. The
// expected version prevents concurrent replies/approvals from advancing twice.
func (r *ConversationRepo) SaveProgress(ctx context.Context, c *domain.Conversation, text string) error {
	tx, err := r.db.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	retentionDays := 0
	inboundPresent := false
	if inbound, ok := ctx.Value(inboundKey{}).(inboundEvent); ok {
		inboundPresent = true
		// Private replies are retained only under the source's live contact
		// grant. The lookup happens inside the same transaction as the write, so
		// a revocation between the router's lookup and this write fails closed.
		err = tx.QueryRow(ctx, `
			SELECT p.retention_days
			FROM conversations c
			JOIN offers o ON o.id=c.offer_id
			JOIN source_permissions p ON p.source_id=o.source_id AND p.purpose='contact'
			WHERE c.id=$1 AND p.revoked_at IS NULL AND p.expires_at>NOW()
			  AND btrim(p.contact_basis)<>''`, c.ID).Scan(&retentionDays)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrPromptReplyUnmatched
		}
		if err != nil {
			return err
		}
		if replyID, guarded := ctx.Value(promptReplyKey{}).(int64); guarded {
			var id uuid.UUID
			err = tx.QueryRow(ctx, "SELECT c.id "+promptReplyScope+
				" AND c.id=$4 AND c.version=$5 FOR UPDATE OF c,u,i,o,ts,sa",
				inbound.peer, replyID, inbound.account, c.ID, c.Version).Scan(&id)
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrPromptReplyUnmatched
			}
			if err != nil {
				return err
			}
			// Re-evaluate the buyer requirement under the same transaction.
			// The approval snapshot matched, but a known exclusion introduced
			// after it must still stop a private answer from being consumed as
			// an authorized intake.
			var purpose string
			var interest domain.Interest
			var offer domain.Offer
			if err = tx.QueryRow(ctx, `
				SELECT c.purpose,i.buy_enabled,i.max_price_amount,i.price_basis,i.min_quantity,COALESCE(i.preferred_city,''),i.required_attributes,
				       o.price_amount,o.price_currency,COALESCE(o.quantity,0),COALESCE(o.seller_city,''),
				       COALESCE(o.brand,''),COALESCE(o.model,''),COALESCE(o.manufacturer,''),COALESCE(o.condition,''),
				       COALESCE(o.price_basis,''),o.pack_size,COALESCE(o.listing_status,'')
				FROM conversations c
				JOIN interests i ON i.id=c.interest_id
				JOIN offers o ON o.id=c.offer_id
				WHERE c.id=$1 FOR SHARE OF i,o`, c.ID).Scan(
				&purpose, &interest.BuyEnabled, &interest.MaxPriceAmount, &interest.PriceBasis, &interest.MinQuantity, &interest.PreferredCity, &interest.RequiredAttributes,
				&offer.PriceAmount, &offer.PriceCurrency, &offer.Quantity, &offer.SellerCity,
				&offer.Brand, &offer.Model, &offer.Manufacturer, &offer.Condition,
				&offer.PriceBasis, &offer.PackSize, &offer.ListingStatus); err != nil {
				return err
			}
			assessment := policy.EvaluateInterest(interest, &offer)
			if !policy.AuthorizesPurpose(purpose, assessment) {
				return ErrPromptReplyUnmatched
			}
		}
		tag, err := tx.Exec(ctx, `INSERT INTO inbound_receipts(peer_id,message_id,conversation_id,text,telegram_account_id,reply_to_message_id,expires_at) VALUES($1,$2,$3,$4,$5,$6,NOW()+make_interval(days=>$7)) ON CONFLICT DO NOTHING`, inbound.peer, inbound.message, c.ID, inbound.text, inbound.account, nullableReply(ctx), retentionDays)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return nil
		}
		if _, guarded := ctx.Value(promptReplyKey{}).(int64); guarded {
			tag, err = tx.Exec(ctx, `UPDATE outbound_messages SET responded_at=NOW()
				WHERE conversation_id=$1 AND telegram_account_id=$2 AND seller_id=$3 AND telegram_message_id=$4 AND status='sent' AND responded_at IS NULL`,
				c.ID, inbound.account, inbound.peer, ctx.Value(promptReplyKey{}).(int64))
			if err != nil {
				return err
			}
			if tag.RowsAffected() != 1 {
				return ErrPromptReplyUnmatched
			}
			if _, err = tx.Exec(ctx, `UPDATE outbound_exchanges e SET state='replied',updated_at=NOW()
				FROM outbound_messages m
				WHERE e.outbound_id=m.id AND e.state='sent' AND m.conversation_id=$1
				  AND m.telegram_account_id=$2 AND m.telegram_message_id=$3`,
				c.ID, inbound.account, ctx.Value(promptReplyKey{}).(int64)); err != nil {
				return err
			}
		}
	}
	data, _ := json.Marshal(c.CollectedData)
	fields, _ := json.Marshal(c.MissingFields)
	terminal := c.State == domain.ConvStateCompleted || c.State == domain.ConvStateDeclined ||
		c.State == domain.ConvStateOptedOut || c.State == domain.ConvStateCancelled
	tag, err := tx.Exec(ctx, `UPDATE conversations SET state=$1::text,consent_granted=$2,approved_by_user_id=$3,approved_at=$4,questions_asked_count=$5,missing_fields=$6,collected_data=$7,notes=$8,draft_key=CASE WHEN $1::text IN('COMPLETED','DECLINED','OPTED_OUT','CANCELLED') THEN NULL ELSE draft_key END,approval_expires_at=CASE WHEN $1::text IN('COMPLETED','DECLINED','OPTED_OUT','CANCELLED') THEN NULL ELSE approval_expires_at END,private_data_expires_at=CASE WHEN $11 THEN NOW()+make_interval(days=>$12) ELSE private_data_expires_at END,version=version+1,updated_at=NOW() WHERE id=$9 AND version=$10`, c.State, c.ConsentGranted, c.ApprovedByUserID, c.ApprovedAt, c.QuestionsAskedCount, fields, data, c.Notes, c.ID, c.Version, inboundPresent, retentionDays)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("conversation changed; reload and retry")
	}
	if text != "" {
		outboundID := uuid.New()
		var currentApprovalID *uuid.UUID
		var currentDigest string
		var ownerID uuid.UUID
		var approvalAccount, approvalPeer, sellerID int64
		var approvalLegacy bool
		var approvalExpires *time.Time
		var state, purpose, policyVersion string
		var offerID *uuid.UUID
		var listingRevision *time.Time
		var requirementID *uuid.UUID
		var requirementVersion *int
		if err = tx.QueryRow(ctx, `SELECT approval_action_id,approval_action_digest,owner_id,
			COALESCE(approval_telegram_account_id,0),COALESCE(approval_peer_id,0),
			approval_legacy,approval_expires_at,seller_id,state,purpose,approval_policy_version,
			offer_id,approval_offer_revision_at,approval_requirement_id,approval_requirement_version
			FROM conversations WHERE id=$1 FOR UPDATE`, c.ID).Scan(&currentApprovalID, &currentDigest, &ownerID,
			&approvalAccount, &approvalPeer, &approvalLegacy, &approvalExpires, &sellerID, &state,
			&purpose, &policyVersion, &offerID, &listingRevision, &requirementID, &requirementVersion); err != nil {
			return err
		}
		live := currentApprovalID != nil && currentDigest != "" && approvalAccount > 0 &&
			approvalPeer == sellerID && !approvalLegacy && approvalExpires != nil && approvalExpires.After(time.Now()) &&
			state != string(domain.ConvStatePaused) && state != string(domain.ConvStateCancelled) && offerID != nil
		if live {
			var approvalLive bool
			if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM action_approvals
				WHERE id=$1 AND owner_id=$2 AND action_type='contact' AND status='used'
				  AND revoked_at IS NULL AND expires_at>NOW())`, *currentApprovalID, ownerID).Scan(&approvalLive); err != nil {
				return err
			}
			if !approvalLive {
				live = false
			}
		}
		if live {
			// Every queued prompt carries its own one-use exact binding. A prior
			// contact approval cannot silently authorize different follow-up text.
			approvalID := uuid.New()
			contentDigest := buyerworkflow.ContentDigest(text)
			terms := buyerworkflow.ContactTerms(purpose, text, policyVersion)
			actionDigest, digestErr := buyerworkflow.ActionDigest(buyerworkflow.ActionBinding{
				ActionType: "contact", Purpose: purpose, WorkspaceID: domain.WorkspaceID,
				OwnerID: ownerID, ConversationID: &c.ID, TelegramAccountID: approvalAccount,
				PeerID: sellerID, RequirementID: requirementID, RequirementVersion: requirementVersion,
				OfferID: offerID, ListingRevision: listingRevision, ActionIdentity: approvalID,
				ExpiresAt: *approvalExpires, Terms: terms, Content: text,
			})
			if digestErr != nil {
				return digestErr
			}
			promptDigest := buyerworkflow.PromptDigest(actionDigest, outboundID, contentDigest)
			usedAt := time.Now().UTC()
			if _, err = tx.Exec(ctx, `INSERT INTO action_approvals(id,owner_id,workspace_id,action_type,action_purpose,
				conversation_id,telegram_account_id,peer_id,requirement_id,requirement_version,offer_id,listing_revision,
				action_identity,binding_version,action_digest,terms,status,expires_at,approved_by,approved_at,
				used_at,consumed_entity_type,consumed_entity_id)
				VALUES($1,$2,$3,'contact',$4,$5,$6,$7,$8,$9,$10,$11,$12,1,$13,$14,'used',$15,$16,$17,$18,
				  'conversation',$5)`,
				approvalID, ownerID, domain.WorkspaceID, purpose, c.ID, approvalAccount, sellerID,
				requirementID, requirementVersion, *offerID, listingRevision, approvalID,
				actionDigest, terms, *approvalExpires, c.ApprovedByUserID, *c.ApprovedAt, usedAt); err != nil {
				return fmt.Errorf("record prompt approval: %w", err)
			}
			if _, err = tx.Exec(ctx, `UPDATE conversations SET approval_action_id=$2,approval_action_digest=$3 WHERE id=$1`,
				c.ID, approvalID, actionDigest); err != nil {
				return err
			}
			if _, err = tx.Exec(ctx, `INSERT INTO outbound_messages(id,conversation_id,seller_id,text,telegram_account_id,
				approval_id,action_digest,content_digest) VALUES($1,$2,$3,$4,$5,$6,$7,$8)`,
				outboundID, c.ID, sellerID, text, approvalAccount, approvalID, promptDigest, contentDigest); err != nil {
				return err
			}
		} else if c.ApprovedAt == nil {
			// Unapproved legacy rows stay visible but dispatch cannot authorize them.
			if _, err = tx.Exec(ctx, `INSERT INTO outbound_messages(id,conversation_id,seller_id,text,telegram_account_id,
				content_digest) VALUES($1,$2,$3,$4,0,$5)`, outboundID, c.ID, sellerID, text,
				buyerworkflow.ContentDigest(text)); err != nil {
				return err
			}
		} else {
			return fmt.Errorf("approval has no live exact contact binding")
		}
	}
	// A seller answer is a conversation-scoped claim with provenance. It must
	// never overwrite the shared listing or the public price history: two
	// buyers may receive different statements and a private reply is not
	// verified sourcing.
	if inbound, ok := ctx.Value(inboundKey{}).(inboundEvent); ok && inbound.account > 0 {
		if claimed, ok := ctx.Value(claimFieldsKey{}).([]string); ok {
			var ownerID, offerID uuid.UUID
			var listingMessageID string
			var listingRevision time.Time
			if err = tx.QueryRow(ctx, `SELECT c.owner_id,o.id,o.source_message_id,o.source_revision_at
				FROM conversations c JOIN offers o ON o.id=c.offer_id WHERE c.id=$1`, c.ID).
				Scan(&ownerID, &offerID, &listingMessageID, &listingRevision); err != nil {
				return err
			}
			for _, field := range claimed {
				value, present := c.CollectedData[field]
				if !present {
					continue
				}
				raw, marshalErr := json.Marshal(value)
				if marshalErr != nil {
					return marshalErr
				}
				replyID := nullableReply(ctx)
				if _, err = tx.Exec(ctx, `INSERT INTO conversation_claims(
					id,conversation_id,field,value,provenance,telegram_account_id,peer_id,source_message_id,prompt_message_id,expires_at)
					VALUES($1,$2,$3,$4,'seller_reply',$5,$6,$7,$8,NOW()+make_interval(days=>$9))
					ON CONFLICT(conversation_id,field,source_message_id) DO UPDATE
					SET value=EXCLUDED.value,observed_at=NOW(),expires_at=EXCLUDED.expires_at`,
					uuid.New(), c.ID, field, raw, inbound.account, inbound.peer, inbound.message, replyID, retentionDays); err != nil {
					return err
				}
			}
			// Mirror the same correlated reply into the buyer evidence authority
			// without creating a second intake path. Unsupported raw keys remain
			// only in conversation_claims.
			for _, field := range claimed {
				value, present := c.CollectedData[field]
				if !present {
					continue
				}
				claimField, valueText := "", ""
				var valueAmount *int64
				var currency domain.Currency
				switch field {
				case "availability":
					claimField, valueText = "availability", fmt.Sprint(value)
				case "price_amount":
					amount, ok := numericClaimValue(value)
					if !ok || amount <= 0 {
						continue
					}
					claimField, valueText = "price", strconv.FormatInt(amount, 10)
					valueAmount = &amount
					if cur, ok := c.CollectedData["price_currency"].(string); ok {
						currency = domain.Currency(cur)
					}
				case "condition":
					claimField, valueText = "condition", fmt.Sprint(value)
				case "seller_city":
					claimField, valueText = "location", fmt.Sprint(value)
				default:
					continue
				}
				expiry := time.Now().UTC().Add(time.Duration(retentionDays) * 24 * time.Hour)
				claim := &domain.SellerClaim{ConversationID: c.ID, OwnerID: ownerID, OfferID: offerID,
					SellerID: c.SellerID, TelegramAccountID: inbound.account, SourceMessageID: listingMessageID,
					Field: claimField, ValueText: valueText, ValueAmount: valueAmount, Currency: currency,
					Provenance: "seller_message", EvidenceMessageID: strconv.FormatInt(inbound.message, 10),
					ExpiresAt: &expiry}
				if err = insertSellerClaimTx(ctx, tx, claim, &listingRevision); err != nil {
					return err
				}
			}
		}
	}
	if terminal {
		if _, err = tx.Exec(ctx, `UPDATE outbound_messages SET status='cancelled',cancel_reason='conversation_closed'
			WHERE conversation_id=$1 AND status IN ('queued','failed')`, c.ID); err != nil {
			return err
		}
		if c.State == domain.ConvStateOptedOut || c.State == domain.ConvStateCancelled {
			if _, err = tx.Exec(ctx, `UPDATE outbound_exchanges e SET state='stopped',lease_until=NULL,updated_at=NOW()
				FROM outbound_messages m WHERE e.outbound_id=m.id AND m.conversation_id=$1
				  AND e.state IN ('sending','sent')`, c.ID); err != nil {
				return err
			}
		}
	}
	if err = tx.Commit(ctx); err != nil {
		return err
	}
	c.Version++
	return nil
}

// A private answer can affect only the latest delivered prompt in its own
// authenticated account and seller dialogue. A newer queued question, a
// stopped peer, an exhausted approval or a changed requirement invalidates it.
const promptReplyScope = `
FROM conversations c
JOIN outbound_messages m ON m.conversation_id=c.id AND m.seller_id=c.seller_id
JOIN users u ON u.id=c.owner_id AND u.active AND u.role='buyer'
JOIN interests i ON i.user_id=u.id AND i.id=c.interest_id AND i.product_id=c.product_id AND i.buy_enabled
JOIN offers o ON o.id=c.offer_id AND o.seller_id=c.seller_id
JOIN telegram_sources ts ON ts.id=o.source_id AND ts.workspace_id=o.workspace_id
JOIN source_assignments sa ON sa.workspace_id=o.workspace_id AND sa.source_id=o.source_id AND sa.buyer_id=u.id
WHERE c.seller_id=$1 AND m.telegram_message_id=$2 AND m.status='sent' AND m.telegram_account_id=$3
 AND m.responded_at IS NULL
 AND c.state IN ('AWAITING_CONSENT','WAITING_FOR_REPLY','ACTIVE') AND c.approved_at IS NOT NULL
 AND NOT c.approval_legacy AND c.approval_purpose=c.purpose
 AND c.approval_expires_at>NOW() AND c.approval_purpose IN ('listing_intake','price_clarification','availability_check') AND c.approval_policy_version='purchasing-v1'
 AND c.approval_interest_version=i.version AND c.approval_offer_revision_at=o.source_revision_at
 AND c.approval_source_message_id=o.source_message_id AND c.approval_source_item_key=o.source_item_key
 AND c.approval_telegram_account_id=m.telegram_account_id AND m.telegram_account_id>0
 AND c.approval_peer_id=c.seller_id
 AND c.approval_price_amount IS NOT DISTINCT FROM o.price_amount
 AND COALESCE(c.approval_price_currency,'')=COALESCE(o.price_currency,'')
 AND COALESCE(c.approval_price_basis,'')=COALESCE(o.price_basis,'')
 AND c.approval_pack_size IS NOT DISTINCT FROM o.pack_size
 AND COALESCE(c.approval_quantity,0)=COALESCE(o.quantity,0)
 AND ts.is_active AND ts.deleted_at IS NULL AND ts.ingestion_status='active'
 AND ` + eligibleOffer + `
 AND NOT EXISTS (SELECT 1 FROM seller_profiles sp WHERE sp.seller_id=c.seller_id AND sp.opted_out)
 AND NOT EXISTS (SELECT 1 FROM seller_profiles sp WHERE sp.seller_id=c.seller_id AND sp.cooldown_until>NOW())
 AND EXISTS (SELECT 1 FROM source_permissions p WHERE p.source_id=o.source_id AND p.purpose='contact'
             AND p.revoked_at IS NULL AND p.expires_at>NOW() AND btrim(p.contact_basis)<>'')
 AND NOT EXISTS (SELECT 1 FROM telegram_peer_stops st WHERE st.telegram_account_id=$3 AND st.peer_id=c.seller_id)
 AND NOT EXISTS (
   SELECT 1 FROM outbound_messages later WHERE later.conversation_id=c.id
   AND (later.created_at,later.id)>(m.created_at,m.id)
 )`

// ErrPromptReplyUnmatched means a private reply could not be bound to exactly
// one live sent prompt. The caller must quarantine it; it must never be applied
// to a conversation by heuristic.
var ErrPromptReplyUnmatched = errors.New("private reply does not match a live sent prompt")

func (r *ConversationRepo) FindBySentPrompt(ctx context.Context, accountID, seller, replyID int64) (*domain.Conversation, error) {
	if accountID <= 0 || seller <= 0 || replyID <= 0 {
		return nil, nil
	}
	var id uuid.UUID
	err := r.db.Pool.QueryRow(ctx, "SELECT c.id "+promptReplyScope+
		" AND (SELECT COUNT(*) FROM outbound_messages WHERE telegram_account_id=$3 AND seller_id=$1 AND telegram_message_id=$2 AND status='sent')=1", seller, replyID, accountID).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return r.GetByID(ctx, id)
}

type promptReplyKey struct{}

func nullableReply(ctx context.Context) any {
	if replyID, ok := ctx.Value(promptReplyKey{}).(int64); ok {
		return replyID
	}
	return nil
}

// WithPromptReply binds an inbound message to one authenticated account, peer
// and reply-to message. The write transaction re-proves the binding.
func WithPromptReply(ctx context.Context, accountID, seller, message, replyID int64, text string) context.Context {
	return context.WithValue(WithInboundAccount(ctx, accountID, seller, message, text), promptReplyKey{}, replyID)
}

func (r *ConversationRepo) FindActiveBySeller(ctx context.Context, seller int64) (*domain.Conversation, error) {
	var id uuid.UUID
	err := r.db.Pool.QueryRow(ctx, `SELECT id FROM conversations WHERE seller_id=$1 AND state IN ('AWAITING_CONSENT','WAITING_FOR_REPLY','ACTIVE') ORDER BY updated_at DESC LIMIT 1`, seller).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return r.GetByID(ctx, id)
}

// ResolveDeliveryDisposition records one authenticated operator decision for a
// prompt whose transport outcome is unknown. It never resends: 'sent' marks the
// external effect as delivered, 'not_sent' makes the prompt provably unsent so a
// later action needs fresh authority. Repeated identical dispositions are
// idempotent and add no duplicate audit row.
func (r *ConversationRepo) ResolveDeliveryDisposition(ctx context.Context, actorID, conversationID, outboundID uuid.UUID, disposition, evidence string) (string, bool, error) {
	if disposition != "sent" && disposition != "not_sent" {
		return "", false, fmt.Errorf("disposition must be sent or not_sent")
	}
	if evidence == "" {
		return "", false, fmt.Errorf("operator evidence is required")
	}
	if actorID == uuid.Nil {
		return "", false, fmt.Errorf("authenticated operator is required")
	}
	// The exclusive boundary covers a transport call that has already started.
	// The conversation lock then orders the decision with pause/cancel and
	// dispatch's start-marker transaction using the same boundary -> conversation
	// lock order as the dispatcher.
	releaseBoundary, err := r.db.SendBoundaryLock(ctx, true)
	if err != nil {
		return "", false, fmt.Errorf("acquire send boundary: %w", err)
	}
	defer releaseBoundary.Release()
	releaseConversation, err := r.db.ConversationLock(ctx, conversationID)
	if err != nil {
		return "", false, fmt.Errorf("acquire conversation lock: %w", err)
	}
	defer releaseConversation.Release()
	tx, err := r.db.Pool.Begin(ctx)
	if err != nil {
		return "", false, err
	}
	defer tx.Rollback(ctx)
	var status, cancelReason string
	var telegramID *int64
	if err = tx.QueryRow(ctx, `SELECT m.status,COALESCE(m.cancel_reason,''),m.telegram_message_id
		FROM outbound_messages m JOIN conversations c ON c.id=m.conversation_id
		WHERE m.id=$1 AND m.conversation_id=$2 FOR UPDATE OF m,c`, outboundID, conversationID).
		Scan(&status, &cancelReason, &telegramID); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return "", false, fmt.Errorf("outbound message not found")
		}
		return "", false, err
	}
	if (status == "sent" && disposition == "sent") ||
		(status == "cancelled" && cancelReason == "operator_confirmed_unsent" && disposition == "not_sent") {
		return status, true, nil
	}
	if status != "uncertain" {
		return "", false, fmt.Errorf("delivery outcome is already resolved")
	}
	if disposition == "sent" {
		// Do not fabricate a remote message identity: disposition preserves an
		// existing provider id when one exists and otherwise leaves it NULL.
		if _, err = tx.Exec(ctx, `UPDATE outbound_messages SET status='sent',uncertain_reason='',
			cancel_reason='',last_error=NULL WHERE id=$1 AND status='uncertain'`, outboundID); err != nil {
			return "", false, err
		}
		if _, err = tx.Exec(ctx, `UPDATE outbound_exchanges SET state='sent',lease_until=NULL,updated_at=NOW()
			WHERE outbound_id=$1 AND state IN ('uncertain','sending','failed')`, outboundID); err != nil {
			return "", false, err
		}
	} else {
		if _, err = tx.Exec(ctx, `UPDATE outbound_messages SET status='cancelled',cancel_reason='operator_confirmed_unsent',
			uncertain_reason='',last_error='Operator confirmed the prompt was not sent',
			send_started_at=NULL,claimed_at=NULL WHERE id=$1 AND status='uncertain'`, outboundID); err != nil {
			return "", false, err
		}
		if _, err = tx.Exec(ctx, `UPDATE outbound_exchanges SET state='failed',lease_until=NULL,updated_at=NOW()
			WHERE outbound_id=$1 AND state IN ('uncertain','sending','failed')`, outboundID); err != nil {
			return "", false, err
		}
		// A not_sent disposition never reactivates the conversation or its
		// approval. The conversation remains paused until Resume revalidates
		// live policy, source grants, approval state and halt, and dispatch
		// independently rechecks exact binding.
	}
	if _, err = tx.Exec(ctx, `INSERT INTO audit_logs(actor_id,action,entity_type,entity_id,payload)
		VALUES($1,'outbound.delivery_disposition','outbound_message',$2,$3)`, actorID.String(), outboundID.String(),
		map[string]any{"conversation_id": conversationID, "disposition": disposition,
			"evidence": evidence, "previous_status": status, "telegram_message_id_present": telegramID != nil}); err != nil {
		return "", false, err
	}
	if err = tx.Commit(ctx); err != nil {
		return "", false, err
	}
	if disposition == "sent" {
		return "sent", false, nil
	}
	return "cancelled", false, nil
}

// QueueHistory returns the ordered private conversation transcript used by the
// owning buyer and administrators, including delivery uncertainty, exhaustion,
// cancellation reasons and exact approval state.
func (r *ConversationRepo) QueueHistory(ctx context.Context, id uuid.UUID) ([]map[string]any, error) {
	rows, err := r.db.Pool.Query(ctx, `
		SELECT m.id::text,m.text,m.status,m.created_at,m.telegram_message_id,m.last_error,'assistant' AS sender,
		       m.attempts,m.claim_generation,COALESCE(m.uncertain_reason,''),COALESCE(m.cancel_reason,''),
		       m.recovery_count,m.resume_count,COALESCE(m.approval_id::text,''),m.action_digest,m.content_digest,
		       m.send_started_at,m.claimed_at,COALESCE(m.available_at,m.created_at),
		       CASE WHEN a.revoked_at IS NOT NULL THEN 'revoked'
		            WHEN a.expires_at IS NOT NULL AND a.expires_at<=NOW() AND a.status NOT IN ('revoked','pending') THEN 'expired'
		            ELSE COALESCE(a.status,'') END,
		       a.expires_at,a.revoked_at
		FROM outbound_messages m
		LEFT JOIN action_approvals a ON a.id=m.approval_id
		WHERE m.conversation_id=$1
		UNION ALL
		SELECT peer_id::text||':'||message_id::text,text,'received',processed_at,message_id,NULL,'seller',
		       0,0,'','',0,0,'','','',NULL::timestamptz,NULL::timestamptz,processed_at,'',NULL::timestamptz,NULL::timestamptz
		FROM inbound_receipts WHERE conversation_id=$1
		ORDER BY created_at,id`, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []map[string]any{}
	for rows.Next() {
		var key string
		var text, status, sender string
		var created time.Time
		var mid *int64
		var last *string
		var attempts, recoveryCount, resumeCount int
		var generation int64
		var uncertainReason, cancelReason, approvalID, actionDigest, contentDigest, approvalStatus string
		var sendStarted, claimedAt *time.Time
		var availableAt time.Time
		var approvalExpires, approvalRevoked *time.Time
		if err = rows.Scan(&key, &text, &status, &created, &mid, &last, &sender,
			&attempts, &generation, &uncertainReason, &cancelReason,
			&recoveryCount, &resumeCount, &approvalID, &actionDigest, &contentDigest,
			&sendStarted, &claimedAt, &availableAt, &approvalStatus, &approvalExpires, &approvalRevoked); err != nil {
			return nil, err
		}
		out = append(out, map[string]any{"id": key, "text": text, "status": status, "sent_at": created,
			"sender": sender, "delivered": status == "sent", "telegram_message_id": mid, "last_error": last,
			"attempts": attempts, "claim_generation": generation, "uncertain_reason": uncertainReason,
			"cancel_reason": cancelReason, "recovery_count": recoveryCount, "resume_count": resumeCount,
			"approval_id": approvalID, "approval_status": approvalStatus, "action_digest": actionDigest,
			"content_digest": contentDigest, "send_started_at": sendStarted, "claimed_at": claimedAt,
			"available_at": availableAt, "approval_expires_at": approvalExpires, "approval_revoked_at": approvalRevoked})
	}
	return out, rows.Err()
}

type inboundKey struct{}
type inboundEvent struct {
	account, peer, message int64
	text                   string
}

func WithInbound(ctx context.Context, peer, message int64, text string) context.Context {
	return context.WithValue(ctx, inboundKey{}, inboundEvent{peer: peer, message: message, text: text})
}

func WithInboundAccount(ctx context.Context, account, peer, message int64, text string) context.Context {
	return context.WithValue(ctx, inboundKey{}, inboundEvent{account: account, peer: peer, message: message, text: text})
}

type claimFieldsKey struct{}

func numericClaimValue(value any) (int64, bool) {
	switch v := value.(type) {
	case int64:
		return v, true
	case int:
		return int64(v), true
	case json.Number:
		n, err := v.Int64()
		return n, err == nil
	case float64:
		if v != float64(int64(v)) {
			return 0, false
		}
		return int64(v), true
	case string:
		n, err := strconv.ParseInt(v, 10, 64)
		return n, err == nil
	default:
		return 0, false
	}
}

// WithClaimFields marks the collected-data keys that the current inbound reply
// actually supplied. SaveProgress records only those keys, with the reply as
// provenance, instead of attributing older answers to a newer message.
func WithClaimFields(ctx context.Context, fields []string) context.Context {
	return context.WithValue(ctx, claimFieldsKey{}, fields)
}
