package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/perso/perso-mind/internal/buyerworkflow"
	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/policy"
)

// MaxNegotiationRounds bounds buyer counters. Seller price updates never extend
// the limit; they merely invalidate any stale review approval.
const MaxNegotiationRounds = 2

type QuoteRepo struct {
	db *DB
}

func NewQuoteRepo(db *DB) *QuoteRepo {
	return &QuoteRepo{db: db}
}

// RecordSellerQuote appends one immutable seller quote. A changed quote
// invalidates every pending approval bound to the old terms and cancels
// unsent work, while keeping the prior quote rows as evidence.
func (r *QuoteRepo) RecordSellerQuote(ctx context.Context, quote *domain.SellerQuote) (*domain.SellerQuote, error) {
	if quote.ConversationID == uuid.Nil || quote.OwnerID == uuid.Nil || quote.PriceAmount < 0 {
		return nil, fmt.Errorf("quote scope and nonnegative amount are required")
	}
	if quote.PriceCurrency != domain.CurrencyToman && quote.PriceCurrency != domain.CurrencyRial {
		return nil, fmt.Errorf("quote requires an explicit toman or rial currency")
	}
	basis, err := normalizeQuoteBasis(quote.PriceBasis)
	if err != nil {
		return nil, err
	}
	quote.PriceBasis = basis
	if err = validateQuoteTerms(basis, quote.PackSize, quote.Quantity); err != nil {
		return nil, err
	}
	if quote.ExpiresAt != nil {
		expired := quote.ExpiresAt.UTC()
		if !expired.After(time.Now()) {
			return nil, fmt.Errorf("quote is expired")
		}
		quote.ExpiresAt = &expired
	}
	// A quote changes the reviewed terms. Take the exclusive send boundary so no
	// in-flight transport can send against terms this call is about to revoke.
	releaseBoundary, err := r.db.SendBoundaryLock(ctx, true)
	if err != nil {
		return nil, fmt.Errorf("acquire send boundary: %w", err)
	}
	defer releaseBoundary.Release()
	tx, err := r.db.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	if err = requireActiveBuyerTx(ctx, tx, quote.OwnerID); err != nil {
		return nil, err
	}
	var ownerID, sellerID uuid.UUID
	var seller int64
	var productID, offerID *uuid.UUID
	var listingRevision time.Time
	var requirementUnit string
	if err = tx.QueryRow(ctx, `SELECT c.owner_id,c.seller_id,COALESCE(c.product_id,o.product_id),c.offer_id,
		o.source_revision_at,COALESCE((SELECT rv.unit FROM owner_requirement_versions rv
		  WHERE rv.activated_interest_id=c.interest_id AND rv.status='confirmed'
		  ORDER BY rv.confirmed_at DESC LIMIT 1),'')
		FROM conversations c
		JOIN offers o ON o.id=c.offer_id AND o.seller_id=c.seller_id
		JOIN users u ON u.id=c.owner_id AND u.active=true AND u.role='buyer'
		JOIN telegram_sources ts ON ts.workspace_id=o.workspace_id AND ts.id=o.source_id
		JOIN source_assignments sa ON sa.workspace_id=o.workspace_id AND sa.source_id=o.source_id AND sa.buyer_id=c.owner_id
		WHERE c.id=$1 AND ts.is_active=true AND ts.deleted_at IS NULL AND ts.ingestion_status='active'
		  AND c.invalidated_at IS NULL AND c.state NOT IN ('COMPLETED','DECLINED','OPTED_OUT','CLOSED','CANCELLED')
		FOR UPDATE OF c`, quote.ConversationID).Scan(&ownerID, &seller, &productID, &offerID,
		&listingRevision, &requirementUnit); err != nil {
		return nil, fmt.Errorf("conversation not found")
	}
	_ = sellerID
	if ownerID != quote.OwnerID || seller != quote.SellerID {
		return nil, fmt.Errorf("quote is not scoped to this owner and seller")
	}
	if strings.TrimSpace(quote.Unit) == "" {
		quote.Unit = requirementUnit
	}
	// Replaying the identical latest seller quote is idempotent: it must not
	// create a version or invalidate an already-reviewed approval.
	var latest domain.SellerQuote
	var latestProduct *uuid.UUID
	var latestRevision *time.Time
	err = tx.QueryRow(ctx, `SELECT id,conversation_id,owner_id,seller_id,product_id,listing_revision,
		version,round,max_rounds,direction,price_amount,price_currency,price_basis,unit,pack_size,
		quantity,expires_at,status,nonbinding,created_by,created_at
		FROM seller_quotes WHERE conversation_id=$1 ORDER BY version DESC LIMIT 1`, quote.ConversationID).
		Scan(&latest.ID, &latest.ConversationID, &latest.OwnerID, &latest.SellerID, &latestProduct,
			&latestRevision, &latest.Version, &latest.Round, &latest.MaxRounds, &latest.Direction,
			&latest.PriceAmount, &latest.PriceCurrency, &latest.PriceBasis, &latest.Unit,
			&latest.PackSize, &latest.Quantity, &latest.ExpiresAt, &latest.Status, &latest.Nonbinding,
			&latest.CreatedBy, &latest.CreatedAt)
	latest.ProductID = latestProduct
	latest.ListingRevision = latestRevision
	if err == nil && latest.Direction == "seller" && latest.SellerID == quote.SellerID &&
		latest.Status == domain.QuoteStatusPending && sameQuoteTerms(&latest, quote, &listingRevision) {
		latest.Exhausted = latest.Round >= latest.MaxRounds
		if err = tx.Commit(ctx); err != nil {
			return nil, err
		}
		return &latest, nil
	}
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return nil, err
	}
	if _, err = tx.Exec(ctx, `UPDATE seller_quotes SET status='superseded'
		WHERE conversation_id=$1 AND status IN ('pending','countered')`, quote.ConversationID); err != nil {
		return nil, err
	}
	var round int
	if err = tx.QueryRow(ctx, `SELECT GREATEST(1,COALESCE(MAX(round),0)) FROM seller_quotes WHERE conversation_id=$1`,
		quote.ConversationID).Scan(&round); err != nil {
		return nil, err
	}
	if err = tx.QueryRow(ctx, `SELECT COALESCE(MAX(version),0)+1 FROM seller_quotes WHERE conversation_id=$1`,
		quote.ConversationID).Scan(&quote.Version); err != nil {
		return nil, err
	}
	quote.Round = round
	quote.MaxRounds = MaxNegotiationRounds
	quote.Direction = "seller"
	quote.Status = domain.QuoteStatusPending
	quote.Nonbinding = true
	quote.ProductID = productID
	quote.ListingRevision = &listingRevision
	quote.Exhausted = quote.Round >= quote.MaxRounds
	if err = tx.QueryRow(ctx, `INSERT INTO seller_quotes(conversation_id,owner_id,seller_id,product_id,listing_revision,
		version,round,max_rounds,direction,price_amount,price_currency,price_basis,unit,pack_size,quantity,
		expires_at,status,nonbinding)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,'seller',$9,$10,$11,$12,$13,$14,$15,'pending',true)
		RETURNING id,created_at`, quote.ConversationID, quote.OwnerID, quote.SellerID, productID,
		listingRevision, quote.Version, quote.Round, quote.MaxRounds, quote.PriceAmount,
		quote.PriceCurrency, quote.PriceBasis, quote.Unit, quote.PackSize, quote.Quantity,
		quote.ExpiresAt).Scan(&quote.ID, &quote.CreatedAt); err != nil {
		return nil, err
	}
	// The quote changed the reviewed terms. Every old action approval and
	// queued prompt is stale, but historical rows remain.
	if _, err = tx.Exec(ctx, `UPDATE action_approvals SET status='revoked',revoked_at=NOW()
		WHERE conversation_id=$1 AND revoked_at IS NULL AND status IN ('pending','approved','used')`, quote.ConversationID); err != nil {
		return nil, err
	}
	if _, err = tx.Exec(ctx, `UPDATE outbound_messages SET status='cancelled',cancel_reason='quote_changed',claimed_at=NULL,
		last_error='Seller quote changed'
		WHERE conversation_id=$1 AND (status IN ('queued','failed') OR (status='sending' AND send_started_at IS NULL))`,
		quote.ConversationID); err != nil {
		return nil, err
	}
	if _, err = tx.Exec(ctx, `UPDATE outbound_messages SET status='uncertain',uncertain_reason='quote_changed_during_send',
		last_error='Delivery outcome requires review'
		WHERE conversation_id=$1 AND status='sending' AND send_started_at IS NOT NULL`,
		quote.ConversationID); err != nil {
		return nil, err
	}
	if _, err = tx.Exec(ctx, `UPDATE conversations SET state='AWAITING_APPROVAL',approved_at=NULL,
		approved_by_user_id=NULL,approval_offer_revision_at=NULL,approval_source_message_id=NULL,
		approval_source_item_key=NULL,approval_interest_version=NULL,approval_expires_at=NULL,
		approval_price_amount=NULL,
		approval_price_currency=NULL,approval_price_basis=NULL,approval_pack_size=NULL,
		approval_quantity=NULL,approval_action_id=NULL,approval_action_digest='',
		approval_requirement_id=NULL,approval_requirement_version=NULL,
		version=version+1,updated_at=NOW()
		WHERE id=$1 AND invalidated_at IS NULL AND state NOT IN ('COMPLETED','DECLINED','OPTED_OUT','CLOSED','CANCELLED')`, quote.ConversationID); err != nil {
		return nil, err
	}
	if _, err = tx.Exec(ctx, `INSERT INTO audit_logs(actor_id,action,entity_type,entity_id,payload)
		VALUES($1,'seller_quote.recorded','seller_quote',$2,$3)`, quote.OwnerID.String(), quote.ID.String(),
		map[string]any{"conversation_id": quote.ConversationID, "version": quote.Version,
			"round": quote.Round, "amount": quote.PriceAmount, "currency": quote.PriceCurrency,
			"listing_revision": quote.ListingRevision, "expires_at": quote.ExpiresAt}); err != nil {
		return nil, err
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}
	return quote, nil
}

func normalizeQuoteBasis(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "unit":
		return "unit", nil
	case "pack", "box", "carton", "total":
		return strings.ToLower(strings.TrimSpace(raw)), nil
	default:
		return "", fmt.Errorf("unsupported price basis")
	}
}

func validateQuoteTerms(basis string, packSize, quantity *int) error {
	switch basis {
	case "unit":
		return nil
	case "pack", "box", "carton":
		if packSize == nil || *packSize <= 0 {
			return fmt.Errorf("pack quote requires a positive pack size")
		}
		if quantity != nil && *quantity <= 0 {
			return fmt.Errorf("quote quantity must be positive")
		}
		return nil
	case "total":
		if quantity == nil || *quantity <= 0 {
			return fmt.Errorf("total price quote requires a positive quantity")
		}
		return nil
	default:
		return fmt.Errorf("unsupported price basis")
	}
}

func sameQuoteTerms(latest *domain.SellerQuote, quote *domain.SellerQuote, revision *time.Time) bool {
	if latest.PriceAmount != quote.PriceAmount || latest.PriceCurrency != quote.PriceCurrency ||
		latest.PriceBasis != quote.PriceBasis || latest.Unit != quote.Unit ||
		!sameOptionalInt(latest.PackSize, quote.PackSize) || !sameOptionalInt(latest.Quantity, quote.Quantity) {
		return false
	}
	if (latest.ExpiresAt == nil) != (quote.ExpiresAt == nil) {
		return false
	}
	if latest.ExpiresAt != nil && quote.ExpiresAt != nil && !latest.ExpiresAt.Equal(*quote.ExpiresAt) {
		return false
	}
	if latest.ListingRevision == nil || revision == nil || !latest.ListingRevision.Equal(*revision) {
		return false
	}
	return true
}

// validateCounterConstraintsTx enforces the confirmed buyer constraints with
// exact rational arithmetic. A pack or total counter is compared by multiplying
// the unit cap instead of dividing the quoted amount.
func validateCounterConstraintsTx(ctx context.Context, tx pgx.Tx, ownerID uuid.UUID, productID *uuid.UUID,
	amount int64, currency domain.Currency, basis string, packSize, quantity *int) error {
	if amount <= 0 {
		return fmt.Errorf("counter amount must be positive")
	}
	if currency != domain.CurrencyToman && currency != domain.CurrencyRial {
		return fmt.Errorf("counter requires an explicit toman or rial currency")
	}
	normalized, err := normalizeQuoteBasis(basis)
	if err != nil {
		return err
	}
	basis = normalized
	if err = validateQuoteTerms(basis, packSize, quantity); err != nil {
		return err
	}
	if productID == nil {
		return nil
	}
	var interest domain.Interest
	var requiredRaw []byte
	err = tx.QueryRow(ctx, `SELECT max_price_amount,price_basis,min_quantity,buy_enabled,required_attributes
		FROM interests WHERE user_id=$1 AND product_id=$2`, ownerID, *productID).
		Scan(&interest.MaxPriceAmount, &interest.PriceBasis, &interest.MinQuantity, &interest.BuyEnabled, &requiredRaw)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	interest.RequiredAttributes = requiredRaw
	if !interest.BuyEnabled {
		return fmt.Errorf("buying interest is disabled")
	}
	if interest.MinQuantity != nil && quantity != nil && *quantity < *interest.MinQuantity {
		return fmt.Errorf("counter quantity is below the owner minimum")
	}
	if interest.MaxPriceAmount == nil {
		return nil
	}
	return policy.ValidateCounterPrice(interest, amount, currency, basis, packSize, quantity)
}

// ProposeCounter consumes one owner-approved counter action and records a
// nonbinding buyer quote. The cap is checked in toman; an unknown currency is
// rejected rather than compared approximately.
func (r *QuoteRepo) ProposeCounter(ctx context.Context, ownerID, conversationID, approvalID, quoteID uuid.UUID,
	amount int64, currency domain.Currency, basis string, packSize, quantity *int) (*domain.SellerQuote, error) {
	if amount <= 0 {
		return nil, fmt.Errorf("counter amount must be positive")
	}
	if currency != domain.CurrencyToman && currency != domain.CurrencyRial {
		return nil, fmt.Errorf("counter requires an explicit toman or rial currency")
	}
	basis, err := normalizeQuoteBasis(basis)
	if err != nil {
		return nil, err
	}
	if err = validateQuoteTerms(basis, packSize, quantity); err != nil {
		return nil, err
	}
	// Counter recording consumes exact authority and queues its bounded message;
	// serialize with every dispatch and quote mutation at the send boundary.
	releaseBoundary, err := r.db.SendBoundaryLock(ctx, true)
	if err != nil {
		return nil, fmt.Errorf("acquire send boundary: %w", err)
	}
	defer releaseBoundary.Release()
	tx, err := r.db.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	if err = requireActiveBuyerTx(ctx, tx, ownerID); err != nil {
		return nil, err
	}
	var productID *uuid.UUID
	var conversationOwner uuid.UUID
	var conversationState domain.ConversationState
	var outcomeExists bool
	// Lock the conversation before the quote, matching every other conversation
	// mutation so a concurrent quote record cannot invert the lock order.
	if err = tx.QueryRow(ctx, `SELECT c.owner_id,COALESCE(c.product_id,o.product_id),c.state FROM conversations c
		JOIN offers o ON o.id=c.offer_id AND o.seller_id=c.seller_id
		JOIN users u ON u.id=c.owner_id AND u.active=true AND u.role='buyer'
		JOIN telegram_sources ts ON ts.workspace_id=o.workspace_id AND ts.id=o.source_id
		JOIN source_assignments sa ON sa.workspace_id=o.workspace_id AND sa.source_id=o.source_id AND sa.buyer_id=c.owner_id
		WHERE c.id=$1 AND ts.is_active=true AND ts.deleted_at IS NULL AND ts.ingestion_status='active'
		  AND c.invalidated_at IS NULL
		FOR UPDATE OF c`, conversationID).Scan(&conversationOwner, &productID, &conversationState); err != nil {
		return nil, err
	}
	if conversationOwner != ownerID {
		return nil, fmt.Errorf("quote not found or unauthorized")
	}
	if conversationState == domain.ConvStateCompleted || conversationState == domain.ConvStateDeclined ||
		conversationState == domain.ConvStateOptedOut || conversationState == domain.ConvStateClosed ||
		conversationState == domain.ConvStateCancelled {
		return nil, fmt.Errorf("conversation is closed for negotiation")
	}
	if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM conversation_outcomes WHERE conversation_id=$1)`,
		conversationID).Scan(&outcomeExists); err != nil {
		return nil, err
	}
	if outcomeExists {
		return nil, fmt.Errorf("conversation already has a final outcome")
	}
	var target domain.SellerQuote
	var latestVersion int
	if err = tx.QueryRow(ctx, `SELECT id,conversation_id,owner_id,seller_id,product_id,listing_revision,
		version,round,max_rounds,direction,price_amount,price_currency,price_basis,unit,pack_size,quantity,
		expires_at,status,nonbinding FROM seller_quotes WHERE id=$1 FOR UPDATE`, quoteID).Scan(&target.ID,
		&target.ConversationID, &target.OwnerID, &target.SellerID, &target.ProductID, &target.ListingRevision,
		&target.Version, &target.Round, &target.MaxRounds, &target.Direction, &target.PriceAmount,
		&target.PriceCurrency, &target.PriceBasis, &target.Unit, &target.PackSize, &target.Quantity,
		&target.ExpiresAt, &target.Status, &target.Nonbinding); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("quote not found")
		}
		return nil, err
	}
	if target.ConversationID != conversationID {
		return nil, fmt.Errorf("quote not found or unauthorized")
	}
	if target.OwnerID != ownerID {
		return nil, fmt.Errorf("quote not found or unauthorized")
	}
	if err = tx.QueryRow(ctx, `SELECT COALESCE(MAX(version),0) FROM seller_quotes WHERE conversation_id=$1`,
		target.ConversationID).Scan(&latestVersion); err != nil {
		return nil, err
	}
	if target.Version != latestVersion || target.Direction != "seller" ||
		(target.Status != domain.QuoteStatusPending && target.Status != domain.QuoteStatusCountered) {
		return nil, fmt.Errorf("quote is no longer current")
	}
	if quantity == nil && target.Quantity != nil {
		value := *target.Quantity
		quantity = &value
	}
	if target.ExpiresAt != nil && !target.ExpiresAt.After(time.Now()) {
		return nil, fmt.Errorf("quote is expired")
	}
	if targetBasis, berr := normalizeQuoteBasis(target.PriceBasis); berr != nil || targetBasis != target.PriceBasis ||
		validateQuoteTerms(targetBasis, target.PackSize, target.Quantity) != nil {
		return nil, fmt.Errorf("quote terms are not comparable")
	}
	round := target.Round + 1
	if round > MaxNegotiationRounds || round > target.MaxRounds {
		return nil, fmt.Errorf("negotiation round limit reached")
	}
	// Inspect the approval binding before deciding whether this is the strict
	// server-derived path or a direct repository legacy fixture. New production
	// approvals are always binding_version=1 and cannot use standalone consume.
	bindingApproval, err := lockApproval(ctx, tx, ownerID, approvalID)
	if err != nil {
		return nil, err
	}
	var boundApproval *domain.ActionApproval
	if bindingApproval.BindingVersion > 0 {
		if bindingApproval.ActionType != "counter" || bindingApproval.ConversationID == nil ||
			*bindingApproval.ConversationID != target.ConversationID {
			return nil, fmt.Errorf("approval does not authorize this counter")
		}
		if bindingApproval.Status == domain.ApprovalStatusUsed {
			return nil, ErrApprovalUsed
		}
		if bindingApproval.Status != domain.ApprovalStatusApproved {
			return nil, ErrApprovalNotReady
		}
		if !bindingApproval.ExpiresAt.After(time.Now()) {
			return nil, ErrApprovalExpired
		}
		if bindingApproval.QuoteID == nil || *bindingApproval.QuoteID != target.ID ||
			bindingApproval.QuoteVersion != target.Version {
			return nil, ErrApprovalDigest
		}
		snap, serr := loadBoundConversationSnapshotTx(ctx, tx, ownerID, conversationID)
		if serr != nil {
			return nil, serr
		}
		if bindingApproval.WorkspaceID != snap.workspaceID || bindingApproval.TelegramAccountID != snap.accountID ||
			bindingApproval.PeerID != snap.sellerID || bindingApproval.OfferID == nil || *bindingApproval.OfferID != snap.offerID ||
			bindingApproval.ListingRevision == nil || !bindingApproval.ListingRevision.Equal(snap.listingRevision) ||
			!sameOptionalUUID(bindingApproval.RequirementID, snap.requirementID) ||
			!sameOptionalInt(bindingApproval.RequirementVersion, snap.requirementVersion) {
			return nil, ErrApprovalDigest
		}
		terms, terr := buyerworkflow.CanonicalTerms(buyerworkflow.CounterTerms(target.ID, target.Version,
			amount, string(currency), basis, packSize, quantity, round))
		if terr != nil {
			return nil, terr
		}
		storedTerms, terr := buyerworkflow.CanonicalTerms(bindingApproval.Terms)
		if terr != nil || !bytes.Equal(storedTerms, terms) {
			return nil, ErrApprovalDigest
		}
		expectedDigest, derr := buyerworkflow.ActionDigest(buyerworkflow.ActionBinding{
			ActionType: "counter", Purpose: bindingApproval.ActionPurpose, WorkspaceID: snap.workspaceID,
			OwnerID: ownerID, ConversationID: &conversationID, TelegramAccountID: snap.accountID,
			PeerID: snap.sellerID, RequirementID: snap.requirementID, RequirementVersion: snap.requirementVersion,
			OfferID: &snap.offerID, ListingRevision: &snap.listingRevision,
			QuoteID: &target.ID, QuoteVersion: target.Version, ActionIdentity: bindingApproval.ActionIdentity,
			ExpiresAt: bindingApproval.ExpiresAt, Terms: terms, Content: "",
		})
		if derr != nil {
			return nil, derr
		}
		if expectedDigest != bindingApproval.ActionDigest {
			return nil, ErrApprovalDigest
		}
		live, lerr := validateBoundApprovalTx(ctx, tx, bindingApproval)
		if lerr != nil {
			return nil, lerr
		}
		if !live {
			return nil, ErrApprovalNotReady
		}
		halted, herr := haltActiveTx(ctx, tx)
		if herr != nil {
			return nil, herr
		}
		if halted {
			return nil, ErrApprovalHalted
		}
		boundApproval = bindingApproval
	} else {
		digest := buyerworkflow.QuoteDigest(target.ConversationID, target.ID, amount, string(currency),
			basis, packSize, quantity, round)
		approval, cerr := consumeApprovalTx(ctx, tx, ownerID, approvalID, digest)
		if cerr != nil {
			return nil, cerr
		}
		if approval.ActionType != "counter" || approval.ConversationID == nil || *approval.ConversationID != target.ConversationID {
			return nil, fmt.Errorf("approval does not authorize this counter")
		}
	}
	if err = validateCounterConstraintsTx(ctx, tx, ownerID, productID, amount, currency, basis, packSize, quantity); err != nil {
		return nil, err
	}
	var version int
	if err = tx.QueryRow(ctx, `SELECT COALESCE(MAX(version),0)+1 FROM seller_quotes WHERE conversation_id=$1`,
		target.ConversationID).Scan(&version); err != nil {
		return nil, err
	}
	out := &domain.SellerQuote{ConversationID: target.ConversationID, OwnerID: ownerID,
		SellerID: target.SellerID, ProductID: target.ProductID, ListingRevision: target.ListingRevision,
		Version: version, Round: round, MaxRounds: MaxNegotiationRounds,
		Direction: "buyer", PriceAmount: amount, PriceCurrency: currency, PriceBasis: basis,
		Unit: target.Unit, PackSize: packSize, Quantity: quantity, Status: domain.QuoteStatusPending,
		Nonbinding: true, Exhausted: round >= MaxNegotiationRounds, CreatedBy: &ownerID}
	if err = tx.QueryRow(ctx, `INSERT INTO seller_quotes(conversation_id,owner_id,seller_id,product_id,
		listing_revision,version,round,max_rounds,direction,price_amount,price_currency,price_basis,unit,
		pack_size,quantity,status,nonbinding,created_by)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,'buyer',$9,$10,$11,$12,$13,$14,'pending',true,$15)
		RETURNING id,created_at`, out.ConversationID, out.OwnerID, out.SellerID, out.ProductID,
		out.ListingRevision, out.Version, out.Round, out.MaxRounds, out.PriceAmount, out.PriceCurrency,
		out.PriceBasis, out.Unit, out.PackSize, out.Quantity, ownerID).Scan(&out.ID, &out.CreatedAt); err != nil {
		return nil, err
	}
	if _, err = tx.Exec(ctx, `UPDATE seller_quotes SET status='countered' WHERE id=$1`, target.ID); err != nil {
		return nil, err
	}
	var outboundID *uuid.UUID
	if boundApproval != nil {
		tag, uerr := tx.Exec(ctx, `UPDATE action_approvals SET status='used',used_at=NOW(),
			consumed_entity_type='seller_quote',consumed_entity_id=$3
			WHERE id=$1 AND owner_id=$2 AND binding_version=1 AND status='approved'`,
			boundApproval.ID, ownerID, out.ID)
		if uerr != nil {
			return nil, uerr
		}
		if tag.RowsAffected() != 1 {
			return nil, ErrApprovalUsed
		}
		if uerr = auditApprovalTx(ctx, tx, ownerID, "action_approval.used", boundApproval, ""); uerr != nil {
			return nil, uerr
		}
		message := buyerworkflow.CounterMessage(amount, string(currency), basis, packSize, quantity, round)
		id := uuid.New()
		contentDigest := buyerworkflow.ContentDigest(message)
		promptDigest := buyerworkflow.PromptDigest(boundApproval.ActionDigest, id, contentDigest)
		if _, uerr = tx.Exec(ctx, `INSERT INTO outbound_messages(id,conversation_id,seller_id,text,
			telegram_account_id,approval_id,action_digest,content_digest)
			VALUES($1,$2,$3,$4,$5,$6,$7,$8)`, id, out.ConversationID, out.SellerID, message,
			boundApproval.TelegramAccountID, boundApproval.ID, promptDigest, contentDigest); uerr != nil {
			return nil, uerr
		}
		outboundID = &id
	}
	if _, err = tx.Exec(ctx, `INSERT INTO audit_logs(actor_id,action,entity_type,entity_id,payload)
		VALUES($1,'seller_quote.countered','seller_quote',$2,$3)`, ownerID.String(), out.ID.String(),
		map[string]any{"conversation_id": out.ConversationID, "version": out.Version,
			"round": out.Round, "amount": amount, "currency": currency, "nonbinding": true,
			"outbound_id": outboundID}); err != nil {
		return nil, err
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}
	return out, nil
}

// DeclineSellerQuote records a synthetic seller decline of the current
// negotiation. It ends the negotiation, revokes unused authority and cancels
// every queued negotiation prompt that has not crossed the transport marker.
func (r *QuoteRepo) DeclineSellerQuote(ctx context.Context, ownerID, conversationID uuid.UUID, sellerID int64) (*domain.SellerQuote, error) {
	if ownerID == uuid.Nil || conversationID == uuid.Nil || sellerID <= 0 {
		return nil, fmt.Errorf("owner, conversation and seller are required")
	}
	releaseBoundary, err := r.db.SendBoundaryLock(ctx, true)
	if err != nil {
		return nil, fmt.Errorf("acquire send boundary: %w", err)
	}
	defer releaseBoundary.Release()
	tx, err := r.db.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	if err = requireActiveBuyerTx(ctx, tx, ownerID); err != nil {
		return nil, err
	}
	var owner, seller uuid.UUID
	var actualSeller int64
	var state domain.ConversationState
	if err = tx.QueryRow(ctx, `SELECT c.owner_id,c.seller_id,c.state FROM conversations c
		JOIN offers o ON o.id=c.offer_id AND o.seller_id=c.seller_id
		JOIN telegram_sources ts ON ts.workspace_id=o.workspace_id AND ts.id=o.source_id
		JOIN source_assignments sa ON sa.workspace_id=o.workspace_id AND sa.source_id=o.source_id AND sa.buyer_id=c.owner_id
		WHERE c.id=$1 AND ts.is_active=true AND ts.deleted_at IS NULL AND ts.ingestion_status='active'
		  AND c.invalidated_at IS NULL FOR UPDATE OF c`, conversationID).Scan(&owner, &actualSeller, &state); err != nil {
		return nil, fmt.Errorf("conversation not found")
	}
	_ = seller
	if owner != ownerID || actualSeller != sellerID {
		return nil, fmt.Errorf("conversation is not scoped to this owner and seller")
	}
	closed := state == domain.ConvStateCompleted || state == domain.ConvStateDeclined ||
		state == domain.ConvStateOptedOut || state == domain.ConvStateClosed ||
		state == domain.ConvStateCancelled
	var out domain.SellerQuote
	err = tx.QueryRow(ctx, `SELECT id,conversation_id,owner_id,seller_id,product_id,listing_revision,
		version,round,max_rounds,direction,price_amount,price_currency,price_basis,unit,pack_size,quantity,
		expires_at,status,nonbinding,created_by,created_at
		FROM seller_quotes WHERE conversation_id=$1 ORDER BY version DESC LIMIT 1 FOR UPDATE`,
		conversationID).Scan(&out.ID, &out.ConversationID, &out.OwnerID, &out.SellerID, &out.ProductID,
		&out.ListingRevision, &out.Version, &out.Round, &out.MaxRounds, &out.Direction,
		&out.PriceAmount, &out.PriceCurrency, &out.PriceBasis, &out.Unit, &out.PackSize,
		&out.Quantity, &out.ExpiresAt, &out.Status, &out.Nonbinding, &out.CreatedBy, &out.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("no quote is available to decline")
	}
	if err != nil {
		return nil, err
	}
	if out.Status == domain.QuoteStatusDeclined {
		if err = tx.Commit(ctx); err != nil {
			return nil, err
		}
		out.Exhausted = out.Round >= out.MaxRounds
		return &out, nil
	}
	if closed {
		return nil, fmt.Errorf("conversation is already closed")
	}
	if out.Status != domain.QuoteStatusPending && out.Status != domain.QuoteStatusCountered {
		return nil, fmt.Errorf("current quote is not open for decline")
	}
	if _, err = tx.Exec(ctx, `UPDATE seller_quotes SET status='declined' WHERE id=$1`, out.ID); err != nil {
		return nil, err
	}
	if _, err = tx.Exec(ctx, `UPDATE action_approvals SET status='revoked',revoked_at=NOW()
		WHERE conversation_id=$1 AND revoked_at IS NULL AND status IN ('pending','approved')`,
		conversationID); err != nil {
		return nil, err
	}
	if _, err = tx.Exec(ctx, `UPDATE outbound_messages SET status='cancelled',cancel_reason='seller_declined',claimed_at=NULL,
		last_error='Seller declined negotiation'
		WHERE conversation_id=$1 AND (status IN ('queued','failed') OR (status='sending' AND send_started_at IS NULL))`,
		conversationID); err != nil {
		return nil, err
	}
	if _, err = tx.Exec(ctx, `UPDATE outbound_messages SET status='uncertain',uncertain_reason='seller_declined_during_send',
		last_error='Delivery outcome requires review'
		WHERE conversation_id=$1 AND status='sending' AND send_started_at IS NOT NULL`, conversationID); err != nil {
		return nil, err
	}
	if _, err = tx.Exec(ctx, `UPDATE conversations SET state='DECLINED',draft_key=NULL,approved_at=NULL,
		approval_expires_at=NULL,approval_action_id=NULL,approval_action_digest='',
		approval_requirement_id=NULL,approval_requirement_version=NULL,version=version+1,updated_at=NOW()
		WHERE id=$1`, conversationID); err != nil {
		return nil, err
	}
	if _, err = tx.Exec(ctx, `INSERT INTO audit_logs(actor_id,action,entity_type,entity_id,payload)
		VALUES($1,'seller_quote.declined','seller_quote',$2,$3)`, ownerID.String(), out.ID.String(),
		map[string]any{"conversation_id": conversationID, "version": out.Version, "direction": out.Direction}); err != nil {
		return nil, err
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}
	out.Status = domain.QuoteStatusDeclined
	out.Exhausted = out.Round >= out.MaxRounds
	return &out, nil
}

func (r *QuoteRepo) ListQuotes(ctx context.Context, ownerID, conversationID uuid.UUID) ([]domain.SellerQuote, error) {
	rows, err := r.db.Pool.Query(ctx, `SELECT q.id,q.conversation_id,q.owner_id,q.seller_id,q.product_id,
		q.listing_revision,q.version,q.round,q.max_rounds,q.direction,q.price_amount,q.price_currency,
		q.price_basis,q.unit,q.pack_size,q.quantity,q.expires_at,q.status,q.nonbinding,q.created_by,q.created_at
		FROM seller_quotes q
		JOIN users u ON u.id=q.owner_id AND u.active=true AND u.role='buyer'
		JOIN conversations c ON c.id=q.conversation_id AND c.owner_id=q.owner_id AND c.seller_id=q.seller_id
		JOIN offers o ON o.id=c.offer_id AND o.seller_id=c.seller_id
		JOIN telegram_sources ts ON ts.workspace_id=o.workspace_id AND ts.id=o.source_id
		JOIN source_assignments sa ON sa.workspace_id=o.workspace_id AND sa.source_id=o.source_id AND sa.buyer_id=q.owner_id
		WHERE q.owner_id=$1 AND q.conversation_id=$2
		  AND ts.is_active=true AND ts.deleted_at IS NULL AND ts.ingestion_status='active'
		ORDER BY q.version,q.id`, ownerID, conversationID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var list []domain.SellerQuote
	for rows.Next() {
		var quote domain.SellerQuote
		if err := rows.Scan(&quote.ID, &quote.ConversationID, &quote.OwnerID, &quote.SellerID,
			&quote.ProductID, &quote.ListingRevision, &quote.Version, &quote.Round, &quote.MaxRounds,
			&quote.Direction, &quote.PriceAmount, &quote.PriceCurrency, &quote.PriceBasis, &quote.Unit,
			&quote.PackSize, &quote.Quantity, &quote.ExpiresAt, &quote.Status, &quote.Nonbinding,
			&quote.CreatedBy, &quote.CreatedAt); err != nil {
			return nil, err
		}
		quote.Exhausted = quote.Round >= quote.MaxRounds
		list = append(list, quote)
	}
	return list, rows.Err()
}

// FinalizeOutcome records exactly one owner-reported result. A completed intake
// is not a purchase; only this row says what happened. A second finalization is
// rejected, and a second purchase for the same owner/product is impossible.
func (r *QuoteRepo) FinalizeOutcome(ctx context.Context, ownerID, conversationID uuid.UUID, outcome, notes string) (*domain.ConversationOutcome, error) {
	if outcome != domain.OutcomeBought && outcome != domain.OutcomeDeclined && outcome != domain.OutcomeAbandoned {
		return nil, fmt.Errorf("unsupported outcome")
	}
	// A final outcome must observe, not race, any prompt already at the transport.
	releaseBoundary, err := r.db.SendBoundaryLock(ctx, true)
	if err != nil {
		return nil, fmt.Errorf("acquire send boundary: %w", err)
	}
	defer releaseBoundary.Release()
	tx, err := r.db.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	if err = requireActiveBuyerTx(ctx, tx, ownerID); err != nil {
		return nil, err
	}
	var conversationOwner uuid.UUID
	var seller int64
	var offerID, productID *uuid.UUID
	if err = tx.QueryRow(ctx, `SELECT c.owner_id,c.seller_id,c.offer_id,c.product_id FROM conversations c
		JOIN offers o ON o.id=c.offer_id AND o.seller_id=c.seller_id
		WHERE c.id=$1 FOR UPDATE OF c`, conversationID).Scan(&conversationOwner, &seller, &offerID, &productID); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("conversation not found")
		}
		return nil, err
	}
	if conversationOwner != ownerID {
		return nil, fmt.Errorf("conversation not found or unauthorized")
	}
	var exists bool
	if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM conversation_outcomes WHERE conversation_id=$1)`,
		conversationID).Scan(&exists); err != nil {
		return nil, err
	}
	if exists {
		return nil, fmt.Errorf("outcome already recorded")
	}
	out := &domain.ConversationOutcome{ConversationID: conversationID, OwnerID: ownerID,
		OfferID: offerID, ProductID: productID, SellerID: seller, Outcome: outcome,
		Notes: notes, ReportedBy: ownerID}
	if err = tx.QueryRow(ctx, `INSERT INTO conversation_outcomes(conversation_id,owner_id,offer_id,
		product_id,seller_id,outcome,notes,reported_by) VALUES($1,$2,$3,$4,$5,$6,$7,$8)
		RETURNING created_at`, conversationID, ownerID, offerID, productID, seller, outcome, notes, ownerID).
		Scan(&out.CreatedAt); err != nil {
		return nil, fmt.Errorf("record outcome: %w", err)
	}
	state := domain.ConvStateCancelled
	switch outcome {
	case domain.OutcomeBought:
		state = domain.ConvStateCompleted
	case domain.OutcomeDeclined:
		state = domain.ConvStateDeclined
	}
	if _, err = tx.Exec(ctx, `UPDATE conversations SET state=$2,draft_key=NULL,version=version+1,updated_at=NOW() WHERE id=$1`,
		conversationID, state); err != nil {
		return nil, err
	}
	if _, err = tx.Exec(ctx, `UPDATE outbound_messages SET status='cancelled',cancel_reason='outcome_recorded',
		last_error='Conversation outcome recorded' WHERE conversation_id=$1 AND status IN ('queued','failed')`,
		conversationID); err != nil {
		return nil, err
	}
	if _, err = tx.Exec(ctx, `UPDATE outbound_exchanges e SET state='stopped',lease_until=NULL,updated_at=NOW()
		FROM outbound_messages m WHERE e.outbound_id=m.id AND m.conversation_id=$1 AND e.state IN ('sending','sent')`,
		conversationID); err != nil {
		return nil, err
	}
	if _, err = tx.Exec(ctx, `UPDATE action_approvals SET status='revoked',revoked_at=NOW()
		WHERE conversation_id=$1 AND revoked_at IS NULL AND status IN ('pending','approved')`, conversationID); err != nil {
		return nil, err
	}
	if _, err = tx.Exec(ctx, `INSERT INTO audit_logs(actor_id,action,entity_type,entity_id,payload)
		VALUES($1,'conversation.outcome','conversation',$2,$3)`, ownerID.String(), conversationID.String(),
		map[string]any{"outcome": outcome, "nonbinding_negotiation": true}); err != nil {
		return nil, err
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}
	return out, nil
}

// FinalizeOutcomeWithApproval consumes one exact owner-bound outcome approval
// atomically with the durable outcome row. Changing the outcome or notes,
// reusing the approval or acting after expiry/revocation/halt is rejected.
func (r *QuoteRepo) FinalizeOutcomeWithApproval(ctx context.Context, ownerID, conversationID, approvalID uuid.UUID,
	outcome, notes string) (*domain.ConversationOutcome, error) {
	if outcome != domain.OutcomeBought && outcome != domain.OutcomeDeclined && outcome != domain.OutcomeAbandoned {
		return nil, fmt.Errorf("unsupported outcome")
	}
	if ownerID == uuid.Nil || conversationID == uuid.Nil || approvalID == uuid.Nil {
		return nil, fmt.Errorf("owner, conversation and approval are required")
	}
	releaseBoundary, err := r.db.SendBoundaryLock(ctx, true)
	if err != nil {
		return nil, fmt.Errorf("acquire send boundary: %w", err)
	}
	defer releaseBoundary.Release()
	tx, err := r.db.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	if err = requireActiveBuyerTx(ctx, tx, ownerID); err != nil {
		return nil, err
	}
	approval, err := lockApproval(ctx, tx, ownerID, approvalID)
	if err != nil {
		return nil, err
	}
	if approval.BindingVersion == 0 || approval.ActionType != "outcome" || approval.ActionPurpose != "outcome_recording" ||
		approval.ConversationID == nil || *approval.ConversationID != conversationID {
		return nil, ErrApprovalNotBound
	}
	if approval.Status == domain.ApprovalStatusUsed {
		return nil, ErrApprovalUsed
	}
	if approval.Status != domain.ApprovalStatusApproved {
		return nil, ErrApprovalNotReady
	}
	if !approval.ExpiresAt.After(time.Now()) {
		return nil, ErrApprovalExpired
	}
	snap, err := loadBoundConversationSnapshotTx(ctx, tx, ownerID, conversationID)
	if err != nil {
		return nil, err
	}
	if approval.WorkspaceID != snap.workspaceID || approval.TelegramAccountID != snap.accountID ||
		approval.PeerID != snap.sellerID || approval.OfferID == nil || *approval.OfferID != snap.offerID ||
		approval.ListingRevision == nil || !approval.ListingRevision.Equal(snap.listingRevision) ||
		!sameOptionalUUID(approval.RequirementID, snap.requirementID) ||
		!sameOptionalInt(approval.RequirementVersion, snap.requirementVersion) {
		return nil, ErrApprovalDigest
	}
	rawTerms, _ := json.Marshal(struct {
		Outcome string `json:"outcome"`
		Notes   string `json:"notes"`
	}{outcome, notes})
	terms, err := buyerworkflow.CanonicalTerms(rawTerms)
	if err != nil {
		return nil, err
	}
	storedTerms, err := buyerworkflow.CanonicalTerms(approval.Terms)
	if err != nil || !bytes.Equal(storedTerms, terms) {
		return nil, ErrApprovalDigest
	}
	content := outcome + "\x00" + notes
	expectedDigest, err := buyerworkflow.ActionDigest(buyerworkflow.ActionBinding{
		ActionType: "outcome", Purpose: "outcome_recording", WorkspaceID: snap.workspaceID,
		OwnerID: ownerID, ConversationID: &conversationID, TelegramAccountID: snap.accountID,
		PeerID: snap.sellerID, RequirementID: snap.requirementID, RequirementVersion: snap.requirementVersion,
		OfferID: &snap.offerID, ListingRevision: &snap.listingRevision,
		ActionIdentity: approval.ActionIdentity, ExpiresAt: approval.ExpiresAt, Terms: terms, Content: content,
	})
	if err != nil {
		return nil, err
	}
	if expectedDigest != approval.ActionDigest {
		return nil, ErrApprovalDigest
	}
	live, err := validateBoundApprovalTx(ctx, tx, approval)
	if err != nil {
		return nil, err
	}
	if !live {
		return nil, ErrApprovalNotReady
	}
	halted, err := haltActiveTx(ctx, tx)
	if err != nil {
		return nil, err
	}
	if halted {
		return nil, ErrApprovalHalted
	}
	var exists bool
	if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM conversation_outcomes WHERE conversation_id=$1)`,
		conversationID).Scan(&exists); err != nil {
		return nil, err
	}
	if exists {
		return nil, fmt.Errorf("outcome already recorded")
	}
	var seller int64
	var offerID, productID *uuid.UUID
	if err = tx.QueryRow(ctx, `SELECT seller_id,offer_id,product_id FROM conversations WHERE id=$1`,
		conversationID).Scan(&seller, &offerID, &productID); err != nil {
		return nil, err
	}
	out := &domain.ConversationOutcome{ConversationID: conversationID, OwnerID: ownerID,
		OfferID: offerID, ProductID: productID, SellerID: seller, Outcome: outcome,
		Notes: notes, ReportedBy: ownerID}
	if err = tx.QueryRow(ctx, `INSERT INTO conversation_outcomes(conversation_id,owner_id,offer_id,
		product_id,seller_id,outcome,notes,reported_by) VALUES($1,$2,$3,$4,$5,$6,$7,$8)
		RETURNING created_at`, conversationID, ownerID, offerID, productID, seller, outcome, notes, ownerID).
		Scan(&out.CreatedAt); err != nil {
		return nil, fmt.Errorf("record outcome: %w", err)
	}
	state := domain.ConvStateCancelled
	switch outcome {
	case domain.OutcomeBought:
		state = domain.ConvStateCompleted
	case domain.OutcomeDeclined:
		state = domain.ConvStateDeclined
	}
	if _, err = tx.Exec(ctx, `UPDATE conversations SET state=$2,draft_key=NULL,approval_expires_at=NULL,
		version=version+1,updated_at=NOW() WHERE id=$1`, conversationID, state); err != nil {
		return nil, err
	}
	if _, err = tx.Exec(ctx, `UPDATE outbound_messages SET status='cancelled',cancel_reason='outcome_recorded',
		last_error='Conversation outcome recorded'
		WHERE conversation_id=$1 AND status IN ('queued','failed','sending')
		  AND (status<>'sending' OR send_started_at IS NULL)`, conversationID); err != nil {
		return nil, err
	}
	if _, err = tx.Exec(ctx, `UPDATE outbound_exchanges e SET state='stopped',lease_until=NULL,updated_at=NOW()
		FROM outbound_messages m WHERE e.outbound_id=m.id AND m.conversation_id=$1 AND e.state IN ('sending','sent')`,
		conversationID); err != nil {
		return nil, err
	}
	tag, err := tx.Exec(ctx, `UPDATE action_approvals SET status='used',used_at=NOW(),
		consumed_entity_type='conversation_outcome',consumed_entity_id=$3
		WHERE id=$1 AND owner_id=$2 AND binding_version=1 AND status='approved'`,
		approvalID, ownerID, conversationID)
	if err != nil {
		return nil, err
	}
	if tag.RowsAffected() != 1 {
		return nil, ErrApprovalUsed
	}
	if err = auditApprovalTx(ctx, tx, ownerID, "action_approval.used", approval, ""); err != nil {
		return nil, err
	}
	if _, err = tx.Exec(ctx, `UPDATE action_approvals SET status='revoked',revoked_at=NOW()
		WHERE conversation_id=$1 AND id<>$2 AND revoked_at IS NULL AND status IN ('pending','approved')`,
		conversationID, approvalID); err != nil {
		return nil, err
	}
	if _, err = tx.Exec(ctx, `INSERT INTO audit_logs(actor_id,action,entity_type,entity_id,payload)
		VALUES($1,'conversation.outcome','conversation',$2,$3)`, ownerID.String(), conversationID.String(),
		map[string]any{"outcome": outcome, "nonbinding_negotiation": true, "approval_id": approvalID}); err != nil {
		return nil, err
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}
	return out, nil
}

// Outcome returns the single recorded result, if any.
func (r *QuoteRepo) Outcome(ctx context.Context, ownerID, conversationID uuid.UUID) (*domain.ConversationOutcome, error) {
	var out domain.ConversationOutcome
	err := r.db.Pool.QueryRow(ctx, `SELECT o.conversation_id,o.owner_id,o.offer_id,o.product_id,o.seller_id,
		o.outcome,o.notes,o.reported_by,o.created_at FROM conversation_outcomes o
		JOIN users u ON u.id=o.owner_id AND u.active=true AND u.role='buyer'
		WHERE o.conversation_id=$1 AND o.owner_id=$2`, conversationID, ownerID).Scan(&out.ConversationID,
		&out.OwnerID, &out.OfferID, &out.ProductID, &out.SellerID, &out.Outcome, &out.Notes,
		&out.ReportedBy, &out.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return &out, err
}

var _ = time.Now

func sameOptionalUUID(a, b *uuid.UUID) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}

func sameOptionalInt(a, b *int) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}
