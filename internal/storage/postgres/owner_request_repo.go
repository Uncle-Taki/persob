package postgres

import (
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

var ErrRequirementNotFound = errors.New("requirement not found or unauthorized")

var ErrInboxNotFound = errors.New("inbox notification not found or unauthorized")

// RequirementVersionConflictError rejects confirmation of a superseded version.
type RequirementVersionConflictError struct {
	Version int
	Current int
}

func (e *RequirementVersionConflictError) Error() string {
	return fmt.Sprintf("requirement version %d is not current (current=%d)", e.Version, e.Current)
}

// RequirementDigestConflictError rejects confirmation of changed review bytes.
type RequirementDigestConflictError struct{}

func (*RequirementDigestConflictError) Error() string {
	return "requirement bytes changed; refresh the preview"
}

// RequirementStateConflictError rejects confirmation of a non-draft version.
type RequirementStateConflictError struct{}

func (*RequirementStateConflictError) Error() string {
	return "requirement version is not a draft"
}

// IncompleteRequirementError carries the exact clarification prompts shown to
// the owner. It is not a validation failure of the stored draft.
type IncompleteRequirementError struct {
	Clarifications []domain.Clarification
}

func (e *IncompleteRequirementError) Error() string {
	return "requirement is not ready for confirmation"
}

type OwnerRequestRepo struct {
	db *DB
}

func NewOwnerRequestRepo(db *DB) *OwnerRequestRepo {
	return &OwnerRequestRepo{db: db}
}

func previewDigest(preview *buyerworkflow.Preview, productID string) string {
	currency := ""
	if preview.MaxPriceAmount != nil {
		currency = string(preview.MaxPriceCurrency)
	}
	sum := buyerworkflow.Digest(preview.RawText, productID, preview.Quantity, preview.Unit,
		preview.Location, preview.Deadline, preview.MaxPriceAmount, currency)
	if preview.PriceBasis != "" {
		// Basis is part of the reviewed identity without changing legacy digests.
		return buyerworkflow.Digest(preview.RawText+"\x1f"+preview.PriceBasis, productID, preview.Quantity, preview.Unit,
			preview.Location, preview.Deadline, preview.MaxPriceAmount, currency)
	}
	return sum
}

func marshalPreview(preview *buyerworkflow.Preview) (candidates, required, clarifications []byte) {
	candidates, _ = json.Marshal(preview.ProductCandidates)
	required = preview.RequiredAttributes
	if len(required) == 0 || string(required) == "null" {
		required = []byte("{}")
	}
	clarifications, _ = json.Marshal(preview.Clarifications)
	return
}

func (r *OwnerRequestRepo) CreateVersion(ctx context.Context, ownerID uuid.UUID, preview *buyerworkflow.Preview) (*domain.OwnerRequirement, error) {
	if ownerID == uuid.Nil || preview == nil {
		return nil, fmt.Errorf("owner and preview are required")
	}
	candidates, required, clarifications := marshalPreview(preview)
	productID := ""
	if preview.ProductID != nil {
		productID = preview.ProductID.String()
	}
	digest := previewDigest(preview, productID)
	tx, err := r.db.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	if err = requireActiveBuyerTx(ctx, tx, ownerID); err != nil {
		return nil, err
	}
	var id uuid.UUID
	if err = tx.QueryRow(ctx, `INSERT INTO owner_requirements(owner_id,status,current_version) VALUES($1,'draft',1) RETURNING id`, ownerID).Scan(&id); err != nil {
		return nil, fmt.Errorf("create requirement: %w", err)
	}
	if _, err = tx.Exec(ctx, `INSERT INTO owner_requirement_versions(
		requirement_id,version,raw_text,product_id,product_candidates,quantity,unit,location,deadline,
		max_price_amount,max_price_currency,price_basis,required_attributes,clarifications,digest,status)
		VALUES($1,1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,'draft')`,
		id, preview.RawText, preview.ProductID, candidates, preview.Quantity, preview.Unit, preview.Location,
		preview.Deadline, preview.MaxPriceAmount, preview.MaxPriceCurrency, preview.PriceBasis, required, clarifications, digest); err != nil {
		return nil, fmt.Errorf("create requirement version: %w", err)
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}
	return r.Get(ctx, ownerID, id)
}

// AddVersion stores an edit as a new immutable draft. The previously confirmed
// version stays active until this draft is explicitly confirmed.
func (r *OwnerRequestRepo) AddVersion(ctx context.Context, ownerID, requirementID uuid.UUID, preview *buyerworkflow.Preview) (*domain.OwnerRequirement, error) {
	if preview == nil {
		return nil, fmt.Errorf("preview is required")
	}
	candidates, required, clarifications := marshalPreview(preview)
	productID := ""
	if preview.ProductID != nil {
		productID = preview.ProductID.String()
	}
	digest := previewDigest(preview, productID)
	tx, err := r.db.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	if err = requireActiveBuyerTx(ctx, tx, ownerID); err != nil {
		return nil, err
	}
	var current int
	var status string
	if err = tx.QueryRow(ctx, `SELECT current_version,status FROM owner_requirements
		WHERE id=$1 AND owner_id=$2 FOR UPDATE`, requirementID, ownerID).Scan(&current, &status); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrRequirementNotFound
		}
		return nil, err
	}
	if status == domain.RequirementStatusAbandoned {
		return nil, fmt.Errorf("requirement is abandoned")
	}
	next := current + 1
	if _, err = tx.Exec(ctx, `INSERT INTO owner_requirement_versions(
		requirement_id,version,raw_text,product_id,product_candidates,quantity,unit,location,deadline,
		max_price_amount,max_price_currency,price_basis,required_attributes,clarifications,digest,status)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,'draft')`,
		requirementID, next, preview.RawText, preview.ProductID, candidates, preview.Quantity, preview.Unit,
		preview.Location, preview.Deadline, preview.MaxPriceAmount, preview.MaxPriceCurrency, preview.PriceBasis, required, clarifications, digest); err != nil {
		return nil, fmt.Errorf("add requirement version: %w", err)
	}
	if _, err = tx.Exec(ctx, `UPDATE owner_requirements SET current_version=$2,status='draft',updated_at=NOW() WHERE id=$1`, requirementID, next); err != nil {
		return nil, err
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}
	return r.Get(ctx, ownerID, requirementID)
}

// hasOtherConfirmedRequirementForProductTx reports whether another active
// confirmed requirement by this owner still authorizes a product. Interest is
// shared per owner/product, so retiring one requirement must not blanket-disable
// another independently valid requirement for the same product.
func hasOtherConfirmedRequirementForProductTx(ctx context.Context, tx pgx.Tx, ownerID, excludeRequirementID, productID uuid.UUID) (bool, error) {
	var exists bool
	err := tx.QueryRow(ctx, `SELECT EXISTS(
		SELECT 1 FROM owner_requirements r
		JOIN owner_requirement_versions v ON v.requirement_id=r.id
		 AND v.version=r.confirmed_version AND v.status='confirmed'
		WHERE r.owner_id=$1 AND r.id<>$2 AND r.status='confirmed'
		  AND r.confirmed_version IS NOT NULL AND v.product_id=$3
	)`, ownerID, excludeRequirementID, productID).Scan(&exists)
	return exists, err
}

// reactivateOtherRequirementProductTx restores the shared owner/product
// interest to the terms and binding of a still-confirmed independent
// requirement. It is a no-op when that requirement already owns the current
// interest version, so ordinary confirmations preserve its live derivatives.
func reactivateOtherRequirementProductTx(ctx context.Context, tx pgx.Tx, ownerID, excludeRequirementID, productID uuid.UUID) error {
	var otherReqID uuid.UUID
	var version int
	var maxPrice *int64
	var basis, location string
	var minQuantity *int
	var requiredRaw []byte
	var activatedInterestID *uuid.UUID
	var activatedVersion *int64
	if err := tx.QueryRow(ctx, `SELECT r.id,v.version,v.max_price_amount,v.price_basis,v.quantity,
		COALESCE(v.location,''),v.required_attributes,v.activated_interest_id,v.activated_interest_version
		FROM owner_requirements r
		JOIN owner_requirement_versions v ON v.requirement_id=r.id
		 AND v.version=r.confirmed_version AND v.status='confirmed'
		WHERE r.owner_id=$1 AND r.id<>$2 AND r.status='confirmed'
		  AND r.confirmed_version IS NOT NULL AND v.product_id=$3
		ORDER BY COALESCE(v.confirmed_at,r.updated_at) DESC,r.id DESC LIMIT 1`,
		ownerID, excludeRequirementID, productID).Scan(&otherReqID, &version, &maxPrice, &basis,
		&minQuantity, &location, &requiredRaw, &activatedInterestID, &activatedVersion); err != nil {
		return err
	}
	var interestID uuid.UUID
	var currentVersion int64
	var buyEnabled bool
	if err := tx.QueryRow(ctx, `SELECT id,version,buy_enabled FROM interests
		WHERE user_id=$1 AND product_id=$2 FOR UPDATE`, ownerID, productID).Scan(&interestID, &currentVersion, &buyEnabled); err != nil {
		return err
	}
	if buyEnabled && activatedInterestID != nil && *activatedInterestID == interestID &&
		activatedVersion != nil && *activatedVersion == currentVersion {
		return nil
	}
	normalized := strings.ToLower(strings.TrimSpace(basis))
	if err := policy.ValidatePriceBasis(normalized); err != nil {
		return err
	}
	required := requiredRaw
	if len(required) == 0 || string(required) == "null" {
		required = []byte("{}")
	}
	if normalized != "" {
		var err error
		required, err = policy.WithPriceBasisMetadata(required, normalized)
		if err != nil {
			return err
		}
	}
	var newVersion int64
	if err := tx.QueryRow(ctx, `UPDATE interests SET buy_enabled=true,max_price_amount=$3,
		price_basis=$4,min_quantity=$5,preferred_city=$6,required_attributes=$7,
		version=version+1,updated_at=NOW()
		WHERE id=$1 AND user_id=$2 RETURNING version`,
		interestID, ownerID, maxPrice, normalized, minQuantity, location, required).Scan(&newVersion); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE owner_requirement_versions
		SET activated_interest_id=$3,activated_interest_version=$4
		WHERE requirement_id=$1 AND version=$2`, otherReqID, version, interestID, newVersion); err != nil {
		return err
	}
	// Old matches were bound to the superseded interest version; live reads
	// already reject them, and deleting them prevents stale history reuse.
	if _, err := tx.Exec(ctx, `DELETE FROM offer_match_results WHERE user_id=$1 AND product_id=$2`,
		ownerID, productID); err != nil {
		return err
	}
	return nil
}

// retireRequirementProductTx atomically withdraws the authority and derived
// work attributable to a superseded requirement. When no other confirmed
// requirement remains for the product it retires the whole product interest;
// otherwise it only closes work explicitly bound to this requirement version,
// preserving independent requirements for the same product.
func retireRequirementProductTx(ctx context.Context, tx pgx.Tx, ownerID, requirementID, productID uuid.UUID, reason string, wholeProduct bool) error {
	approvalScope := `owner_id=$1 AND product_id=$2`
	approvalArgs := []any{ownerID, productID, requirementID}
	if !wholeProduct {
		approvalScope += ` AND approval_requirement_id=$4`
		approvalArgs = append(approvalArgs, requirementID)
	}
	// Revoke approvals before clearing the conversation's requirement binding.
	if _, err := tx.Exec(ctx, `UPDATE action_approvals SET status='revoked',revoked_at=NOW()
		WHERE revoked_at IS NULL AND status IN ('pending','approved','used')
		  AND (requirement_id=$3 OR conversation_id IN
		       (SELECT id FROM conversations WHERE `+approvalScope+`))`,
		approvalArgs...); err != nil {
		return err
	}
	outboundScope := `owner_id=$1 AND product_id=$2`
	outboundArgs := []any{ownerID, productID, reason}
	if !wholeProduct {
		outboundScope += ` AND approval_requirement_id=$4`
		outboundArgs = append(outboundArgs, requirementID)
	}
	if _, err := tx.Exec(ctx, `UPDATE outbound_messages SET status='cancelled',cancel_reason=$3,
		claimed_at=NULL,last_error='Buyer requirement changed'
		WHERE (status IN ('queued','failed') OR (status='sending' AND send_started_at IS NULL))
		  AND conversation_id IN (SELECT id FROM conversations WHERE `+outboundScope+`)`, outboundArgs...); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE outbound_messages SET status='uncertain',uncertain_reason=$3,
		last_error='Delivery outcome requires review'
		WHERE status='sending' AND send_started_at IS NOT NULL
		  AND conversation_id IN (SELECT id FROM conversations WHERE `+outboundScope+`)`, outboundArgs...); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE conversations SET state='CLOSED',
		approved_at=NULL,approved_by_user_id=NULL,
		approval_offer_revision_at=NULL,approval_source_message_id=NULL,approval_source_item_key=NULL,
		approval_interest_version=NULL,approval_expires_at=NULL,approval_legacy=false,
		approval_telegram_account_id=NULL,approval_peer_id=NULL,
		approval_price_amount=NULL,approval_price_currency=NULL,approval_price_basis=NULL,
		approval_pack_size=NULL,approval_quantity=NULL,draft_key=NULL,
		approval_action_id=NULL,approval_action_digest='',approval_requirement_id=NULL,
		approval_requirement_version=NULL,
		invalidated_at=COALESCE(invalidated_at,NOW()),
		invalidated_reason=CASE WHEN invalidated_at IS NULL THEN $3 ELSE invalidated_reason END,
		version=version+1,updated_at=NOW()
		WHERE `+outboundScope+` AND state NOT IN ('COMPLETED','DECLINED','OPTED_OUT','CANCELLED','CLOSED')`,
		outboundArgs...); err != nil {
		return err
	}
	if !wholeProduct {
		return nil
	}
	if _, err := tx.Exec(ctx, `DELETE FROM offer_match_results WHERE user_id=$1 AND product_id=$2`, ownerID, productID); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE interests SET buy_enabled=false,version=version+1,updated_at=NOW()
		WHERE user_id=$1 AND product_id=$2`, ownerID, productID); err != nil {
		return err
	}
	return nil
}

// Confirm activates exactly the reviewed version. It creates or replaces the
// owner's product interest and invalidates every match, draft and queued effect
// derived from the previous requirement version.
func (r *OwnerRequestRepo) Confirm(ctx context.Context, ownerID, requirementID uuid.UUID, version int, digest string) (*domain.OwnerRequirement, error) {
	// Confirmation invalidates approvals and queued effects. The exclusive
	// boundary waits for transport sends that may still be in flight.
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
	var current int
	var confirmed *int
	var status string
	if err = tx.QueryRow(ctx, `SELECT current_version,confirmed_version,status FROM owner_requirements
		WHERE id=$1 AND owner_id=$2 FOR UPDATE`, requirementID, ownerID).Scan(&current, &confirmed, &status); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrRequirementNotFound
		}
		return nil, err
	}
	if status == domain.RequirementStatusAbandoned {
		return nil, fmt.Errorf("requirement is abandoned")
	}
	if confirmed != nil && *confirmed == version && current == version {
		// Duplicate confirmation of the same immutable version is idempotent,
		// but it still has to present the exact digest the owner reviewed.
		var storedDigest string
		if err = tx.QueryRow(ctx, `SELECT digest FROM owner_requirement_versions
			WHERE requirement_id=$1 AND version=$2`, requirementID, version).Scan(&storedDigest); err != nil {
			return nil, err
		}
		if digest != storedDigest {
			return nil, &RequirementDigestConflictError{}
		}
		if err = tx.Commit(ctx); err != nil {
			return nil, err
		}
		return r.Get(ctx, ownerID, requirementID)
	}
	if current != version {
		return nil, &RequirementVersionConflictError{Version: version, Current: current}
	}
	var v domain.OwnerRequirementVersion
	var candidatesRaw, requiredRaw, clarificationsRaw []byte
	var maxPrice *int64
	var currency string
	if err = tx.QueryRow(ctx, `SELECT requirement_id,version,raw_text,product_id,product_candidates,quantity,unit,
		location,deadline,max_price_amount,max_price_currency,price_basis,required_attributes,clarifications,digest,status
		FROM owner_requirement_versions WHERE requirement_id=$1 AND version=$2 FOR UPDATE`,
		requirementID, version).Scan(&v.RequirementID, &v.Version, &v.RawText, &v.ProductID, &candidatesRaw,
		&v.Quantity, &v.Unit, &v.Location, &v.Deadline, &maxPrice, &currency, &v.PriceBasis, &requiredRaw,
		&clarificationsRaw, &v.Digest, &v.Status); err != nil {
		return nil, err
	}
	_ = json.Unmarshal(candidatesRaw, &v.ProductCandidates)
	_ = json.Unmarshal(requiredRaw, &v.RequiredAttributes)
	_ = json.Unmarshal(clarificationsRaw, &v.Clarifications)
	v.MaxPriceAmount = maxPrice
	v.MaxPriceCurrency = domain.Currency(currency)
	if v.Status != "draft" {
		return nil, &RequirementStateConflictError{}
	}
	if digest == "" || digest != v.Digest {
		return nil, &RequirementDigestConflictError{}
	}
	if !v.Ready() {
		return nil, &IncompleteRequirementError{Clarifications: v.Clarifications}
	}
	var productExists bool
	if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM products WHERE id=$1)`, *v.ProductID).Scan(&productExists); err != nil || !productExists {
		return nil, fmt.Errorf("product not found")
	}
	required := v.RequiredAttributes
	if len(required) == 0 || string(required) == "null" {
		required = []byte("{}")
	}
	priceBasis := strings.ToLower(strings.TrimSpace(v.PriceBasis))
	if err = policy.ValidatePriceBasis(priceBasis); err != nil {
		return nil, err
	}
	if priceBasis != "" {
		required, err = policy.WithPriceBasisMetadata(required, priceBasis)
		if err != nil {
			return nil, err
		}
	}
	oldProductID := uuid.Nil
	if confirmed != nil && *confirmed != version {
		if err = tx.QueryRow(ctx, `SELECT COALESCE(product_id,'00000000-0000-0000-0000-000000000000')
			FROM owner_requirement_versions WHERE requirement_id=$1 AND version=$2`,
			requirementID, *confirmed).Scan(&oldProductID); err != nil {
			return nil, err
		}
	}
	var interestID uuid.UUID
	var interestVersion int64
	if err = tx.QueryRow(ctx, `INSERT INTO interests(id,user_id,product_id,sell_enabled,buy_enabled,
		max_price_amount,price_basis,min_quantity,preferred_city,required_attributes)
		VALUES($1,$2,$3,false,true,$4,$5,$6,$7,$8)
		ON CONFLICT (user_id,product_id) DO UPDATE SET buy_enabled=true,
		  max_price_amount=EXCLUDED.max_price_amount,price_basis=EXCLUDED.price_basis,
		  min_quantity=EXCLUDED.min_quantity,
		  preferred_city=EXCLUDED.preferred_city,required_attributes=EXCLUDED.required_attributes,
		  version=interests.version+1,updated_at=NOW()
		RETURNING id,version`, uuid.New(), ownerID, *v.ProductID, v.MaxPriceAmount, priceBasis, v.Quantity, v.Location, required).
		Scan(&interestID, &interestVersion); err != nil {
		return nil, fmt.Errorf("activate requirement interest: %w", err)
	}
	// Supersede the prior confirmation before claiming the unique confirmed slot.
	if _, err = tx.Exec(ctx, `UPDATE owner_requirement_versions SET status='superseded'
		WHERE requirement_id=$1 AND status='confirmed' AND version<>$2`, requirementID, version); err != nil {
		return nil, err
	}
	if _, err = tx.Exec(ctx, `UPDATE owner_requirement_versions SET status='confirmed',confirmed_at=NOW(),
		activated_interest_id=$3,activated_interest_version=$4 WHERE requirement_id=$1 AND version=$2`,
		requirementID, version, interestID, interestVersion); err != nil {
		return nil, err
	}
	if _, err = tx.Exec(ctx, `UPDATE owner_requirements SET status='confirmed',confirmed_version=$2,updated_at=NOW() WHERE id=$1`, requirementID, version); err != nil {
		return nil, err
	}
	// A changed requirement invalidates every derived effect. The confirmation
	// itself is the new authority; old approvals cannot survive it.
	if _, err = tx.Exec(ctx, `DELETE FROM offer_match_results WHERE user_id=$1 AND product_id=$2`, ownerID, *v.ProductID); err != nil {
		return nil, err
	}
	if _, err = tx.Exec(ctx, `UPDATE action_approvals SET status='revoked',revoked_at=NOW()
		WHERE revoked_at IS NULL AND status IN ('pending','approved','used')
		  AND (requirement_id=$1 OR conversation_id IN
		       (SELECT id FROM conversations WHERE owner_id=$2 AND product_id=$3))`,
		requirementID, ownerID, *v.ProductID); err != nil {
		return nil, err
	}
	if _, err = tx.Exec(ctx, `UPDATE outbound_messages SET status='cancelled',cancel_reason='owner_requirement_changed',claimed_at=NULL,
		last_error='Buyer requirement changed'
		WHERE (status IN ('queued','failed') OR (status='sending' AND send_started_at IS NULL)) AND conversation_id IN
		(SELECT id FROM conversations WHERE owner_id=$1 AND product_id=$2)`, ownerID, *v.ProductID); err != nil {
		return nil, err
	}
	if _, err = tx.Exec(ctx, `UPDATE conversations SET state='AWAITING_APPROVAL',approved_at=NULL,
		approved_by_user_id=NULL,approval_offer_revision_at=NULL,approval_source_message_id=NULL,
		approval_source_item_key=NULL,approval_interest_version=NULL,approval_expires_at=NULL,
		approval_price_amount=NULL,
		approval_price_currency=NULL,approval_price_basis=NULL,approval_pack_size=NULL,
		approval_quantity=NULL,approval_action_id=NULL,approval_action_digest='',
		approval_requirement_id=NULL,approval_requirement_version=NULL,
		draft_key=COALESCE(draft_key,origin_key),version=version+1,updated_at=NOW()
		WHERE owner_id=$1 AND product_id=$2 AND invalidated_at IS NULL AND state NOT IN ('COMPLETED','DECLINED','OPTED_OUT','CLOSED','CANCELLED','PAUSED')`,
		ownerID, *v.ProductID); err != nil {
		return nil, err
	}
	if oldProductID != uuid.Nil && oldProductID != *v.ProductID {
		preserved, err := hasOtherConfirmedRequirementForProductTx(ctx, tx, ownerID, requirementID, oldProductID)
		if err != nil {
			return nil, err
		}
		if err = retireRequirementProductTx(ctx, tx, ownerID, requirementID, oldProductID,
			"owner_requirement_product_changed", !preserved); err != nil {
			return nil, err
		}
		if preserved {
			if err = reactivateOtherRequirementProductTx(ctx, tx, ownerID, requirementID, oldProductID); err != nil {
				return nil, err
			}
		}
	}
	if _, err = tx.Exec(ctx, `INSERT INTO audit_logs(actor_id,action,entity_type,entity_id,payload)
		VALUES($1,'requirement.confirmed','owner_requirement',$2,$3)`, ownerID.String(), requirementID.String(),
		map[string]any{"version": version, "digest": v.Digest, "product_id": v.ProductID,
			"interest_id": interestID, "interest_version": interestVersion}); err != nil {
		return nil, err
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}
	return r.Get(ctx, ownerID, requirementID)
}

func (r *OwnerRequestRepo) Abandon(ctx context.Context, ownerID, requirementID uuid.UUID) error {
	// Abandonment revokes every effect derived from the requirement, including
	// prompts a transport may already be sending.
	releaseBoundary, err := r.db.SendBoundaryLock(ctx, true)
	if err != nil {
		return fmt.Errorf("acquire send boundary: %w", err)
	}
	defer releaseBoundary.Release()
	tx, err := r.db.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err = requireActiveBuyerTx(ctx, tx, ownerID); err != nil {
		return err
	}
	var confirmed *int
	var status string
	if err = tx.QueryRow(ctx, `SELECT confirmed_version,status FROM owner_requirements
		WHERE id=$1 AND owner_id=$2 FOR UPDATE`, requirementID, ownerID).Scan(&confirmed, &status); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrRequirementNotFound
		}
		return err
	}
	if status == domain.RequirementStatusAbandoned {
		return tx.Commit(ctx)
	}
	productID := uuid.Nil
	if confirmed != nil {
		_ = tx.QueryRow(ctx, `SELECT COALESCE(product_id,'00000000-0000-0000-0000-000000000000')
			FROM owner_requirement_versions WHERE requirement_id=$1 AND version=$2`, requirementID, *confirmed).Scan(&productID)
	}
	if _, err = tx.Exec(ctx, `UPDATE owner_requirements SET status='abandoned',updated_at=NOW() WHERE id=$1`, requirementID); err != nil {
		return err
	}
	if confirmed != nil {
		if _, err = tx.Exec(ctx, `UPDATE owner_requirement_versions SET status='superseded' WHERE requirement_id=$1 AND status='confirmed'`, requirementID); err != nil {
			return err
		}
		if productID != uuid.Nil {
			preserved, err := hasOtherConfirmedRequirementForProductTx(ctx, tx, ownerID, requirementID, productID)
			if err != nil {
				return err
			}
			if err = retireRequirementProductTx(ctx, tx, ownerID, requirementID, productID,
				"owner_requirement_abandoned", !preserved); err != nil {
				return err
			}
		}
	}
	return tx.Commit(ctx)
}

func (r *OwnerRequestRepo) Get(ctx context.Context, ownerID, requirementID uuid.UUID) (*domain.OwnerRequirement, error) {
	var req domain.OwnerRequirement
	var confirmed *int
	if err := r.db.Pool.QueryRow(ctx, `SELECT r.id,r.owner_id,r.status,r.current_version,r.confirmed_version,r.created_at,r.updated_at
		FROM owner_requirements r
		JOIN users u ON u.id=r.owner_id AND u.active=true AND u.role='buyer'
		WHERE r.id=$1 AND r.owner_id=$2`, requirementID, ownerID).
		Scan(&req.ID, &req.OwnerID, &req.Status, &req.CurrentVersion, &confirmed, &req.CreatedAt, &req.UpdatedAt); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrRequirementNotFound
		}
		return nil, err
	}
	req.ConfirmedVersion = confirmed
	current, err := r.scanVersion(ctx, requirementID, req.CurrentVersion)
	if err != nil {
		return nil, err
	}
	req.Current = current
	return &req, nil
}

func (r *OwnerRequestRepo) List(ctx context.Context, ownerID uuid.UUID) ([]domain.OwnerRequirement, error) {
	rows, err := r.db.Pool.Query(ctx, `SELECT r.id,r.owner_id,r.status,r.current_version,r.confirmed_version,r.created_at,r.updated_at
		FROM owner_requirements r
		JOIN users u ON u.id=r.owner_id AND u.active=true AND u.role='buyer'
		WHERE r.owner_id=$1 ORDER BY r.updated_at DESC,r.id`, ownerID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var list []domain.OwnerRequirement
	for rows.Next() {
		var req domain.OwnerRequirement
		var confirmed *int
		if err := rows.Scan(&req.ID, &req.OwnerID, &req.Status, &req.CurrentVersion, &confirmed, &req.CreatedAt, &req.UpdatedAt); err != nil {
			return nil, err
		}
		req.ConfirmedVersion = confirmed
		req.Current, _ = r.scanVersion(ctx, req.ID, req.CurrentVersion)
		list = append(list, req)
	}
	return list, rows.Err()
}

func (r *OwnerRequestRepo) scanVersion(ctx context.Context, requirementID uuid.UUID, version int) (*domain.OwnerRequirementVersion, error) {
	var v domain.OwnerRequirementVersion
	var candidatesRaw, requiredRaw, clarificationsRaw []byte
	var currency string
	if err := r.db.Pool.QueryRow(ctx, `SELECT requirement_id,version,raw_text,product_id,product_candidates,
		quantity,unit,location,deadline,max_price_amount,max_price_currency,price_basis,required_attributes,
		clarifications,digest,status,activated_interest_id,activated_interest_version,created_at,confirmed_at
		FROM owner_requirement_versions WHERE requirement_id=$1 AND version=$2`, requirementID, version).
		Scan(&v.RequirementID, &v.Version, &v.RawText, &v.ProductID, &candidatesRaw, &v.Quantity,
			&v.Unit, &v.Location, &v.Deadline, &v.MaxPriceAmount, &currency, &v.PriceBasis, &requiredRaw,
			&clarificationsRaw, &v.Digest, &v.Status, &v.ActivatedInterestID,
			&v.ActivatedInterestVersion, &v.CreatedAt, &v.ConfirmedAt); err != nil {
		return nil, err
	}
	v.MaxPriceCurrency = domain.Currency(currency)
	_ = json.Unmarshal(candidatesRaw, &v.ProductCandidates)
	_ = json.Unmarshal(requiredRaw, &v.RequiredAttributes)
	_ = json.Unmarshal(clarificationsRaw, &v.Clarifications)
	return &v, nil
}

// Inbox lists the owner's shortlist notifications, newest first.
func (r *OwnerRequestRepo) Inbox(ctx context.Context, ownerID uuid.UUID, limit int) ([]map[string]any, error) {
	if limit <= 0 || limit > 100 {
		limit = 20
	}
	rows, err := r.db.Pool.Query(ctx, `SELECT i.id,i.kind,i.subject,i.body,i.requirement_id,i.read_at,i.created_at
		FROM owner_inbox i
		JOIN users u ON u.id=i.owner_id AND u.active=true AND u.role='buyer'
		WHERE i.owner_id=$1 ORDER BY i.created_at DESC,i.id LIMIT $2`, ownerID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var list []map[string]any
	for rows.Next() {
		var id, kind, subject, body string
		var requirement *uuid.UUID
		var readAt *time.Time
		var createdAt time.Time
		if err := rows.Scan(&id, &kind, &subject, &body, &requirement, &readAt, &createdAt); err != nil {
			return nil, err
		}
		list = append(list, map[string]any{"id": id, "kind": kind, "subject": subject, "body": body,
			"requirement_id": requirement, "read_at": readAt, "created_at": createdAt})
	}
	return list, rows.Err()
}

// MarkInboxRead records the owner's first read timestamp for one notification.
// The owner ID comes from the authenticated session, never the request body.
// A notification owned by another buyer is indistinguishable from a missing one.
func (r *OwnerRequestRepo) MarkInboxRead(ctx context.Context, ownerID, inboxID uuid.UUID) (map[string]any, error) {
	tx, err := r.db.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	if err = requireActiveBuyerTx(ctx, tx, ownerID); err != nil {
		return nil, err
	}
	var id uuid.UUID
	var kind, subject, body string
	var requirement *uuid.UUID
	var readAt time.Time
	var createdAt time.Time
	if err = tx.QueryRow(ctx, `UPDATE owner_inbox SET read_at=COALESCE(read_at,NOW())
		WHERE id=$1 AND owner_id=$2
		RETURNING id,kind,subject,body,requirement_id,read_at,created_at`,
		inboxID, ownerID).Scan(&id, &kind, &subject, &body, &requirement, &readAt, &createdAt); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrInboxNotFound
		}
		return nil, err
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}
	return map[string]any{"id": id, "kind": kind, "subject": subject, "body": body,
		"requirement_id": requirement, "read_at": readAt, "created_at": createdAt}, nil
}
