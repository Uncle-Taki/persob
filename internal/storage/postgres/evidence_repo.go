package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/perso/perso-mind/internal/domain"
)

// EvidenceRepo stores seller statements as scoped claims. Nothing here updates
// an offer column or price observation: a private quote is not shared catalog
// data and becomes "verified" only through ReviewClaim.
type EvidenceRepo struct {
	db *DB
}

// ErrClaimReviewVersionInvalid is returned when a review omits the required
// positive evidence version. Reviews must explicitly identify the version the
// owner inspected so a stale review cannot silently approve newer evidence.
var ErrClaimReviewVersionInvalid = errors.New("claim review version must be positive")

// ClaimReviewVersionConflictError is returned when the reviewed claim changed
// after the owner fetched it. The caller must refresh evidence before review.
type ClaimReviewVersionConflictError struct {
	Expected int64
	Current  int64
}

func (e *ClaimReviewVersionConflictError) Error() string {
	return fmt.Sprintf("claim evidence changed; refresh before review (expected version %d, current %d)", e.Expected, e.Current)
}

var allowedClaimFields = map[string]bool{
	"availability": true, "price": true, "quantity": true, "pack_size": true,
	"condition": true, "location": true, "other": true,
}

func NewEvidenceRepo(db *DB) *EvidenceRepo {
	return &EvidenceRepo{db: db}
}

func insertSellerClaimTx(ctx context.Context, tx pgx.Tx, claim *domain.SellerClaim, listingRevision *time.Time) error {
	if claim.ID == uuid.Nil {
		claim.ID = uuid.New()
	}
	if claim.Provenance == "" {
		claim.Provenance = "seller_message"
	}
	if claim.ExpiresAt == nil {
		expiry := time.Now().UTC().Add(30 * 24 * time.Hour)
		claim.ExpiresAt = &expiry
	}
	if claim.EvidenceMessageID != "" {
		var existing domain.SellerClaim
		err := tx.QueryRow(ctx, `SELECT id,status,conflict,version,created_at FROM seller_claims
			WHERE conversation_id=$1 AND field=$2 AND evidence_message_id=$3`,
			claim.ConversationID, claim.Field, claim.EvidenceMessageID).
			Scan(&existing.ID, &existing.Status, &existing.Conflict, &existing.Version, &existing.CreatedAt)
		if err == nil {
			claim.ID, claim.Status, claim.Conflict, claim.Version, claim.CreatedAt = existing.ID, existing.Status, existing.Conflict, existing.Version, existing.CreatedAt
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
	}
	conflict := false
	var revisionArg any
	if listingRevision != nil {
		revisionArg = *listingRevision
	}
	rows, err := tx.Query(ctx, `SELECT id FROM seller_claims
		WHERE conversation_id=$1 AND field=$2 AND value_text<>$3
		  AND status IN ('pending','approved') AND (expires_at IS NULL OR expires_at>NOW())
		  AND (listing_revision IS NULL OR listing_revision IS NOT DISTINCT FROM $4)
		FOR UPDATE`, claim.ConversationID, claim.Field, claim.ValueText, revisionArg)
	if err != nil {
		return err
	}
	var conflicting []uuid.UUID
	for rows.Next() {
		var id uuid.UUID
		if err = rows.Scan(&id); err != nil {
			rows.Close()
			return err
		}
		conflicting = append(conflicting, id)
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return err
	}
	if len(conflicting) > 0 {
		conflict = true
		// Conflicting evidence invalidates prior verification and bumps the
		// claim version so a stale review cannot resolve the new conflict.
		if _, err = tx.Exec(ctx, `UPDATE seller_claims
			SET conflict=true,status=CASE WHEN status='approved' THEN 'pending' ELSE status END,
			    version=version+1,updated_at=NOW()
			WHERE id=ANY($1::uuid[])`, conflicting); err != nil {
			return err
		}
	}
	claim.Conflict = conflict
	claim.Status = domain.ClaimStatusPending
	claim.ListingRevision = listingRevision
	claim.Version = 1
	err = tx.QueryRow(ctx, `INSERT INTO seller_claims(id,conversation_id,owner_id,offer_id,seller_id,
		telegram_account_id,source_message_id,field,value_text,value_amount,currency,provenance,
		evidence_message_id,status,conflict,expires_at,listing_revision,version,updated_at)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,'pending',$14,$15,$16,1,NOW())
		ON CONFLICT DO NOTHING
		RETURNING created_at`, claim.ID, claim.ConversationID, claim.OwnerID, claim.OfferID, claim.SellerID,
		claim.TelegramAccountID, claim.SourceMessageID, claim.Field, claim.ValueText, claim.ValueAmount,
		claim.Currency, claim.Provenance, claim.EvidenceMessageID, claim.Conflict, claim.ExpiresAt, listingRevision).
		Scan(&claim.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		if err = tx.QueryRow(ctx, `SELECT id,status,conflict,version,created_at FROM seller_claims
			WHERE conversation_id=$1 AND field=$2 AND evidence_message_id=$3`,
			claim.ConversationID, claim.Field, claim.EvidenceMessageID).
			Scan(&claim.ID, &claim.Status, &claim.Conflict, &claim.Version, &claim.CreatedAt); err != nil {
			return err
		}
		return nil
	}
	return err
}

func (r *EvidenceRepo) CreateClaim(ctx context.Context, claim *domain.SellerClaim) error {
	if claim.ID == uuid.Nil {
		claim.ID = uuid.New()
	}
	if claim.ConversationID == uuid.Nil || claim.OwnerID == uuid.Nil || claim.OfferID == uuid.Nil {
		return fmt.Errorf("claim scope is required")
	}
	if claim.Provenance == "" {
		claim.Provenance = "seller_message"
	}
	if claim.Field == "" || claim.ValueText == "" {
		return fmt.Errorf("claim field and value are required")
	}
	if !allowedClaimFields[claim.Field] {
		return fmt.Errorf("unsupported claim field %q", claim.Field)
	}
	tx, err := r.db.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err = requireActiveBuyerTx(ctx, tx, claim.OwnerID); err != nil {
		return err
	}
	var offerID uuid.UUID
	var sellerID, accountID int64
	if err = tx.QueryRow(ctx, `SELECT c.offer_id,c.seller_id,COALESCE(c.approval_telegram_account_id,0)
		FROM conversations c
		JOIN users u ON u.id=c.owner_id AND u.active=true AND u.role='buyer'
		JOIN offers o ON o.id=c.offer_id AND o.seller_id=c.seller_id
		JOIN telegram_sources ts ON ts.workspace_id=o.workspace_id AND ts.id=o.source_id
		JOIN source_assignments sa ON sa.workspace_id=o.workspace_id AND sa.source_id=o.source_id AND sa.buyer_id=c.owner_id
		WHERE c.id=$1 AND c.owner_id=$2
		  AND ts.is_active=true AND ts.deleted_at IS NULL AND ts.ingestion_status='active'
		FOR UPDATE OF c`, claim.ConversationID, claim.OwnerID).
		Scan(&offerID, &sellerID, &accountID); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("conversation not found or unauthorized")
		}
		return err
	}
	if offerID != claim.OfferID || sellerID != claim.SellerID {
		return fmt.Errorf("claim provenance does not match the conversation")
	}
	var listingMessageID string
	var listingRevision time.Time
	if err = tx.QueryRow(ctx, `SELECT source_message_id,source_revision_at FROM offers WHERE id=$1`, offerID).
		Scan(&listingMessageID, &listingRevision); err != nil {
		return fmt.Errorf("claim offer not found: %w", err)
	}
	if claim.Provenance == "seller_message" && claim.SourceMessageID == "" {
		return fmt.Errorf("seller evidence must name its source message")
	}
	if claim.SourceMessageID != "" && claim.SourceMessageID != listingMessageID {
		return fmt.Errorf("claim source message does not match the offer provenance")
	}
	if claim.TelegramAccountID == 0 {
		claim.TelegramAccountID = accountID
	}
	if err = insertSellerClaimTx(ctx, tx, claim, &listingRevision); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (r *EvidenceRepo) ListClaims(ctx context.Context, ownerID, conversationID uuid.UUID) ([]domain.SellerClaim, error) {
	rows, err := r.db.Pool.Query(ctx, `SELECT c.id,c.conversation_id,c.owner_id,c.offer_id,c.seller_id,
		c.telegram_account_id,c.source_message_id,c.field,c.value_text,c.value_amount,c.currency,c.provenance,
		c.evidence_message_id,c.status,c.conflict,c.expires_at,c.reviewed_by,c.reviewed_at,c.review_note,
		c.listing_revision,c.version,c.created_at,
		CASE WHEN c.listing_revision IS NOT NULL AND c.listing_revision<>o.source_revision_at THEN true ELSE false END,
		CASE WHEN c.expires_at IS NOT NULL AND c.expires_at<=NOW() THEN true ELSE false END
		FROM seller_claims c
		JOIN users u ON u.id=c.owner_id AND u.active=true AND u.role='buyer'
		JOIN conversations conv ON conv.id=c.conversation_id AND conv.owner_id=c.owner_id
		  AND conv.offer_id=c.offer_id AND conv.seller_id=c.seller_id
		JOIN offers o ON o.id=conv.offer_id AND o.seller_id=conv.seller_id
		JOIN telegram_sources ts ON ts.workspace_id=o.workspace_id AND ts.id=o.source_id
		JOIN source_assignments sa ON sa.workspace_id=o.workspace_id AND sa.source_id=o.source_id AND sa.buyer_id=c.owner_id
		WHERE c.owner_id=$1 AND c.conversation_id=$2
		  AND ts.is_active=true AND ts.deleted_at IS NULL AND ts.ingestion_status='active'
		ORDER BY c.created_at DESC,c.id`, ownerID, conversationID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var list []domain.SellerClaim
	for rows.Next() {
		var claim domain.SellerClaim
		if err := rows.Scan(&claim.ID, &claim.ConversationID, &claim.OwnerID, &claim.OfferID,
			&claim.SellerID, &claim.TelegramAccountID, &claim.SourceMessageID, &claim.Field,
			&claim.ValueText, &claim.ValueAmount, &claim.Currency, &claim.Provenance,
			&claim.EvidenceMessageID, &claim.Status, &claim.Conflict, &claim.ExpiresAt,
			&claim.ReviewedBy, &claim.ReviewedAt, &claim.ReviewNote, &claim.ListingRevision,
			&claim.Version, &claim.CreatedAt, &claim.Stale, &claim.Expired); err != nil {
			return nil, err
		}
		list = append(list, claim)
	}
	return list, rows.Err()
}

// ReviewClaimVersion is the only path to a verified value. It requires the
// explicit positive version the owner inspected and rejects a review submitted
// against a stale version, including a claim demoted by conflicting evidence.
// Approval supersedes other live claims for the same field, which explicitly
// resolves a conflict.
func (r *EvidenceRepo) ReviewClaimVersion(ctx context.Context, ownerID, claimID uuid.UUID, expectedVersion int64, approve bool, note string) (*domain.SellerClaim, error) {
	if expectedVersion <= 0 {
		return nil, ErrClaimReviewVersionInvalid
	}
	tx, err := r.db.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	if err = requireActiveBuyerTx(ctx, tx, ownerID); err != nil {
		return nil, err
	}
	// Creation locks conversation then claim rows; reviews take the same order so
	// concurrent evidence and review cannot deadlock or resolve a stale revision.
	var scopedConversation uuid.UUID
	if err = tx.QueryRow(ctx, `SELECT conversation_id FROM seller_claims WHERE id=$1 AND owner_id=$2`,
		claimID, ownerID).Scan(&scopedConversation); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("claim not found or unauthorized")
		}
		return nil, err
	}
	if _, err = tx.Exec(ctx, `SELECT 1 FROM conversations WHERE id=$1 FOR UPDATE`, scopedConversation); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("claim not found or unauthorized")
		}
		return nil, err
	}
	var claim domain.SellerClaim
	if err = tx.QueryRow(ctx, `SELECT id,conversation_id,owner_id,offer_id,seller_id,
		telegram_account_id,source_message_id,field,value_text,value_amount,currency,provenance,
		evidence_message_id,status,conflict,expires_at,listing_revision,version,created_at
		FROM seller_claims WHERE id=$1 AND owner_id=$2 FOR UPDATE`, claimID, ownerID).
		Scan(&claim.ID, &claim.ConversationID, &claim.OwnerID, &claim.OfferID, &claim.SellerID,
			&claim.TelegramAccountID, &claim.SourceMessageID, &claim.Field, &claim.ValueText,
			&claim.ValueAmount, &claim.Currency, &claim.Provenance, &claim.EvidenceMessageID,
			&claim.Status, &claim.Conflict, &claim.ExpiresAt, &claim.ListingRevision,
			&claim.Version, &claim.CreatedAt); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("claim not found or unauthorized")
		}
		return nil, err
	}
	if claim.Version != expectedVersion {
		return nil, &ClaimReviewVersionConflictError{Expected: expectedVersion, Current: claim.Version}
	}
	if claim.Status != domain.ClaimStatusPending {
		return nil, fmt.Errorf("claim is not pending review")
	}
	var live bool
	if err = tx.QueryRow(ctx, `SELECT EXISTS(
		SELECT 1 FROM conversations c
		JOIN users u ON u.id=c.owner_id AND u.active=true AND u.role='buyer'
		JOIN offers o ON o.id=c.offer_id AND o.seller_id=c.seller_id AND o.id=$2
		JOIN telegram_sources ts ON ts.workspace_id=o.workspace_id AND ts.id=o.source_id
		JOIN source_assignments sa ON sa.workspace_id=o.workspace_id AND sa.source_id=o.source_id AND sa.buyer_id=c.owner_id
		WHERE c.id=$1 AND c.owner_id=$3 AND c.seller_id=$4
		  AND ts.is_active=true AND ts.deleted_at IS NULL AND ts.ingestion_status='active'
	)`, claim.ConversationID, claim.OfferID, ownerID, claim.SellerID).Scan(&live); err != nil {
		return nil, err
	}
	if !live {
		return nil, ErrBuyerNotActive
	}
	var currentRevision time.Time
	if err = tx.QueryRow(ctx, `SELECT source_revision_at FROM offers WHERE id=$1`, claim.OfferID).Scan(&currentRevision); err != nil {
		return nil, err
	}
	if claim.ListingRevision != nil && !claim.ListingRevision.Equal(currentRevision) {
		return nil, fmt.Errorf("claim evidence is stale for the current listing revision")
	}
	if approve {
		if claim.ExpiresAt != nil && !claim.ExpiresAt.After(time.Now()) {
			return nil, fmt.Errorf("claim evidence has expired")
		}
		if _, err = tx.Exec(ctx, `UPDATE seller_claims SET status='superseded',version=version+1,updated_at=NOW()
			WHERE conversation_id=$1 AND field=$2 AND id<>$3 AND status IN ('pending','approved')
			  AND (listing_revision IS NULL OR listing_revision IS NOT DISTINCT FROM $4)`,
			claim.ConversationID, claim.Field, claim.ID, currentRevision); err != nil {
			return nil, err
		}
	}
	status := domain.ClaimStatusRejected
	if approve {
		status = domain.ClaimStatusApproved
	}
	if _, err = tx.Exec(ctx, `UPDATE seller_claims SET status=$3,conflict=false,reviewed_by=$4,
		reviewed_at=NOW(),review_note=$5,version=version+1,updated_at=NOW() WHERE id=$1 AND owner_id=$2`,
		claim.ID, ownerID, status, ownerID, note); err != nil {
		return nil, err
	}
	if _, err = tx.Exec(ctx, `INSERT INTO audit_logs(actor_id,action,entity_type,entity_id,payload)
		VALUES($1,'seller_claim.reviewed','seller_claim',$2,$3)`, ownerID.String(), claim.ID.String(),
		map[string]any{"conversation_id": claim.ConversationID, "field": claim.Field,
			"status": status, "conflict": claim.Conflict, "version": claim.Version + 1}); err != nil {
		return nil, err
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}
	claim.Status = status
	claim.Conflict = false
	claim.ReviewNote = note
	claim.Version++
	now := time.Now().UTC()
	claim.ReviewedAt = &now
	claim.ReviewedBy = &ownerID
	return &claim, nil
}

// VerifiedValue returns the single approved, unexpired value for one scoped
// field. No reviewer approval means no verified label.
func (r *EvidenceRepo) VerifiedValue(ctx context.Context, ownerID, conversationID uuid.UUID, field string) (string, bool, error) {
	var value string
	err := r.db.Pool.QueryRow(ctx, `SELECT c.value_text FROM seller_claims c
		JOIN users u ON u.id=c.owner_id AND u.active=true AND u.role='buyer'
		JOIN offers o ON o.id=c.offer_id
		WHERE c.owner_id=$1 AND c.conversation_id=$2 AND c.field=$3 AND c.status='approved'
		  AND NOT c.conflict
		  AND (c.expires_at IS NULL OR c.expires_at>NOW())
		ORDER BY c.reviewed_at DESC,c.id LIMIT 1`, ownerID, conversationID, field).Scan(&value)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", false, nil
	}
	return value, err == nil, err
}
