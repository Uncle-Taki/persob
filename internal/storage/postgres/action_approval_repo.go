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
)

var (
	ErrApprovalNotFound    = errors.New("approval not found or unauthorized")
	ErrApprovalBound       = errors.New("bound approvals are consumed atomically by their exact action")
	ErrApprovalNotBound    = errors.New("approval has no server-derived binding")
	ErrApprovalRequirement = errors.New("confirmed buyer requirement is required")
	ErrApprovalUsed        = errors.New("approval was already used")
	ErrApprovalExpired     = errors.New("approval has expired")
	ErrApprovalDigest      = errors.New("approved bytes changed")
	ErrApprovalHalted      = errors.New("outreach is halted")
	ErrApprovalNotReady    = errors.New("approval is not in an approved state")
)

var allowedApprovalActions = map[string]bool{
	"contact": true, "counter": true, "disclosure": true, "outcome": true, "availability": true,
	"purchase_commitment": true, "commitment": true,
}

// BoundCounterInput is the server-side input for one nonbinding counteroffer
// approval. The caller cannot supply a digest or arbitrary binding fields.
type BoundCounterInput struct {
	OwnerID        uuid.UUID
	ConversationID uuid.UUID
	QuoteID        uuid.UUID
	Amount         int64
	Currency       domain.Currency
	Basis          string
	PackSize       *int
	Quantity       *int
	ExpiresAt      time.Time
	ClientDigest   string
}

// BoundActionInput describes one individually authorized action such as a
// protected disclosure, availability question, outcome recording or purchasing
// commitment. Terms, revisions, recipient and digest are always derived by the
// server.
type BoundActionInput struct {
	OwnerID        uuid.UUID
	ActionType     string
	Purpose        string
	ConversationID uuid.UUID
	Content        string
	Outcome        string
	Notes          string
	ExpiresAt      time.Time
	ClientDigest   string
}

type boundConversationSnapshot struct {
	ownerID            uuid.UUID
	sellerID           int64
	accountID          int64
	offerID            uuid.UUID
	productID          *uuid.UUID
	workspaceID        uuid.UUID
	listingRevision    time.Time
	requirementID      *uuid.UUID
	requirementVersion *int
}

func loadBoundConversationSnapshotTx(ctx context.Context, tx pgx.Tx, ownerID, conversationID uuid.UUID) (*boundConversationSnapshot, error) {
	var s boundConversationSnapshot
	err := tx.QueryRow(ctx, `SELECT c.owner_id,c.seller_id,COALESCE(c.approval_telegram_account_id,0),
		o.id,COALESCE(c.product_id,o.product_id),o.workspace_id,o.source_revision_at,
		(SELECT rv.requirement_id FROM owner_requirement_versions rv
		 WHERE rv.activated_interest_id=c.interest_id AND rv.status='confirmed'
		 ORDER BY rv.confirmed_at DESC LIMIT 1),
		(SELECT rv.version FROM owner_requirement_versions rv
		 WHERE rv.activated_interest_id=c.interest_id AND rv.status='confirmed'
		 ORDER BY rv.confirmed_at DESC LIMIT 1)
		FROM conversations c
		JOIN users u ON u.id=c.owner_id AND u.active=true AND u.role='buyer'
		JOIN interests i ON i.id=c.interest_id AND i.user_id=c.owner_id AND i.buy_enabled=true
		JOIN offers o ON o.id=c.offer_id AND o.seller_id=c.seller_id
		JOIN telegram_sources ts ON ts.id=o.source_id AND ts.workspace_id=o.workspace_id
		JOIN source_assignments sa ON sa.workspace_id=o.workspace_id AND sa.source_id=o.source_id AND sa.buyer_id=c.owner_id
		WHERE c.id=$1 AND c.owner_id=$2
		  AND c.invalidated_at IS NULL
		  AND c.state NOT IN ('COMPLETED','DECLINED','OPTED_OUT','CLOSED','CANCELLED')
		  AND NOT EXISTS(SELECT 1 FROM conversation_outcomes co WHERE co.conversation_id=c.id)
		  AND ts.is_active=true AND ts.deleted_at IS NULL AND ts.ingestion_status='active'
		  AND o.listing_status='active' AND (o.expiration_date IS NULL OR o.expiration_date>NOW())
		  AND (o.listing_expires_at IS NULL OR o.listing_expires_at>NOW())
		  AND EXISTS(SELECT 1 FROM source_permissions p WHERE p.source_id=o.source_id AND p.purpose='contact'
		             AND p.revoked_at IS NULL AND p.expires_at>NOW() AND btrim(p.contact_basis)<>'')
		FOR UPDATE OF c`, conversationID, ownerID).Scan(&s.ownerID, &s.sellerID, &s.accountID,
		&s.offerID, &s.productID, &s.workspaceID, &s.listingRevision, &s.requirementID, &s.requirementVersion)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrBuyerNotActive
	}
	if err != nil {
		return nil, err
	}
	if s.accountID <= 0 || s.sellerID <= 0 {
		return nil, ErrApprovalNotBound
	}
	if s.requirementID == nil || s.requirementVersion == nil {
		return nil, ErrApprovalRequirement
	}
	return &s, nil
}

func (s *boundConversationSnapshot) binding(actionType, purpose string, actionID uuid.UUID, expires time.Time,
	quoteID *uuid.UUID, quoteVersion int, terms json.RawMessage, content string) (string, error) {
	conversationID := uuid.Nil
	// ConversationID is filled by callers through conversationPointer below.
	_ = conversationID
	return "", nil
}

func insertBoundApprovalTx(ctx context.Context, tx pgx.Tx, approval *domain.ActionApproval) error {
	_, err := tx.Exec(ctx, `INSERT INTO action_approvals(id,owner_id,workspace_id,action_type,action_purpose,
		conversation_id,telegram_account_id,peer_id,requirement_id,requirement_version,offer_id,listing_revision,
		quote_id,quote_version,action_identity,binding_version,action_digest,terms,status,expires_at)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,1,$16,$17,'pending',$18)`,
		approval.ID, approval.OwnerID, approval.WorkspaceID, approval.ActionType, approval.ActionPurpose,
		approval.ConversationID, approval.TelegramAccountID, approval.PeerID,
		approval.RequirementID, approval.RequirementVersion, approval.OfferID, approval.ListingRevision,
		approval.QuoteID, approval.QuoteVersion, approval.ActionIdentity, approval.ActionDigest,
		approval.Terms, approval.ExpiresAt)
	return err
}

// CreateBoundCounterRequest derives every binding field for one nonbinding
// counteroffer approval. A client-supplied digest is accepted only as an
// assertion; any mismatch rejects the request without creating a row.
func (r *ActionApprovalRepo) CreateBoundCounterRequest(ctx context.Context, in BoundCounterInput) (*domain.ActionApproval, error) {
	if in.OwnerID == uuid.Nil || in.ConversationID == uuid.Nil || in.QuoteID == uuid.Nil || in.Amount <= 0 {
		return nil, fmt.Errorf("counter approval requires owner, conversation, quote and positive amount")
	}
	if in.Currency != domain.CurrencyToman && in.Currency != domain.CurrencyRial {
		return nil, fmt.Errorf("counter approval requires an explicit toman or rial currency")
	}
	basis, berr := normalizeQuoteBasis(in.Basis)
	if berr != nil {
		return nil, berr
	}
	in.Basis = basis
	if err := validateQuoteTerms(in.Basis, in.PackSize, in.Quantity); err != nil {
		return nil, err
	}
	if in.ExpiresAt.IsZero() {
		in.ExpiresAt = time.Now().UTC().Add(24 * time.Hour)
	}
	if !in.ExpiresAt.After(time.Now()) {
		return nil, fmt.Errorf("approval expiry must be in the future")
	}
	tx, err := r.db.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	if err = requireActiveBuyerTx(ctx, tx, in.OwnerID); err != nil {
		return nil, err
	}
	snap, err := loadBoundConversationSnapshotTx(ctx, tx, in.OwnerID, in.ConversationID)
	if err != nil {
		return nil, err
	}
	var quoteID uuid.UUID
	var quoteVersion, round, maxRounds int
	var quoteStatus, direction, quoteBasis string
	var quoteExpiresAt *time.Time
	var quotePack, quoteQuantity *int
	if err = tx.QueryRow(ctx, `SELECT id,version,round,max_rounds,direction,status,price_basis,
		pack_size,quantity,expires_at FROM seller_quotes
		WHERE id=$1 AND conversation_id=$2 AND owner_id=$3 FOR UPDATE`,
		in.QuoteID, in.ConversationID, in.OwnerID).Scan(&quoteID, &quoteVersion, &round, &maxRounds,
		&direction, &quoteStatus, &quoteBasis, &quotePack, &quoteQuantity, &quoteExpiresAt); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("quote not found or unauthorized")
		}
		return nil, err
	}
	if quoteExpiresAt != nil && !quoteExpiresAt.After(time.Now()) {
		return nil, fmt.Errorf("quote is expired")
	}
	if normalized, nerr := normalizeQuoteBasis(quoteBasis); nerr != nil || normalized != quoteBasis ||
		validateQuoteTerms(quoteBasis, quotePack, quoteQuantity) != nil {
		return nil, fmt.Errorf("quote terms are not comparable")
	}
	if in.Quantity == nil && quoteQuantity != nil {
		in.Quantity = quoteQuantity
	}
	var latest int
	if err = tx.QueryRow(ctx, `SELECT COALESCE(MAX(version),0) FROM seller_quotes WHERE conversation_id=$1`,
		in.ConversationID).Scan(&latest); err != nil {
		return nil, err
	}
	if quoteVersion != latest || direction != "seller" ||
		(quoteStatus != domain.QuoteStatusPending && quoteStatus != domain.QuoteStatusCountered) {
		return nil, fmt.Errorf("quote is no longer current")
	}
	nextRound := round + 1
	if nextRound > MaxNegotiationRounds || nextRound > maxRounds {
		return nil, fmt.Errorf("negotiation round limit reached")
	}
	if err = validateCounterConstraintsTx(ctx, tx, in.OwnerID, snap.productID, in.Amount, in.Currency,
		in.Basis, in.PackSize, in.Quantity); err != nil {
		return nil, err
	}
	approvalID := uuid.New()
	terms, err := buyerworkflow.CanonicalTerms(buyerworkflow.CounterTerms(quoteID, quoteVersion,
		in.Amount, string(in.Currency), in.Basis, in.PackSize, in.Quantity, nextRound))
	if err != nil {
		return nil, err
	}
	digest, err := buyerworkflow.ActionDigest(buyerworkflow.ActionBinding{
		ActionType: "counter", Purpose: "nonbinding_counteroffer", WorkspaceID: snap.workspaceID,
		OwnerID: in.OwnerID, ConversationID: &in.ConversationID, TelegramAccountID: snap.accountID,
		PeerID: snap.sellerID, RequirementID: snap.requirementID, RequirementVersion: snap.requirementVersion,
		OfferID: &snap.offerID, ListingRevision: &snap.listingRevision,
		QuoteID: &quoteID, QuoteVersion: quoteVersion, ActionIdentity: approvalID,
		ExpiresAt: in.ExpiresAt.UTC(), Terms: terms, Content: "",
	})
	if err != nil {
		return nil, err
	}
	if in.ClientDigest != "" && in.ClientDigest != digest {
		return nil, ErrApprovalDigest
	}
	approval := &domain.ActionApproval{
		ID: approvalID, OwnerID: in.OwnerID, WorkspaceID: snap.workspaceID,
		ActionType: "counter", ActionPurpose: "nonbinding_counteroffer",
		ConversationID: &in.ConversationID, TelegramAccountID: snap.accountID, PeerID: snap.sellerID,
		RequirementID: snap.requirementID, RequirementVersion: snap.requirementVersion,
		OfferID: &snap.offerID, ListingRevision: &snap.listingRevision,
		QuoteID: &quoteID, QuoteVersion: quoteVersion, ActionIdentity: approvalID, BindingVersion: 1,
		ActionDigest: digest, Terms: terms, Status: domain.ApprovalStatusPending, ExpiresAt: in.ExpiresAt.UTC(),
	}
	if err = insertBoundApprovalTx(ctx, tx, approval); err != nil {
		return nil, err
	}
	if err = auditApprovalTx(ctx, tx, in.OwnerID, "action_approval.requested", approval, ""); err != nil {
		return nil, err
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}
	return approval, nil
}

// CreateBoundActionRequest creates server-derived approval requests for
// protected disclosures, availability questions, outcome recording and
// purchasing commitments. Each action type binds its own content and terms.
func (r *ActionApprovalRepo) CreateBoundActionRequest(ctx context.Context, in BoundActionInput) (*domain.ActionApproval, error) {
	if in.OwnerID == uuid.Nil || in.ConversationID == uuid.Nil || !allowedApprovalActions[in.ActionType] ||
		in.ActionType == "counter" || in.ActionType == "contact" {
		return nil, fmt.Errorf("unsupported bound action request")
	}
	if in.ExpiresAt.IsZero() {
		in.ExpiresAt = time.Now().UTC().Add(24 * time.Hour)
	}
	if !in.ExpiresAt.After(time.Now()) {
		return nil, fmt.Errorf("approval expiry must be in the future")
	}
	switch in.ActionType {
	case "availability":
		if strings.TrimSpace(in.Content) == "" {
			return nil, fmt.Errorf("availability question content is required")
		}
		in.Purpose = "availability_check"
	case "disclosure":
		if strings.TrimSpace(in.Content) == "" {
			return nil, fmt.Errorf("disclosure content is required")
		}
		in.Purpose = "protected_disclosure"
	case "outcome":
		if in.Outcome != domain.OutcomeBought && in.Outcome != domain.OutcomeDeclined && in.Outcome != domain.OutcomeAbandoned {
			return nil, fmt.Errorf("unsupported outcome")
		}
		in.Purpose = "outcome_recording"
		in.Content = in.Outcome + "\x00" + in.Notes
	case "purchase_commitment", "commitment":
		if strings.TrimSpace(in.Content) == "" {
			return nil, fmt.Errorf("purchasing commitment content is required")
		}
		in.Purpose = "purchasing_commitment"
	default:
		return nil, fmt.Errorf("unsupported bound action request")
	}
	var terms json.RawMessage
	var err error
	switch in.ActionType {
	case "availability":
		terms, err = buyerworkflow.CanonicalTerms(buyerworkflow.ContactTerms(in.Purpose, in.Content, "purchasing-v1"))
	case "disclosure":
		raw, _ := json.Marshal(struct {
			Disclosure    string `json:"disclosure"`
			PolicyVersion string `json:"policy_version"`
		}{in.Content, "purchasing-v1"})
		terms, err = buyerworkflow.CanonicalTerms(raw)
	case "outcome":
		raw, _ := json.Marshal(struct {
			Outcome string `json:"outcome"`
			Notes   string `json:"notes"`
		}{in.Outcome, in.Notes})
		terms, err = buyerworkflow.CanonicalTerms(raw)
	default:
		raw, _ := json.Marshal(struct {
			Commitment    string `json:"commitment"`
			PolicyVersion string `json:"policy_version"`
		}{in.Content, "purchasing-v1"})
		terms, err = buyerworkflow.CanonicalTerms(raw)
	}
	if err != nil {
		return nil, err
	}
	tx, err := r.db.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	if err = requireActiveBuyerTx(ctx, tx, in.OwnerID); err != nil {
		return nil, err
	}
	snap, err := loadBoundConversationSnapshotTx(ctx, tx, in.OwnerID, in.ConversationID)
	if err != nil {
		return nil, err
	}
	approvalID := uuid.New()
	digest, err := buyerworkflow.ActionDigest(buyerworkflow.ActionBinding{
		ActionType: in.ActionType, Purpose: in.Purpose, WorkspaceID: snap.workspaceID,
		OwnerID: in.OwnerID, ConversationID: &in.ConversationID, TelegramAccountID: snap.accountID,
		PeerID: snap.sellerID, RequirementID: snap.requirementID, RequirementVersion: snap.requirementVersion,
		OfferID: &snap.offerID, ListingRevision: &snap.listingRevision,
		ActionIdentity: approvalID, ExpiresAt: in.ExpiresAt.UTC(), Terms: terms, Content: in.Content,
	})
	if err != nil {
		return nil, err
	}
	if in.ClientDigest != "" && in.ClientDigest != digest {
		return nil, ErrApprovalDigest
	}
	approval := &domain.ActionApproval{
		ID: approvalID, OwnerID: in.OwnerID, WorkspaceID: snap.workspaceID,
		ActionType: in.ActionType, ActionPurpose: in.Purpose,
		ConversationID: &in.ConversationID, TelegramAccountID: snap.accountID, PeerID: snap.sellerID,
		RequirementID: snap.requirementID, RequirementVersion: snap.requirementVersion,
		OfferID: &snap.offerID, ListingRevision: &snap.listingRevision,
		ActionIdentity: approvalID, BindingVersion: 1,
		ActionDigest: digest, Terms: terms, Status: domain.ApprovalStatusPending, ExpiresAt: in.ExpiresAt.UTC(),
	}
	if err = insertBoundApprovalTx(ctx, tx, approval); err != nil {
		return nil, err
	}
	if err = auditApprovalTx(ctx, tx, in.OwnerID, "action_approval.requested", approval, ""); err != nil {
		return nil, err
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}
	return approval, nil
}

// ListApprovals exposes the owner's approval states for UI visibility,
// including expired rows and used/revoked contact approvals.
func (r *ActionApprovalRepo) ListApprovals(ctx context.Context, ownerID uuid.UUID) ([]domain.ActionApproval, error) {
	rows, err := r.db.Pool.Query(ctx, `SELECT a.id,a.owner_id,a.workspace_id,a.action_type,COALESCE(a.action_purpose,''),
		a.conversation_id,COALESCE(a.telegram_account_id,0),COALESCE(a.peer_id,0),
		a.requirement_id,a.requirement_version,a.offer_id,a.listing_revision,
		a.quote_id,COALESCE(a.quote_version,0),a.action_identity,COALESCE(a.binding_version,0),
		COALESCE(a.consumed_entity_type,''),a.consumed_entity_id,a.action_digest,a.terms,
		CASE WHEN a.revoked_at IS NOT NULL THEN 'revoked'
		     WHEN a.status IN ('pending','approved','used') AND a.expires_at<=NOW() THEN 'expired'
		     ELSE a.status END,
		a.expires_at,a.approved_by,a.approved_at,a.used_at,a.revoked_at,a.created_at
		FROM action_approvals a
		JOIN users u ON u.id=a.owner_id AND u.active=true AND u.role='buyer'
		WHERE a.owner_id=$1 ORDER BY a.created_at DESC,a.id LIMIT 200`, ownerID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var list []domain.ActionApproval
	for rows.Next() {
		var a domain.ActionApproval
		var workspaceID, actionIdentity *uuid.UUID
		var quoteVersion *int
		if err = rows.Scan(&a.ID, &a.OwnerID, &workspaceID, &a.ActionType, &a.ActionPurpose,
			&a.ConversationID, &a.TelegramAccountID, &a.PeerID,
			&a.RequirementID, &a.RequirementVersion, &a.OfferID, &a.ListingRevision,
			&a.QuoteID, &quoteVersion, &actionIdentity, &a.BindingVersion,
			&a.ConsumedEntityType, &a.ConsumedEntityID, &a.ActionDigest, &a.Terms,
			&a.Status, &a.ExpiresAt, &a.ApprovedBy, &a.ApprovedAt, &a.UsedAt, &a.RevokedAt, &a.CreatedAt); err != nil {
			return nil, err
		}
		if workspaceID != nil {
			a.WorkspaceID = *workspaceID
		}
		if quoteVersion != nil {
			a.QuoteVersion = *quoteVersion
		}
		if actionIdentity != nil {
			a.ActionIdentity = *actionIdentity
		}
		list = append(list, a)
	}
	return list, rows.Err()
}

type ActionApprovalRepo struct {
	db *DB
}

func NewActionApprovalRepo(db *DB) *ActionApprovalRepo {
	return &ActionApprovalRepo{db: db}
}

// CreateRequest records the exact bytes an owner is about to review. It grants
// no effect until Approve is called with the same digest.
func (r *ActionApprovalRepo) CreateRequest(ctx context.Context, approval *domain.ActionApproval) error {
	if approval.ID == uuid.Nil {
		approval.ID = uuid.New()
	}
	if approval.OwnerID == uuid.Nil || approval.ActionDigest == "" || !allowedApprovalActions[approval.ActionType] {
		return fmt.Errorf("approval owner, digest and supported action type are required")
	}
	if approval.ExpiresAt.Before(time.Now()) {
		return fmt.Errorf("approval expiry must be in the future")
	}
	if len(approval.Terms) == 0 {
		approval.Terms = []byte("{}")
	}
	tx, err := r.db.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err = requireActiveBuyerTx(ctx, tx, approval.OwnerID); err != nil {
		return err
	}
	if approval.ConversationID != nil {
		live, lerr := conversationLiveTx(ctx, tx, *approval.ConversationID, approval.OwnerID)
		if lerr != nil || !live {
			return fmt.Errorf("conversation not found or unauthorized")
		}
	}
	if err = tx.QueryRow(ctx, `INSERT INTO action_approvals(id,owner_id,action_type,conversation_id,
		action_digest,terms,status,expires_at) VALUES($1,$2,$3,$4,$5,$6,'pending',$7)
		RETURNING created_at`, approval.ID, approval.OwnerID, approval.ActionType, approval.ConversationID,
		approval.ActionDigest, approval.Terms, approval.ExpiresAt).Scan(&approval.CreatedAt); err != nil {
		return err
	}
	approval.Status = domain.ApprovalStatusPending
	return tx.Commit(ctx)
}

// Approve binds the request to one owner and one digest. It is idempotent only
// while the row remains approved; a used approval can never be re-approved.
func (r *ActionApprovalRepo) Approve(ctx context.Context, ownerID, approvalID uuid.UUID, digest string) (*domain.ActionApproval, error) {
	tx, err := r.db.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	approval, err := lockApproval(ctx, tx, ownerID, approvalID)
	if err != nil {
		return nil, err
	}
	if approval.ActionDigest != digest {
		return nil, ErrApprovalDigest
	}
	if approval.BindingVersion != 0 {
		if approval.Status != domain.ApprovalStatusPending && approval.Status != domain.ApprovalStatusApproved {
			if approval.Status == domain.ApprovalStatusUsed {
				return nil, ErrApprovalNotReady
			}
			return nil, ErrApprovalNotReady
		}
		if !approval.ExpiresAt.After(time.Now()) {
			return nil, ErrApprovalExpired
		}
		live, lerr := validateBoundApprovalTx(ctx, tx, approval)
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
	}
	if approval.Status == domain.ApprovalStatusApproved {
		if err = tx.Commit(ctx); err != nil {
			return nil, err
		}
		return approval, nil
	}
	if approval.Status != domain.ApprovalStatusPending {
		return nil, ErrApprovalNotReady
	}
	if !approval.ExpiresAt.After(time.Now()) {
		return nil, ErrApprovalExpired
	}
	if approval.ConversationID != nil {
		live, lerr := conversationLiveTx(ctx, tx, *approval.ConversationID, ownerID)
		if lerr != nil {
			return nil, lerr
		}
		if !live {
			return nil, ErrBuyerNotActive
		}
	}
	halted, err := haltActiveTx(ctx, tx)
	if err != nil {
		return nil, err
	}
	if halted {
		return nil, ErrApprovalHalted
	}
	if _, err = tx.Exec(ctx, `UPDATE action_approvals SET status='approved',approved_by=$3,
		approved_at=NOW() WHERE id=$1 AND owner_id=$2 AND status='pending'`, approvalID, ownerID, ownerID); err != nil {
		return nil, err
	}
	if err = auditApprovalTx(ctx, tx, ownerID, "action_approval.approved", approval, ""); err != nil {
		return nil, err
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}
	approval.Status = domain.ApprovalStatusApproved
	now := time.Now().UTC()
	approval.ApprovedAt = &now
	approval.ApprovedBy = &ownerID
	return approval, nil
}

// Consume performs the one accepted action. The approval row is locked and
// status transitions approved -> used exactly once.
func (r *ActionApprovalRepo) Consume(ctx context.Context, ownerID, approvalID uuid.UUID, digest string) (*domain.ActionApproval, error) {
	tx, err := r.db.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	approval, err := consumeApprovalTx(ctx, tx, ownerID, approvalID, digest)
	if err != nil {
		return nil, err
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}
	return approval, nil
}

func consumeApprovalTx(ctx context.Context, tx pgx.Tx, ownerID, approvalID uuid.UUID, digest string) (*domain.ActionApproval, error) {
	approval, err := lockApproval(ctx, tx, ownerID, approvalID)
	if err != nil {
		return nil, err
	}
	if approval.BindingVersion != 0 {
		return nil, ErrApprovalBound
	}
	if approval.ActionDigest != digest {
		return nil, ErrApprovalDigest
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
	if approval.ConversationID != nil {
		live, lerr := conversationLiveTx(ctx, tx, *approval.ConversationID, ownerID)
		if lerr != nil {
			return nil, lerr
		}
		if !live {
			return nil, ErrBuyerNotActive
		}
	}
	halted, err := haltActiveTx(ctx, tx)
	if err != nil {
		return nil, err
	}
	if halted {
		return nil, ErrApprovalHalted
	}
	tag, err := tx.Exec(ctx, `UPDATE action_approvals SET status='used',used_at=NOW()
		WHERE id=$1 AND owner_id=$2 AND status='approved'`, approvalID, ownerID)
	if err != nil {
		return nil, err
	}
	if tag.RowsAffected() != 1 {
		return nil, ErrApprovalUsed
	}
	if err = auditApprovalTx(ctx, tx, ownerID, "action_approval.used", approval, ""); err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	approval.Status = domain.ApprovalStatusUsed
	approval.UsedAt = &now
	return approval, nil
}

func (r *ActionApprovalRepo) Revoke(ctx context.Context, ownerID, approvalID uuid.UUID) error {
	tx, err := r.db.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	approval, err := lockApproval(ctx, tx, ownerID, approvalID)
	if err != nil {
		return err
	}
	if approval.Status == domain.ApprovalStatusUsed {
		return ErrApprovalUsed
	}
	if approval.Status == domain.ApprovalStatusRevoked || approval.Status == domain.ApprovalStatusExpired {
		return tx.Commit(ctx)
	}
	if _, err = tx.Exec(ctx, `UPDATE action_approvals SET status='revoked',revoked_at=NOW()
		WHERE id=$1 AND owner_id=$2`, approvalID, ownerID); err != nil {
		return err
	}
	if err = auditApprovalTx(ctx, tx, ownerID, "action_approval.revoked", approval, ""); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func lockApproval(ctx context.Context, tx pgx.Tx, ownerID, approvalID uuid.UUID) (*domain.ActionApproval, error) {
	var a domain.ActionApproval
	var terms []byte
	var workspaceID *uuid.UUID
	var quoteVersion *int
	var actionIdentity *uuid.UUID
	if err := tx.QueryRow(ctx, `SELECT a.id,a.owner_id,a.workspace_id,a.action_type,COALESCE(a.action_purpose,''),
		a.conversation_id,COALESCE(a.telegram_account_id,0),COALESCE(a.peer_id,0),
		a.requirement_id,a.requirement_version,a.offer_id,a.listing_revision,
		a.quote_id,COALESCE(a.quote_version,0),a.action_identity,
		COALESCE(a.binding_version,0),COALESCE(a.consumed_entity_type,''),a.consumed_entity_id,
		a.action_digest,a.terms,a.status,a.expires_at,a.approved_by,a.approved_at,a.used_at,a.revoked_at,a.created_at
		FROM action_approvals a
		JOIN users u ON u.id=a.owner_id AND u.active=true AND u.role='buyer'
		WHERE a.id=$1 AND a.owner_id=$2 FOR UPDATE OF a`,
		approvalID, ownerID).
		Scan(&a.ID, &a.OwnerID, &workspaceID, &a.ActionType, &a.ActionPurpose,
			&a.ConversationID, &a.TelegramAccountID, &a.PeerID,
			&a.RequirementID, &a.RequirementVersion, &a.OfferID, &a.ListingRevision,
			&a.QuoteID, &quoteVersion, &actionIdentity,
			&a.BindingVersion, &a.ConsumedEntityType, &a.ConsumedEntityID,
			&a.ActionDigest, &terms, &a.Status,
			&a.ExpiresAt, &a.ApprovedBy, &a.ApprovedAt, &a.UsedAt, &a.RevokedAt, &a.CreatedAt); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrApprovalNotFound
		}
		return nil, err
	}
	if workspaceID != nil {
		a.WorkspaceID = *workspaceID
	}
	if quoteVersion != nil {
		a.QuoteVersion = *quoteVersion
	}
	if actionIdentity != nil {
		a.ActionIdentity = *actionIdentity
	}
	a.Terms = terms
	return &a, nil
}

// validateBoundApprovalTx re-proves every server-derived binding against live
// authority, revisions, source access and halt state while the approval row is
// locked.
func validateBoundApprovalTx(ctx context.Context, tx pgx.Tx, approval *domain.ActionApproval) (bool, error) {
	if approval.BindingVersion != 1 || approval.ActionIdentity == uuid.Nil || approval.WorkspaceID == uuid.Nil ||
		approval.ActionPurpose == "" || approval.TelegramAccountID <= 0 || approval.PeerID <= 0 ||
		approval.OfferID == nil || approval.ListingRevision == nil {
		return false, ErrApprovalNotBound
	}
	var live bool
	err := tx.QueryRow(ctx, `SELECT EXISTS(
		SELECT 1 FROM action_approvals a
		JOIN conversations c ON c.id=a.conversation_id AND c.owner_id=a.owner_id
		JOIN users u ON u.id=a.owner_id AND u.active=true AND u.role='buyer'
		JOIN interests i ON i.id=c.interest_id AND i.user_id=c.owner_id AND i.buy_enabled=true
		JOIN offers o ON o.id=c.offer_id AND o.seller_id=c.seller_id
		JOIN telegram_sources ts ON ts.id=o.source_id AND ts.workspace_id=o.workspace_id
		JOIN source_assignments sa ON sa.workspace_id=o.workspace_id AND sa.source_id=o.source_id AND sa.buyer_id=a.owner_id
		WHERE a.id=$1 AND a.owner_id=$2
		  AND a.binding_version=1 AND a.action_identity IS NOT NULL
		  AND a.workspace_id=o.workspace_id AND a.workspace_id=$3
		  AND a.action_type=$4 AND a.action_purpose=$5
		  AND c.seller_id=a.peer_id AND a.telegram_account_id=$6
		  AND c.approval_telegram_account_id=a.telegram_account_id
		  AND a.offer_id=o.id AND o.source_revision_at=a.listing_revision
		  AND c.seller_id=a.peer_id
		  AND c.invalidated_at IS NULL
		  AND ts.is_active=true AND ts.deleted_at IS NULL AND ts.ingestion_status='active'
		  AND o.listing_status='active' AND (o.expiration_date IS NULL OR o.expiration_date>NOW())
		  AND (o.listing_expires_at IS NULL OR o.listing_expires_at>NOW())
		  AND EXISTS(SELECT 1 FROM source_permissions p WHERE p.source_id=o.source_id AND p.purpose='contact'
		             AND p.revoked_at IS NULL AND p.expires_at>NOW() AND btrim(p.contact_basis)<>'')
		  AND NOT EXISTS(SELECT 1 FROM system_controls sc WHERE sc.name='outreach_halt' AND sc.enabled)
		  AND NOT EXISTS(SELECT 1 FROM seller_profiles sp WHERE sp.seller_id=c.seller_id AND sp.opted_out)
		  AND NOT EXISTS(SELECT 1 FROM seller_profiles sp WHERE sp.seller_id=c.seller_id AND sp.cooldown_until>NOW())
		  AND (
		    a.requirement_id IS NOT NULL AND EXISTS(
		      SELECT 1 FROM owner_requirement_versions rv
		      WHERE rv.requirement_id=a.requirement_id AND rv.version=a.requirement_version
		        AND rv.status='confirmed' AND rv.activated_interest_id=c.interest_id
		        AND NOT EXISTS(SELECT 1 FROM owner_requirement_versions newer
		                       WHERE newer.requirement_id=a.requirement_id
		                         AND newer.version>a.requirement_version
		                         AND newer.status='confirmed'))
		  )
		  AND (
		    a.quote_id IS NULL OR EXISTS(
		      SELECT 1 FROM seller_quotes q
		      WHERE q.id=a.quote_id AND q.conversation_id=c.id AND q.owner_id=a.owner_id
		        AND q.version=a.quote_version AND q.status IN ('pending','countered')
		        AND (q.expires_at IS NULL OR q.expires_at>NOW())
		        AND NOT EXISTS(SELECT 1 FROM seller_quotes newer
		                       WHERE newer.conversation_id=c.id AND newer.version>a.quote_version))
		  )
	)`, approval.ID, approval.OwnerID, approval.WorkspaceID, approval.ActionType, approval.ActionPurpose,
		approval.TelegramAccountID).Scan(&live)
	return live, err
}

func conversationLiveTx(ctx context.Context, tx pgx.Tx, conversationID, ownerID uuid.UUID) (bool, error) {
	var live bool
	err := tx.QueryRow(ctx, `SELECT EXISTS(
		SELECT 1 FROM conversations c
		JOIN users u ON u.id=c.owner_id AND u.active=true AND u.role='buyer'
		JOIN offers o ON o.id=c.offer_id AND o.seller_id=c.seller_id
		JOIN telegram_sources ts ON ts.workspace_id=o.workspace_id AND ts.id=o.source_id
		JOIN source_assignments sa ON sa.workspace_id=o.workspace_id AND sa.source_id=o.source_id AND sa.buyer_id=c.owner_id
		WHERE c.id=$1 AND c.owner_id=$2
		  AND c.invalidated_at IS NULL
		  AND ts.is_active=true AND ts.deleted_at IS NULL AND ts.ingestion_status='active'
	)`, conversationID, ownerID).Scan(&live)
	return live, err
}

func haltActiveTx(ctx context.Context, tx pgx.Tx) (bool, error) {
	var enabled bool
	err := tx.QueryRow(ctx, `SELECT enabled FROM system_controls WHERE name='outreach_halt' FOR SHARE`).Scan(&enabled)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	return enabled, err
}

func auditApprovalTx(ctx context.Context, tx pgx.Tx, actorID uuid.UUID, action string, approval *domain.ActionApproval, note string) error {
	_, err := tx.Exec(ctx, `INSERT INTO audit_logs(actor_id,action,entity_type,entity_id,payload)
		VALUES($1,$2,'action_approval',$3,$4)`, actorID.String(), action, approval.ID.String(),
		map[string]any{"action_type": approval.ActionType, "conversation_id": approval.ConversationID,
			"digest": approval.ActionDigest, "note": note})
	return err
}

// SetHalt is the central emergency stop. It serializes with every approval
// consumption through the system_controls row.
func (r *ActionApprovalRepo) SetHalt(ctx context.Context, actorID uuid.UUID, enabled bool, reason string) error {
	// The exclusive send boundary waits for any already-started transport to
	// record its outcome and prevents another one from starting before this halt
	// commits. It is held outside the SQL transaction so the transaction stays
	// short and transport never runs inside it.
	releaseBoundary, err := r.db.SendBoundaryLock(ctx, true)
	if err != nil {
		return err
	}
	defer releaseBoundary.Release()
	tx, err := r.db.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, `INSERT INTO system_controls(name,enabled,reason,updated_by,updated_at)
		VALUES('outreach_halt',$2,$3,$1,NOW())
		ON CONFLICT(name) DO UPDATE SET enabled=EXCLUDED.enabled,reason=EXCLUDED.reason,
		  updated_by=EXCLUDED.updated_by,updated_at=NOW()`, actorID, enabled, reason); err != nil {
		return err
	}
	if enabled {
		// Enabling the halt permanently invalidates every outstanding approval
		// that could authorize an external effect. Disabling the halt later does
		// not reactivate them; fresh owner-bound approvals are required.
		if _, err = tx.Exec(ctx, `UPDATE action_approvals
			SET status=CASE WHEN status IN ('pending','approved') THEN 'revoked' ELSE status END,
			    revoked_at=COALESCE(revoked_at,NOW())
			WHERE revoked_at IS NULL AND status IN ('pending','approved','used')
			  AND (expires_at IS NULL OR expires_at>NOW())`); err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, `UPDATE outbound_messages
			SET status='cancelled',cancel_reason='emergency_halt',claimed_at=NULL,send_started_at=NULL,
			    last_error='Outreach halted'
			WHERE status IN ('queued','failed') OR (status='sending' AND send_started_at IS NULL)`); err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, `UPDATE outbound_exchanges e SET state='failed',lease_until=NULL,updated_at=NOW()
			FROM outbound_messages m WHERE e.outbound_id=m.id AND m.status='cancelled'
			  AND m.cancel_reason='emergency_halt' AND e.state='sending'`); err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, `UPDATE outbound_messages SET status='uncertain',
			uncertain_reason='emergency_halt_during_send',last_error='Delivery outcome requires review'
			WHERE status='sending' AND send_started_at IS NOT NULL`); err != nil {
			return err
		}
		if _, err = tx.Exec(ctx, `UPDATE outbound_exchanges e SET state='uncertain',lease_until=NULL,updated_at=NOW()
			FROM outbound_messages m WHERE e.outbound_id=m.id AND m.status='uncertain'
			  AND m.uncertain_reason='emergency_halt_during_send' AND e.state='sending'`); err != nil {
			return err
		}
	}
	action := "system.halt_enabled"
	if !enabled {
		action = "system.halt_disabled"
	}
	if _, err = tx.Exec(ctx, `INSERT INTO audit_logs(actor_id,action,entity_type,entity_id,payload)
		VALUES($1,$2,'system_control','outreach_halt',$3)`, actorID.String(), action,
		map[string]any{"enabled": enabled, "reason": reason}); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (r *ActionApprovalRepo) HaltStatus(ctx context.Context) (bool, string, error) {
	var enabled bool
	var reason string
	err := r.db.Pool.QueryRow(ctx, `SELECT enabled,reason FROM system_controls WHERE name='outreach_halt'`).Scan(&enabled, &reason)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, "", nil
	}
	return enabled, reason, err
}
