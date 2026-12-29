package postgres

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/policy"
)

type InterestRepo struct {
	db *DB
}

func NewInterestRepo(db *DB) *InterestRepo {
	return &InterestRepo{db: db}
}

func pointerValue(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}

func (r *InterestRepo) Create(ctx context.Context, interest *domain.Interest) error {
	if interest.ID == uuid.Nil {
		interest.ID = uuid.New()
	}
	// Enforce Phase 1 invariants: Sell = false, Buy = true
	interest.SellEnabled = false
	interest.BuyEnabled = true
	if err := policy.ValidateInterestTerms(interest.MaxPriceAmount, interest.MinQuantity, interest.RequiredAttributes, interest.PriceBasis); err != nil {
		return err
	}
	interest.PriceBasis = strings.ToLower(strings.TrimSpace(interest.PriceBasis))
	attrs := interest.RequiredAttributes
	if interest.PriceBasis != "" {
		var err error
		attrs, err = policy.WithPriceBasisMetadata(attrs, interest.PriceBasis)
		if err != nil {
			return err
		}
	} else if len(attrs) == 0 {
		attrs = []byte("{}")
	}

	query := `
		INSERT INTO interests (id, user_id, product_id, sell_enabled, buy_enabled, max_price_amount, price_basis, min_quantity, preferred_city, required_attributes)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
		ON CONFLICT (user_id, product_id) DO UPDATE SET buy_enabled = true, max_price_amount=EXCLUDED.max_price_amount, price_basis=EXCLUDED.price_basis, min_quantity=EXCLUDED.min_quantity, preferred_city=EXCLUDED.preferred_city, required_attributes=EXCLUDED.required_attributes,version=interests.version+1,updated_at=NOW()
		RETURNING id, created_at, version, updated_at
	`
	return r.db.Pool.QueryRow(ctx, query,
		interest.ID, interest.UserID, interest.ProductID, interest.SellEnabled, interest.BuyEnabled, interest.MaxPriceAmount, interest.PriceBasis, interest.MinQuantity, interest.PreferredCity, attrs,
	).Scan(&interest.ID, &interest.CreatedAt, &interest.Version, &interest.UpdatedAt)
}

func (r *InterestRepo) Update(ctx context.Context, id, userID uuid.UUID, req domain.UpdateInterestRequest) (*domain.Interest, error) {
	if err := policy.ValidateInterestTerms(req.MaxPriceAmount, req.MinQuantity, req.RequiredAttributes, pointerValue(req.PriceBasis)); err != nil {
		return nil, err
	}
	attrs := req.RequiredAttributes
	if len(attrs) == 0 || string(attrs) == "null" {
		attrs = nil
	}
	// Changed terms revoke approvals and cancel queued outreach; the exclusive
	// boundary also covers a transport call that has already started.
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
	var existingBasis string
	var existingAttrs []byte
	err = tx.QueryRow(ctx, `SELECT price_basis,required_attributes FROM interests WHERE id=$1 AND user_id=$2 FOR UPDATE`,
		id, userID).Scan(&existingBasis, &existingAttrs)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, errors.New("interest not found or unauthorized")
	}
	if err != nil {
		return nil, fmt.Errorf("lock interest: %w", err)
	}
	basisParam := any(nil)
	effectiveBasis := existingBasis
	if req.PriceBasis != nil {
		effectiveBasis = strings.ToLower(strings.TrimSpace(*req.PriceBasis))
		basisParam = effectiveBasis
	}
	if attrs != nil {
		// Keep the compatibility marker synchronized with the explicit basis.
		attrs, err = policy.WithPriceBasisMetadata(attrs, effectiveBasis)
		if err != nil {
			return nil, err
		}
	} else if req.PriceBasis != nil {
		attrs, err = policy.WithPriceBasisMetadata(existingAttrs, effectiveBasis)
		if err != nil {
			return nil, err
		}
	}
	// PATCH fields that are omitted keep their previous value. Clearing a cap
	// silently would widen eligibility without an explicit buyer decision.
	var item domain.Interest
	err = tx.QueryRow(ctx, `UPDATE interests SET max_price_amount=COALESCE($3,max_price_amount),
		price_basis=COALESCE($4,price_basis),
		min_quantity=COALESCE($5,min_quantity),preferred_city=COALESCE($6,preferred_city),
		required_attributes=COALESCE($7,required_attributes),version=version+1,updated_at=NOW()
		WHERE id=$1 AND user_id=$2
		RETURNING id,user_id,product_id,sell_enabled,buy_enabled,version,created_at,updated_at,
		  max_price_amount,price_basis,min_quantity,preferred_city,required_attributes`,
		id, userID, req.MaxPriceAmount, basisParam, req.MinQuantity, req.PreferredCity, attrs).
		Scan(&item.ID, &item.UserID, &item.ProductID, &item.SellEnabled, &item.BuyEnabled, &item.Version,
			&item.CreatedAt, &item.UpdatedAt, &item.MaxPriceAmount, &item.PriceBasis, &item.MinQuantity,
			&item.PreferredCity, &item.RequiredAttributes)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, errors.New("interest not found or unauthorized")
	}
	if err != nil {
		return nil, fmt.Errorf("update interest: %w", err)
	}
	// A changed requirement invalidates matches and drafts derived from the
	// old terms. Existing approvals become unusable and queued outreach is
	// cancelled before any transport call.
	if _, err = tx.Exec(ctx, `DELETE FROM offer_match_results WHERE user_id=$1 AND product_id=$2`, userID, item.ProductID); err != nil {
		return nil, fmt.Errorf("invalidate matches: %w", err)
	}
	if _, err = tx.Exec(ctx, `UPDATE action_approvals SET status='revoked',revoked_at=NOW()
		WHERE revoked_at IS NULL AND status IN ('pending','approved','used')
		  AND conversation_id IN (SELECT id FROM conversations WHERE owner_id=$1 AND product_id=$2)`, userID, item.ProductID); err != nil {
		return nil, fmt.Errorf("revoke stale approvals: %w", err)
	}
	if _, err = tx.Exec(ctx, `UPDATE outbound_messages SET status='cancelled',cancel_reason='owner_requirement_changed',claimed_at=NULL,
		last_error='Buyer requirement changed'
		WHERE (status IN ('queued','failed') OR (status='sending' AND send_started_at IS NULL))
		  AND conversation_id IN (SELECT id FROM conversations WHERE owner_id=$1 AND product_id=$2)`, userID, item.ProductID); err != nil {
		return nil, fmt.Errorf("cancel stale outreach: %w", err)
	}
	if _, err = tx.Exec(ctx, `UPDATE conversations SET state='AWAITING_APPROVAL',approved_at=NULL,approved_by_user_id=NULL,
		approval_offer_revision_at=NULL,approval_source_message_id=NULL,approval_source_item_key=NULL,
		approval_interest_version=NULL,approval_expires_at=NULL,approval_action_id=NULL,approval_action_digest='',
		approval_requirement_id=NULL,approval_requirement_version=NULL,approval_telegram_account_id=NULL,approval_peer_id=NULL,
		draft_key=COALESCE(draft_key,origin_key),version=version+1,updated_at=NOW()
		WHERE owner_id=$1 AND product_id=$2 AND invalidated_at IS NULL AND state NOT IN ('COMPLETED','DECLINED','OPTED_OUT','CLOSED','CANCELLED')`, userID, item.ProductID); err != nil {
		return nil, fmt.Errorf("reset approvals: %w", err)
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}
	return &item, nil
}

func (r *InterestRepo) Delete(ctx context.Context, id uuid.UUID, userID uuid.UUID) error {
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
	var productID uuid.UUID
	if err = tx.QueryRow(ctx, `SELECT product_id FROM interests WHERE id=$1 AND user_id=$2 FOR UPDATE`,
		id, userID).Scan(&productID); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return errors.New("interest not found or unauthorized")
		}
		return fmt.Errorf("lock interest: %w", err)
	}
	if _, err = tx.Exec(ctx, `UPDATE action_approvals SET status='revoked',revoked_at=NOW()
		WHERE revoked_at IS NULL AND status IN ('pending','approved','used')
		  AND conversation_id IN (SELECT id FROM conversations WHERE owner_id=$1 AND product_id=$2)`, userID, productID); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `UPDATE outbound_messages SET status='cancelled',cancel_reason='buyer_requirement_removed',claimed_at=NULL
		WHERE (status IN ('queued','failed') OR (status='sending' AND send_started_at IS NULL))
		  AND conversation_id IN (SELECT id FROM conversations WHERE owner_id=$1 AND product_id=$2)`, userID, productID); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `UPDATE conversations SET state='AWAITING_APPROVAL',approved_at=NULL,
		approval_expires_at=NULL,approval_action_id=NULL,approval_action_digest='',
		approval_requirement_id=NULL,approval_requirement_version=NULL,version=version+1,updated_at=NOW()
		WHERE owner_id=$1 AND product_id=$2 AND state NOT IN ('COMPLETED','DECLINED','OPTED_OUT','CANCELLED')`, userID, productID); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `DELETE FROM interests WHERE id = $1 AND user_id = $2`, id, userID); err != nil {
		return fmt.Errorf("delete interest: %w", err)
	}
	return tx.Commit(ctx)
}

func (r *InterestRepo) ListByUserID(ctx context.Context, userID uuid.UUID) ([]domain.Interest, error) {
	query := `
		SELECT i.id, i.user_id, i.product_id, i.sell_enabled, i.buy_enabled, i.version, i.created_at, i.max_price_amount, i.price_basis, i.min_quantity, i.preferred_city, i.required_attributes,
		       p.name, p.brand, p.model, p.category, p.unit, p.pack_size
		FROM interests i
		JOIN products p ON i.product_id = p.id
		WHERE i.user_id = $1
		ORDER BY i.created_at DESC
	`
	rows, err := r.db.Pool.Query(ctx, query, userID)
	if err != nil {
		return nil, fmt.Errorf("list interests: %w", err)
	}
	defer rows.Close()

	var list []domain.Interest
	for rows.Next() {
		var item domain.Interest
		var p domain.Product
		if err := rows.Scan(
			&item.ID, &item.UserID, &item.ProductID, &item.SellEnabled, &item.BuyEnabled, &item.Version, &item.CreatedAt,
			&item.MaxPriceAmount, &item.PriceBasis, &item.MinQuantity, &item.PreferredCity, &item.RequiredAttributes, &p.Name, &p.Brand, &p.Model, &p.Category, &p.Unit, &p.PackSize,
		); err != nil {
			return nil, fmt.Errorf("scan interest: %w", err)
		}
		p.ID = item.ProductID
		item.Product = &p
		list = append(list, item)
	}
	return list, nil
}

func (r *InterestRepo) FindInterestedUsers(ctx context.Context, productID uuid.UUID) ([]uuid.UUID, error) {
	query := `
		SELECT user_id FROM interests 
		WHERE product_id = $1 AND buy_enabled = true
	`
	rows, err := r.db.Pool.Query(ctx, query, productID)
	if err != nil {
		return nil, fmt.Errorf("find interested users: %w", err)
	}
	defer rows.Close()

	var userIDs []uuid.UUID
	for rows.Next() {
		var u uuid.UUID
		if err := rows.Scan(&u); err != nil {
			return nil, fmt.Errorf("scan user id: %w", err)
		}
		userIDs = append(userIDs, u)
	}
	return userIDs, nil
}

func (r *InterestRepo) FindInterestsByProductID(ctx context.Context, productID uuid.UUID) ([]domain.Interest, error) {
	query := `
		SELECT id, user_id, product_id, sell_enabled, buy_enabled, version, created_at, updated_at, max_price_amount, price_basis, min_quantity, preferred_city, required_attributes
		FROM interests
		WHERE product_id = $1 AND buy_enabled = true
	`
	rows, err := r.db.Pool.Query(ctx, query, productID)
	if err != nil {
		return nil, fmt.Errorf("find interests by product: %w", err)
	}
	defer rows.Close()

	var interests []domain.Interest
	for rows.Next() {
		var item domain.Interest
		if err := rows.Scan(
			&item.ID, &item.UserID, &item.ProductID, &item.SellEnabled, &item.BuyEnabled, &item.Version, &item.CreatedAt, &item.UpdatedAt, &item.MaxPriceAmount, &item.PriceBasis, &item.MinQuantity, &item.PreferredCity, &item.RequiredAttributes,
		); err != nil {
			return nil, fmt.Errorf("scan interest: %w", err)
		}
		interests = append(interests, item)
	}
	return interests, nil
}

// FindAssignedInterestsByProductID returns only buyer interests whose source
// grant is live for the exact listing provenance. It is used by ingestion
// fan-out; owner_id is never used as a buyer visibility boundary.
func (r *InterestRepo) FindAssignedInterestsByProductID(ctx context.Context, productID, sourceID uuid.UUID) ([]domain.Interest, error) {
	rows, err := r.db.Pool.Query(ctx, `SELECT DISTINCT i.id,i.user_id,i.product_id,i.sell_enabled,i.buy_enabled,i.version,i.created_at,i.updated_at,i.max_price_amount,i.price_basis,i.min_quantity,i.preferred_city,i.required_attributes
		FROM interests i
		JOIN users u ON u.id=i.user_id AND u.active=true AND u.role='buyer'
		JOIN source_assignments sa ON sa.buyer_id=i.user_id AND sa.source_id=$2
		JOIN telegram_sources ts ON ts.id=sa.source_id AND ts.is_active=true AND ts.deleted_at IS NULL AND ts.ingestion_status='active'
		WHERE i.product_id=$1 AND i.buy_enabled=true`, productID, sourceID)
	if err != nil {
		return nil, fmt.Errorf("find assigned interests: %w", err)
	}
	defer rows.Close()
	var interests []domain.Interest
	for rows.Next() {
		var item domain.Interest
		if err := rows.Scan(&item.ID, &item.UserID, &item.ProductID, &item.SellEnabled, &item.BuyEnabled, &item.Version, &item.CreatedAt, &item.UpdatedAt, &item.MaxPriceAmount, &item.PriceBasis, &item.MinQuantity, &item.PreferredCity, &item.RequiredAttributes); err != nil {
			return nil, fmt.Errorf("scan assigned interest: %w", err)
		}
		interests = append(interests, item)
	}
	return interests, rows.Err()
}
