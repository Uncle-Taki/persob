package postgres

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/google/uuid"

	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/policy"
)

type MatchResultRepo struct {
	db *DB
}

func NewMatchResultRepo(db *DB) *MatchResultRepo {
	return &MatchResultRepo{db: db}
}

func (r *MatchResultRepo) Create(ctx context.Context, res *domain.OfferMatchResult) error {
	if res.Decision == "" {
		res.Decision = string(policy.DecisionEligible)
	}
	tx, err := r.db.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err = upsertMatchTx(ctx, tx, res); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (r *MatchResultRepo) ListByOfferID(ctx context.Context, offerID uuid.UUID) ([]*domain.OfferMatchResult, error) {
	query := `
		SELECT m.id, m.offer_id, m.interest_id, m.user_id, m.product_id, m.match_score, m.match_explanation,
		       m.matched_attributes, m.unmatched_attributes, m.created_at, m.decision, m.decision_reason,
		       m.offer_revision_at, COALESCE(m.offer_content_hash,''), m.interest_version,
		       m.invalidated_at, m.invalidated_reason
		FROM offer_match_results m
		WHERE m.offer_id = $1
		ORDER BY m.match_score DESC
	`
	rows, err := r.db.Pool.Query(ctx, query, offerID)
	if err != nil {
		return nil, fmt.Errorf("list match results by offer: %w", err)
	}
	defer rows.Close()

	var results []*domain.OfferMatchResult
	for rows.Next() {
		var item domain.OfferMatchResult
		var matchedJSON, unmatchedJSON []byte
		if err := rows.Scan(
			&item.ID, &item.OfferID, &item.InterestID, &item.UserID, &item.ProductID,
			&item.MatchScore, &item.MatchExplanation, &matchedJSON, &unmatchedJSON, &item.CreatedAt,
			&item.Decision, &item.DecisionReason,
			&item.OfferRevisionAt, &item.OfferContentHash, &item.InterestVersion,
			&item.InvalidatedAt, &item.InvalidatedReason,
		); err != nil {
			return nil, fmt.Errorf("scan match result: %w", err)
		}
		if len(matchedJSON) > 0 {
			_ = json.Unmarshal(matchedJSON, &item.MatchedAttributes)
		}
		if len(unmatchedJSON) > 0 {
			_ = json.Unmarshal(unmatchedJSON, &item.UnmatchedAttributes)
		}
		results = append(results, &item)
	}

	return results, nil
}

func (r *MatchResultRepo) ListByUserID(ctx context.Context, userID uuid.UUID, limit, offset int) ([]*domain.OfferMatchResult, error) {
	if limit <= 0 {
		limit = 50
	}
	if offset < 0 {
		offset = 0
	}
	// A stored decision is historical evidence, not authority. Re-evaluate the
	// buyer's current cap, quantity, city and typed attributes against the live
	// offer so a repriced or edited listing cannot remain visible through an old
	// eligible row. Pagination is applied after this filter, not before, so a
	// stale row cannot consume a page slot.
	batchSize := max(limit, 100)
	skip := offset
	scanOffset := 0
	var results []*domain.OfferMatchResult
	for len(results) < limit {
		batch, scanned, err := r.listUserBatch(ctx, userID, batchSize, scanOffset)
		if err != nil {
			return nil, err
		}
		for _, item := range batch {
			if skip > 0 {
				skip--
				continue
			}
			results = append(results, item.result)
			if len(results) == limit {
				break
			}
		}
		if scanned < batchSize {
			break
		}
		scanOffset += scanned
		if scanOffset > 10000 {
			break
		}
	}
	return results, nil
}

type userMatchCandidate struct {
	result *domain.OfferMatchResult
}

func (r *MatchResultRepo) listUserBatch(ctx context.Context, userID uuid.UUID, limit, offset int) ([]userMatchCandidate, int, error) {
	// Legacy match rows have no interest_id. They cannot be tied to the buyer's
	// current, enabled requirement, so the inner join deliberately excludes
	// them instead of guessing a product-wide interest.
	query := `
		SELECT m.id, m.offer_id, m.interest_id, m.user_id, m.product_id, m.match_score, m.match_explanation,
		       m.matched_attributes, m.unmatched_attributes, m.created_at, m.decision, m.decision_reason,
		       m.offer_revision_at, COALESCE(m.offer_content_hash,''), m.interest_version,
		       i.buy_enabled, i.max_price_amount, i.price_basis, i.min_quantity, COALESCE(i.preferred_city,''), i.required_attributes,
		       o.price_amount, o.price_currency, COALESCE(o.quantity,0), COALESCE(o.seller_city,''),
		       COALESCE(o.brand,''), COALESCE(o.model,''), COALESCE(o.manufacturer,''), COALESCE(o.condition,''),
		       COALESCE(o.price_basis,''), o.pack_size, COALESCE(o.listing_status,'')
		FROM offer_match_results m
		JOIN offers o ON o.id = m.offer_id
		JOIN users u ON u.id=m.user_id AND u.active AND u.role='buyer'
		JOIN source_assignments sa ON sa.workspace_id=o.workspace_id AND sa.source_id=o.source_id AND sa.buyer_id=m.user_id
		JOIN telegram_sources ts ON ts.workspace_id=o.workspace_id AND ts.id=o.source_id
		JOIN interests i ON i.id=m.interest_id AND i.user_id=m.user_id AND i.product_id=o.product_id
		WHERE m.user_id = $1 AND i.buy_enabled AND ts.is_active AND ts.deleted_at IS NULL AND ts.ingestion_status='active'
		  AND ts.reconciliation_required_at IS NULL
		  AND m.invalidated_at IS NULL AND m.decision='eligible'
		  AND m.offer_revision_at=o.source_revision_at
		  AND m.offer_content_hash=o.content_hash
		  AND m.interest_version=i.version
		  AND o.listing_status='active' AND o.review_required_at IS NULL
		  AND (o.expiration_date IS NULL OR o.expiration_date>NOW())
		  AND (o.listing_expires_at IS NULL OR o.listing_expires_at>NOW())
		  AND NOT EXISTS (SELECT 1 FROM seller_profiles sp WHERE sp.seller_id=o.seller_id AND (sp.opted_out OR sp.cooldown_until>NOW()))
		ORDER BY m.created_at DESC, m.id DESC
		LIMIT $2 OFFSET $3
	`
	rows, err := r.db.Pool.Query(ctx, query, userID, limit, offset)
	if err != nil {
		return nil, 0, fmt.Errorf("list match results by user: %w", err)
	}
	defer rows.Close()

	var candidates []userMatchCandidate
	scanned := 0
	for rows.Next() {
		scanned++
		var item domain.OfferMatchResult
		var matchedJSON, unmatchedJSON, requiredJSON []byte
		var interest domain.Interest
		var offer domain.Offer
		if err := rows.Scan(
			&item.ID, &item.OfferID, &item.InterestID, &item.UserID, &item.ProductID,
			&item.MatchScore, &item.MatchExplanation, &matchedJSON, &unmatchedJSON, &item.CreatedAt,
			&item.Decision, &item.DecisionReason,
			&item.OfferRevisionAt, &item.OfferContentHash, &item.InterestVersion,
			&interest.BuyEnabled, &interest.MaxPriceAmount, &interest.PriceBasis, &interest.MinQuantity, &interest.PreferredCity, &requiredJSON,
			&offer.PriceAmount, &offer.PriceCurrency, &offer.Quantity, &offer.SellerCity,
			&offer.Brand, &offer.Model, &offer.Manufacturer, &offer.Condition,
			&offer.PriceBasis, &offer.PackSize, &offer.ListingStatus,
		); err != nil {
			return nil, 0, fmt.Errorf("scan match result: %w", err)
		}
		interest.RequiredAttributes = requiredJSON
		if !policy.EvaluateInterest(interest, &offer).Eligible() {
			continue
		}
		if len(matchedJSON) > 0 {
			_ = json.Unmarshal(matchedJSON, &item.MatchedAttributes)
		}
		if len(unmatchedJSON) > 0 {
			_ = json.Unmarshal(unmatchedJSON, &item.UnmatchedAttributes)
		}
		candidates = append(candidates, userMatchCandidate{result: &item})
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	return candidates, scanned, nil
}
