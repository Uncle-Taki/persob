package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/perso/perso-mind/internal/domain"
)

// prepareOffer applies storage defaults and the canonical content hash. It is
// shared by direct writes and message-level revision transactions so both
// paths compare exactly the same bytes.
func prepareOffer(o *domain.Offer) error {
	o.WorkspaceID = domain.WorkspaceID
	if o.ID == uuid.Nil {
		o.ID = uuid.New()
	}
	if o.PriceCurrency == "" {
		o.PriceCurrency = domain.CurrencyUnknown
	}
	if o.ListingStatus == "" {
		o.ListingStatus = domain.ListingStatusActive
	}
	if o.Condition == "" {
		o.Condition = domain.ConditionUnknown
	}
	if o.Quantity < 0 {
		o.Quantity = 0
	}
	if o.SourceRevisionAt.IsZero() {
		o.SourceRevisionAt = time.Unix(0, 0).UTC()
	}
	if o.SourceItemKey == "" {
		if o.ProductID != nil {
			o.SourceItemKey = o.ProductID.String()
		} else {
			o.SourceItemKey = "legacy:" + strings.ToLower(o.Brand+":"+o.Model)
		}
	}
	if o.PriceAmount != nil && *o.PriceAmount < 0 {
		return fmt.Errorf("negative offer price")
	}
	if o.PriceBasis == "" {
		o.PriceBasis = "unknown"
	}
	if o.PriceCurrency != domain.CurrencyToman && o.PriceCurrency != domain.CurrencyRial && o.PriceCurrency != domain.CurrencyUnknown {
		return fmt.Errorf("unsupported currency")
	}
	canonical, _ := json.Marshal([]any{o.ProductID, o.SellerID, o.Brand, o.Manufacturer, o.Model, o.Condition, o.Quantity, o.PriceAmount, o.PriceCurrency, o.Branded, o.BrandedKnown, o.SellerCity, o.SellerArea, o.ListingStatus, o.ExpirationDate, o.ListingExpiresAt, o.PriceBasis, o.PackSize})
	o.ContentHash = fmt.Sprintf("%x", sha256.Sum256(canonical))
	return nil
}

const offerUpsertSQL = `INSERT INTO offers(id,product_id,source_message_id,source_item_key,source_revision_at,source_published_at,content_hash,owner_id,seller_id,brand,manufacturer,model,condition,quantity,price_amount,price_currency,price_raw,price_confidence,branded,branded_known,expiration_date,listing_expires_at,warranty_until,seller_city,seller_area,seller_location_text,listing_status,extraction_confidence,warranty_known,variant_match,workspace_id,source_id,price_basis,pack_size)
 VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,$24,$25,$26,$27,$28,$29,$30,$31,$32,$33,$34)
 ON CONFLICT(source_message_id,source_item_key) DO UPDATE SET source_id=COALESCE(EXCLUDED.source_id,offers.source_id),product_id=EXCLUDED.product_id,source_revision_at=EXCLUDED.source_revision_at,source_published_at=EXCLUDED.source_published_at,content_hash=EXCLUDED.content_hash,owner_id=COALESCE(offers.owner_id,EXCLUDED.owner_id),seller_id=EXCLUDED.seller_id,brand=EXCLUDED.brand,manufacturer=CASE WHEN offers.intake_updated_at IS NOT NULL AND EXCLUDED.source_revision_at<=offers.intake_updated_at THEN offers.manufacturer ELSE EXCLUDED.manufacturer END,model=EXCLUDED.model,condition=CASE WHEN offers.intake_updated_at IS NOT NULL AND EXCLUDED.source_revision_at<=offers.intake_updated_at THEN offers.condition ELSE EXCLUDED.condition END,quantity=EXCLUDED.quantity,price_amount=CASE WHEN offers.intake_updated_at IS NOT NULL AND EXCLUDED.source_revision_at<=offers.intake_updated_at THEN offers.price_amount ELSE EXCLUDED.price_amount END,price_currency=CASE WHEN offers.intake_updated_at IS NOT NULL AND EXCLUDED.source_revision_at<=offers.intake_updated_at THEN offers.price_currency ELSE EXCLUDED.price_currency END,price_raw=EXCLUDED.price_raw,price_confidence=EXCLUDED.price_confidence,branded=CASE WHEN offers.intake_updated_at IS NOT NULL AND EXCLUDED.source_revision_at<=offers.intake_updated_at THEN offers.branded ELSE EXCLUDED.branded END,branded_known=CASE WHEN offers.intake_updated_at IS NOT NULL AND EXCLUDED.source_revision_at<=offers.intake_updated_at THEN offers.branded_known ELSE EXCLUDED.branded_known END,expiration_date=CASE WHEN offers.intake_updated_at IS NOT NULL AND EXCLUDED.source_revision_at<=offers.intake_updated_at THEN offers.expiration_date ELSE EXCLUDED.expiration_date END,listing_expires_at=EXCLUDED.listing_expires_at,warranty_known=CASE WHEN offers.intake_updated_at IS NOT NULL AND EXCLUDED.source_revision_at<=offers.intake_updated_at THEN offers.warranty_known ELSE EXCLUDED.warranty_known END,warranty_until=CASE WHEN offers.intake_updated_at IS NOT NULL AND EXCLUDED.source_revision_at<=offers.intake_updated_at THEN offers.warranty_until ELSE EXCLUDED.warranty_until END,seller_city=CASE WHEN offers.intake_updated_at IS NOT NULL AND EXCLUDED.source_revision_at<=offers.intake_updated_at THEN offers.seller_city ELSE EXCLUDED.seller_city END,seller_area=CASE WHEN offers.intake_updated_at IS NOT NULL AND EXCLUDED.source_revision_at<=offers.intake_updated_at THEN offers.seller_area ELSE EXCLUDED.seller_area END,seller_location_text=EXCLUDED.seller_location_text,listing_status=EXCLUDED.listing_status,variant_match=EXCLUDED.variant_match,extraction_confidence=EXCLUDED.extraction_confidence,price_basis=EXCLUDED.price_basis,pack_size=EXCLUDED.pack_size,intake_updated_at=CASE WHEN EXCLUDED.source_revision_at<=offers.intake_updated_at THEN offers.intake_updated_at ELSE NULL END,review_required_at=NULL,review_reason='',updated_at=NOW()
 RETURNING id,created_at,updated_at,price_amount,price_currency,seller_city,seller_area,price_basis,pack_size`

type offerWriteOutcome struct {
	Applied          bool
	Ambiguous        bool
	Stale            bool
	PreviousHash     string
	PreviousRevision time.Time
}

// upsertOfferTx writes one item and invalidates derivations when its immutable
// revision changes. The outer transaction supplies any message-level lock.
func upsertOfferTx(ctx context.Context, tx pgx.Tx, o *domain.Offer) (offerWriteOutcome, error) {
	out := offerWriteOutcome{}
	if err := prepareOffer(o); err != nil {
		return out, err
	}
	var oldHash string
	var oldRev time.Time
	err := tx.QueryRow(ctx, `SELECT id,content_hash,source_revision_at FROM offers WHERE source_message_id=$1 AND source_item_key=$2 FOR UPDATE`, o.SourceMessageID, o.SourceItemKey).Scan(&o.ID, &oldHash, &oldRev)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return out, err
	}
	if err == nil {
		out.PreviousHash = oldHash
		out.PreviousRevision = oldRev
		switch {
		case oldRev.After(o.SourceRevisionAt):
			// An older event cannot overwrite or retire a newer item.
			o.Applied = false
			out.Stale = true
			return out, nil
		case oldRev.Equal(o.SourceRevisionAt) && oldHash != o.ContentHash:
			// Telegram edit timestamps have one-second resolution. Two different
			// bodies in the same second cannot be ordered by arrival. Withdraw the
			// current revision and require review instead of guessing.
			o.Applied = false
			out.Ambiguous = true
			if err := markOfferReviewTx(ctx, tx, o.ID, "ambiguous_same_second_revision"); err != nil {
				return out, err
			}
			return out, nil
		}
	}
	err = tx.QueryRow(ctx, offerUpsertSQL, o.ID, o.ProductID, o.SourceMessageID, o.SourceItemKey, o.SourceRevisionAt, o.SourcePublishedAt, o.ContentHash, o.OwnerID, o.SellerID, o.Brand, o.Manufacturer, o.Model, o.Condition, o.Quantity, o.PriceAmount, o.PriceCurrency, o.PriceRaw, o.PriceConfidence, o.Branded, o.BrandedKnown, o.ExpirationDate, o.ListingExpiresAt, o.WarrantyUntil, o.SellerCity, o.SellerArea, o.SellerLocationText, o.ListingStatus, o.ExtractionConfidence, o.WarrantyKnown, o.VariantMatch, o.WorkspaceID, o.SourceID, o.PriceBasis, o.PackSize).Scan(&o.ID, &o.CreatedAt, &o.UpdatedAt, &o.PriceAmount, &o.PriceCurrency, &o.SellerCity, &o.SellerArea, &o.PriceBasis, &o.PackSize)
	if err != nil {
		return out, fmt.Errorf("upsert offer: %w", err)
	}
	if oldHash != o.ContentHash {
		if err := invalidateDerivativesTx(ctx, tx, []uuid.UUID{o.ID}, "listing_revision_changed"); err != nil {
			return out, err
		}
	}
	if oldHash != o.ContentHash && o.PriceAmount != nil && *o.PriceAmount > 0 && o.ProductID != nil {
		// A source revision is a stable event identity; direct repository calls use the content hash.
		revision := o.ContentHash
		if !o.SourceRevisionAt.Equal(time.Unix(0, 0)) {
			revision = fmt.Sprintf("%d:%s", o.SourceRevisionAt.UnixNano(), o.ContentHash)
		}
		observed := o.SourceRevisionAt
		if observed.Equal(time.Unix(0, 0)) {
			observed = time.Now().UTC()
		}
		if _, err = tx.Exec(ctx, `INSERT INTO price_observations(id,product_id,offer_id,price_amount,price_currency,observed_at,revision_hash) VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT(offer_id,revision_hash) WHERE revision_hash IS NOT NULL DO NOTHING`, uuid.New(), o.ProductID, o.ID, *o.PriceAmount, o.PriceCurrency, observed, revision); err != nil {
			return out, fmt.Errorf("record observation: %w", err)
		}
	}
	o.Applied = true
	out.Applied = true
	return out, nil
}

// markOfferReviewTx withdraws one ambiguous current revision but keeps the row
// and its withdrawal metadata as evidence.
func markOfferReviewTx(ctx context.Context, tx pgx.Tx, offerID uuid.UUID, reason string) error {
	if _, err := tx.Exec(ctx, `UPDATE offers SET listing_status='expired',review_required_at=COALESCE(review_required_at,NOW()),review_reason=$2,updated_at=NOW() WHERE id=$1`, offerID, reason); err != nil {
		return err
	}
	return invalidateDerivativesTx(ctx, tx, []uuid.UUID{offerID}, reason)
}

// markMessageReviewTx withdraws every item produced by one ambiguous revision.
func markMessageReviewTx(ctx context.Context, tx pgx.Tx, sourceMessageID, reason string) error {
	rows, err := tx.Query(ctx, `UPDATE offers SET listing_status='expired',review_required_at=COALESCE(review_required_at,NOW()),review_reason=$2,updated_at=NOW() WHERE source_message_id=$1 RETURNING id`, sourceMessageID, reason)
	if err != nil {
		return err
	}
	var ids []uuid.UUID
	for rows.Next() {
		var id uuid.UUID
		if err = rows.Scan(&id); err != nil {
			rows.Close()
			return err
		}
		ids = append(ids, id)
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return err
	}
	return invalidateDerivativesTx(ctx, tx, ids, reason)
}

// invalidateDerivativesTx makes every match and draft/approval derived from a
// superseded revision unusable before any private effect. Historical rows and
// sent prompts remain as evidence; only unsent queued work is cancelled.
func invalidateDerivativesTx(ctx context.Context, tx pgx.Tx, offerIDs []uuid.UUID, reason string) error {
	if len(offerIDs) == 0 {
		return nil
	}
	if _, err := tx.Exec(ctx, `UPDATE offer_match_results SET invalidated_at=COALESCE(invalidated_at,NOW()),invalidated_reason=CASE WHEN invalidated_at IS NULL THEN $2 ELSE invalidated_reason END WHERE offer_id=ANY($1::uuid[]) AND invalidated_at IS NULL`, offerIDs, reason); err != nil {
		return err
	}
	rows, err := tx.Query(ctx, `UPDATE conversations SET state='CLOSED',
		approved_at=NULL,approved_by_user_id=NULL,
		approval_offer_revision_at=NULL,approval_source_message_id=NULL,approval_source_item_key=NULL,
		approval_interest_version=NULL,approval_expires_at=NULL,approval_legacy=false,
		approval_telegram_account_id=NULL,approval_peer_id=NULL,
		approval_price_amount=NULL,approval_price_currency=NULL,approval_price_basis=NULL,
		approval_pack_size=NULL,approval_quantity=NULL,draft_key=NULL,
		approval_action_id=NULL,approval_action_digest='',approval_requirement_id=NULL,approval_requirement_version=NULL,
		invalidated_at=COALESCE(invalidated_at,NOW()),
		invalidated_reason=CASE WHEN invalidated_at IS NULL THEN $2 ELSE invalidated_reason END,
		version=version+1,updated_at=NOW()
		WHERE offer_id=ANY($1::uuid[]) AND state NOT IN ('COMPLETED','DECLINED','OPTED_OUT','CANCELLED')
		RETURNING id`, offerIDs, reason)
	if err != nil {
		return err
	}
	var conversationIDs []uuid.UUID
	for rows.Next() {
		var id uuid.UUID
		if err = rows.Scan(&id); err != nil {
			rows.Close()
			return err
		}
		conversationIDs = append(conversationIDs, id)
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return err
	}
	if len(conversationIDs) == 0 {
		return nil
	}
	if _, err = tx.Exec(ctx, `UPDATE action_approvals SET status='revoked',revoked_at=NOW()
		WHERE conversation_id=ANY($1::uuid[]) AND revoked_at IS NULL AND status IN ('pending','approved','used')`,
		conversationIDs); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `UPDATE outbound_messages SET status='cancelled',cancel_reason=$2,claimed_at=NULL,last_error='Listing revision changed'
		WHERE conversation_id=ANY($1::uuid[])
		  AND (status IN ('queued','failed') OR (status='sending' AND send_started_at IS NULL))`, conversationIDs, reason); err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `UPDATE outbound_messages SET status='uncertain',uncertain_reason='listing_changed_during_send',
		last_error='Delivery outcome requires review'
		WHERE conversation_id=ANY($1::uuid[]) AND status='sending' AND send_started_at IS NOT NULL`, conversationIDs)
	return err
}
