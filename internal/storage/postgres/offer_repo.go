package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/perso/perso-mind/internal/domain"
)

type OfferRepo struct{ db *DB }

func NewOfferRepo(db *DB) *OfferRepo { return &OfferRepo{db: db} }

type OfferFilter struct {
	ProductID                              *uuid.UUID
	SellerID                               *int64
	OwnerID                                *uuid.UUID
	WorkspaceID                            *uuid.UUID
	AssignedUserID                         *uuid.UUID
	Brand, Model, Condition, ListingStatus string
	Category, Search                       string
	MinPrice, MaxPrice                     *int64
	SortBy                                 domain.SortBy
	Limit, Offset                          int
	// Unbounded is reserved for internal aggregation/ranking, never read from a request.
	Unbounded bool
}

// Create commits one listing item and its price history together. Replayed
// events cannot duplicate history, older revisions cannot overwrite newer ones,
// and a changed revision invalidates every match and approval derived from the
// previous bytes in the same transaction.
func (r *OfferRepo) Create(ctx context.Context, o *domain.Offer) error {
	tx, err := r.db.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1,0))", o.SourceMessageID); err != nil {
		return err
	}
	if _, err = upsertOfferTx(ctx, tx, o); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

const offerJSON = `SELECT to_jsonb(o)||jsonb_build_object(
	'product',CASE WHEN p.id IS NULL THEN NULL ELSE to_jsonb(p) END,
	'source',CASE WHEN s.id IS NULL THEN NULL ELSE jsonb_build_object(
		'id',s.id,
		'title',s.title,
		'username',s.username,
		'telegram_peer_id',s.telegram_peer_id,
		'source_type',s.source_type,
		'access_type',s.access_type
	) END
) FROM offers o
LEFT JOIN products p ON p.id=o.product_id
LEFT JOIN telegram_sources s ON s.id=o.source_id `

func (r *OfferRepo) GetByID(ctx context.Context, id uuid.UUID) (*domain.Offer, error) {
	var raw []byte
	err := r.db.Pool.QueryRow(ctx, offerJSON+"WHERE o.id=$1", id).Scan(&raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var o domain.Offer
	err = json.Unmarshal(raw, &o)
	return &o, err
}

// Active listings must also have unexpired product/listing validity. Warranty is separate.
const eligibleOffer = `o.listing_status='active' AND (o.expiration_date IS NULL OR o.expiration_date>NOW()) AND (o.listing_expires_at IS NULL OR o.listing_expires_at>NOW())`
const moneySQL = `CASE WHEN o.price_currency='IRR_RIAL' THEN o.price_amount/10 ELSE o.price_amount END`

func (r *OfferRepo) List(ctx context.Context, f OfferFilter) ([]domain.Offer, int64, error) {
	where := "WHERE 1=1"
	args := []any{}
	add := func(expr string, v any) { args = append(args, v); where += fmt.Sprintf(" AND "+expr, len(args)) }
	if f.ProductID != nil {
		add("o.product_id=$%d", *f.ProductID)
	}
	if f.SellerID != nil {
		add("o.seller_id=$%d", *f.SellerID)
	}
	if f.WorkspaceID != nil {
		add("o.workspace_id=$%d", *f.WorkspaceID)
	}
	if f.OwnerID != nil {
		add("o.owner_id=$%d", *f.OwnerID)
	}
	if f.AssignedUserID != nil {
		// Buyer reads follow the same live grant as conversation access: the
		// account must still be an active buyer and the source must still be
		// active and ingested. Administrators use WorkspaceID and keep archive
		// visibility.
		add("EXISTS (SELECT 1 FROM source_assignments sa JOIN users u ON u.id=sa.buyer_id AND u.active AND u.role='buyer' JOIN telegram_sources ts ON ts.workspace_id=o.workspace_id AND ts.id=o.source_id AND ts.is_active AND ts.deleted_at IS NULL AND ts.ingestion_status='active' WHERE sa.workspace_id=o.workspace_id AND sa.source_id=o.source_id AND sa.buyer_id=$%d)", *f.AssignedUserID)
	}
	if f.Brand != "" {
		add("o.brand ILIKE $%d", "%"+f.Brand+"%")
	}
	if f.Model != "" {
		add("o.model ILIKE $%d", "%"+f.Model+"%")
	}
	if f.Condition != "" {
		add("o.condition=$%d", f.Condition)
	}
	if f.Category != "" {
		add("p.category=$%d", f.Category)
	}
	if f.Search != "" {
		searchTerm := "%" + strings.TrimSpace(f.Search) + "%"
		args = append(args, searchTerm)
		idx := len(args)
		where += fmt.Sprintf(" AND (p.name ILIKE $%d OR o.brand ILIKE $%d OR o.model ILIKE $%d OR o.seller_city ILIKE $%d OR o.seller_area ILIKE $%d OR o.price_raw ILIKE $%d)", idx, idx, idx, idx, idx, idx)
	}
	if f.ListingStatus == "active" {
		where += " AND " + eligibleOffer
	} else if f.ListingStatus != "" {
		add("o.listing_status=$%d", f.ListingStatus)
	}
	if f.MinPrice != nil {
		add(moneySQL+">=$%d", *f.MinPrice)
	}
	if f.MaxPrice != nil {
		add(moneySQL+"<=$%d", *f.MaxPrice)
	}
	var total int64
	if err := r.db.Pool.QueryRow(ctx, "SELECT COUNT(*) FROM offers o LEFT JOIN products p ON p.id=o.product_id "+where, args...).Scan(&total); err != nil {
		return nil, 0, err
	}
	order := "ORDER BY COALESCE(o.source_published_at,o.created_at) DESC,o.id ASC"
	switch f.SortBy {
	case domain.SortByLowestPrice:
		order = "ORDER BY " + moneySQL + " ASC NULLS LAST,o.id ASC"
	case domain.SortByHighestPrice:
		order = "ORDER BY " + moneySQL + " DESC NULLS LAST,o.id ASC"
	case domain.SortByConfidence:
		order = "ORDER BY o.extraction_confidence DESC,o.id ASC"
	}
	query := offerJSON + where + " " + order
	if !f.Unbounded {
		if f.Limit <= 0 {
			f.Limit = 20
		}
		if f.Offset < 0 {
			f.Offset = 0
		}
		args = append(args, f.Limit, f.Offset)
		query += fmt.Sprintf(" LIMIT $%d OFFSET $%d", len(args)-1, len(args))
	}
	rows, err := r.db.Pool.Query(ctx, query, args...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	offers := []domain.Offer{}
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return nil, 0, err
		}
		var o domain.Offer
		if err = json.Unmarshal(raw, &o); err != nil {
			return nil, 0, err
		}
		offers = append(offers, o)
	}
	return offers, total, rows.Err()
}

// GetByIDForUser applies the same live source grant used by list queries. A
// revoked assignment cannot retain detail access through a direct ID.
func (r *OfferRepo) GetByIDForUser(ctx context.Context, id, userID uuid.UUID) (*domain.Offer, error) {
	var raw []byte
	err := r.db.Pool.QueryRow(ctx, offerJSON+`WHERE o.id=$1 AND EXISTS (SELECT 1 FROM source_assignments sa JOIN users u ON u.id=sa.buyer_id AND u.active AND u.role='buyer' JOIN telegram_sources ts ON ts.workspace_id=o.workspace_id AND ts.id=o.source_id AND ts.is_active AND ts.deleted_at IS NULL AND ts.ingestion_status='active' WHERE sa.workspace_id=o.workspace_id AND sa.source_id=o.source_id AND sa.buyer_id=$2)`, id, userID).Scan(&raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var o domain.Offer
	err = json.Unmarshal(raw, &o)
	return &o, err
}
func (r *OfferRepo) GetActiveOffersByProductID(ctx context.Context, id uuid.UUID) ([]domain.Offer, error) {
	o, _, err := r.List(ctx, OfferFilter{ProductID: &id, ListingStatus: "active", Unbounded: true})
	return o, err
}
func (r *OfferRepo) RecordPriceObservation(ctx context.Context, o *domain.PriceObservation) error {
	if o.ID == uuid.Nil {
		o.ID = uuid.New()
	}
	_, err := r.db.Pool.Exec(ctx, `INSERT INTO price_observations(id,product_id,offer_id,price_amount,price_currency,observed_at) VALUES($1,$2,$3,$4,$5,$6)`, o.ID, o.ProductID, o.OfferID, o.PriceAmount, o.PriceCurrency, o.ObservedAt)
	return err
}
func (r *OfferRepo) CountTotalActive(ctx context.Context) (int64, error) {
	var n int64
	err := r.db.Pool.QueryRow(ctx, "SELECT COUNT(*) FROM offers o WHERE "+eligibleOffer).Scan(&n)
	return n, err
}

// RetireMissing withdraws items absent from the current item set and
// invalidates every match, draft and queued private effect derived from them.
// A same-second revision with a different item set is ambiguous, so it is
// withdrawn and routed to review rather than applied by arrival order.
func (r *OfferRepo) RetireMissing(ctx context.Context, source string, revision time.Time, keys []string) error {
	return r.RetireMissingReason(ctx, source, revision, keys, "listing_item_withdrawn")
}

func (r *OfferRepo) RetireMissingReason(ctx context.Context, source string, revision time.Time, keys []string, reason string) error {
	if source == "" {
		return fmt.Errorf("source message is required")
	}
	if revision.IsZero() {
		revision = time.Unix(0, 0).UTC()
	}
	digest := retirementDigest(reason, revision, keys)
	tx, err := r.db.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1,0))", source); err != nil {
		return err
	}
	var currentRevision time.Time
	var currentDigest, currentStatus string
	err = tx.QueryRow(ctx, `SELECT revision_at,content_digest,status FROM source_message_revisions WHERE source_message_id=$1 FOR UPDATE`, source).
		Scan(&currentRevision, &currentDigest, &currentStatus)
	found := err == nil
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	if found && currentRevision.After(revision) {
		return tx.Commit(ctx)
	}
	if found && currentRevision.Equal(revision) {
		if currentDigest == digest && currentStatus == "applied" {
			return tx.Commit(ctx)
		}
		if err = markMessageReviewTx(ctx, tx, source, "ambiguous_same_second_revision"); err != nil {
			return err
		}
		return commitMessageRevision(ctx, tx, source, revision, digest, "review", "ambiguous_same_second_revision")
	}
	// Legacy rows may predate the SQL watermark. An item stamped at the same
	// second as this empty or reduced revision cannot be proven absent.
	var sameSecond bool
	if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM offers WHERE source_message_id=$1 AND source_revision_at=$2 AND NOT(source_item_key=ANY($3::text[])))`, source, revision, keys).Scan(&sameSecond); err != nil {
		return err
	}
	if sameSecond {
		if err = markMessageReviewTx(ctx, tx, source, "ambiguous_same_second_revision"); err != nil {
			return err
		}
		return commitMessageRevision(ctx, tx, source, revision, digest, "review", "ambiguous_same_second_revision")
	}
	rows, err := tx.Query(ctx, `UPDATE offers SET listing_status='expired',source_revision_at=$2,updated_at=NOW()
		WHERE source_message_id=$1 AND source_revision_at<$2 AND NOT(source_item_key=ANY($3::text[]))
		  AND listing_status<>'expired' RETURNING id`, source, revision, keys)
	if err != nil {
		return err
	}
	var retired []uuid.UUID
	for rows.Next() {
		var id uuid.UUID
		if err = rows.Scan(&id); err != nil {
			rows.Close()
			return err
		}
		retired = append(retired, id)
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return err
	}
	if err = invalidateDerivativesTx(ctx, tx, retired, reason); err != nil {
		return err
	}
	return commitMessageRevision(ctx, tx, source, revision, digest, "applied", "")
}

// RetireExpired withdraws listings whose own validity elapsed and invalidates
// their derived matches and drafts. It is idempotent and bounded so a large
// backlog cannot hold a maintenance transaction open indefinitely.
func (r *OfferRepo) RetireExpired(ctx context.Context) (int64, error) {
	tx, err := r.db.Pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)
	rows, err := tx.Query(ctx, `SELECT id FROM offers
		WHERE listing_status='active'
		  AND ((expiration_date IS NOT NULL AND expiration_date<=NOW())
		    OR (listing_expires_at IS NOT NULL AND listing_expires_at<=NOW()))
		ORDER BY id LIMIT 500 FOR UPDATE`)
	if err != nil {
		return 0, err
	}
	var ids []uuid.UUID
	for rows.Next() {
		var id uuid.UUID
		if err = rows.Scan(&id); err != nil {
			rows.Close()
			return 0, err
		}
		ids = append(ids, id)
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return 0, err
	}
	if len(ids) > 0 {
		if _, err = tx.Exec(ctx, `UPDATE offers SET listing_status='expired',updated_at=NOW() WHERE id=ANY($1::uuid[])`, ids); err != nil {
			return 0, err
		}
		if err = invalidateDerivativesTx(ctx, tx, ids, "listing_expired"); err != nil {
			return 0, err
		}
	}
	if err = tx.Commit(ctx); err != nil {
		return 0, err
	}
	return int64(len(ids)), nil
}

func retirementDigest(reason string, revision time.Time, keys []string) string {
	sorted := append([]string(nil), keys...)
	sort.Strings(sorted)
	body, _ := json.Marshal([]any{"retire", reason, revision.UTC().UnixNano(), sorted})
	return fmt.Sprintf("%x", sha256.Sum256(body))
}

func commitMessageRevision(ctx context.Context, tx pgx.Tx, source string, revision time.Time, digest, status, reason string) error {
	return commitMessageRevisionWithRawKey(ctx, tx, source, revision, digest, "", status, reason)
}

func commitMessageRevisionWithRawKey(ctx context.Context, tx pgx.Tx, source string, revision time.Time, digest, rawRevisionKey, status, reason string) error {
	_, err := tx.Exec(ctx, `INSERT INTO source_message_revisions(source_message_id,workspace_id,revision_at,content_digest,raw_revision_key,status,review_reason,committed_at)
		VALUES($1,$2,$3,$4,$5,$6,$7,NOW())
		ON CONFLICT(source_message_id) DO UPDATE SET revision_at=EXCLUDED.revision_at,content_digest=EXCLUDED.content_digest,
		  raw_revision_key=EXCLUDED.raw_revision_key,status=EXCLUDED.status,review_reason=EXCLUDED.review_reason,committed_at=NOW(),updated_at=NOW()`,
		source, domain.WorkspaceID, revision, digest, rawRevisionKey, status, reason)
	if err != nil {
		return err
	}
	return tx.Commit(ctx)
}
