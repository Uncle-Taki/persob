package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/perso/perso-mind/internal/domain"
)

// ListingRevision is one complete Telegram message revision. Every item,
// retirement, match decision and supervised draft intent is committed together
// or not at all.
type ListingRevision struct {
	SourceMessageID string
	RevisionAt      time.Time
	// RawRevisionKey binds the SQL watermark to the exact Telegram payload that
	// Mongo dispatched. Empty is retained for legacy/internal callers only.
	RawRevisionKey string
	Items          []*domain.Offer
	Matches        []*domain.OfferMatchResult
	Drafts         []*domain.Conversation
}

type ListingRevisionResult struct {
	// Applied is true only when this call committed a newer revision.
	Applied bool
	// Replay is true when the exact revision was already committed.
	Replay bool
	// Stale is true when an older revision arrived after a newer one.
	Stale bool
	// Ambiguous is true when two different bodies claimed the same second. The
	// existing items are withdrawn and queued for review.
	Ambiguous bool
	// Retired is true when a completed recovery crawl durably retired this
	// source message and the raw revision is not a legitimate newer revision or
	// later observation.
	Retired bool
}

// ApplyListingRevision is the only ingestion write path for a seller message.
// It fences the message revision in PostgreSQL before touching items, so a
// replay cannot duplicate matches or drafts, an older delivery cannot overwrite
// a newer one, and a mid-write failure rolls back the watermark with the data.
func (r *OfferRepo) ApplyListingRevision(ctx context.Context, rev *ListingRevision) (*ListingRevisionResult, error) {
	result := &ListingRevisionResult{}
	if rev == nil || rev.SourceMessageID == "" {
		return nil, fmt.Errorf("source message is required")
	}
	if rev.RevisionAt.IsZero() {
		rev.RevisionAt = time.Unix(0, 0).UTC()
	}
	for _, item := range rev.Items {
		if item == nil {
			return nil, fmt.Errorf("nil listing item")
		}
		item.SourceMessageID = rev.SourceMessageID
		item.SourceRevisionAt = rev.RevisionAt
		if err := prepareOffer(item); err != nil {
			return nil, err
		}
	}
	digest := revisionDigest(rev)
	tx, err := r.db.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1,0))", rev.SourceMessageID); err != nil {
		return nil, err
	}

	var currentRevision time.Time
	var currentDigest, currentStatus string
	err = tx.QueryRow(ctx, `SELECT revision_at,content_digest,status FROM source_message_revisions WHERE source_message_id=$1 FOR UPDATE`, rev.SourceMessageID).
		Scan(&currentRevision, &currentDigest, &currentStatus)
	found := err == nil
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return nil, err
	}
	var retiredRevision, retiredAt time.Time
	err = tx.QueryRow(ctx, `SELECT retired_revision_at,retired_at FROM source_message_retirements WHERE source_message_id=$1 FOR UPDATE`, rev.SourceMessageID).
		Scan(&retiredRevision, &retiredAt)
	hasRetirement := err == nil
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return nil, err
	}
	if hasRetirement && !rev.RevisionAt.After(retiredRevision) {
		// A completed recovery crawl proved this message absent. Only a durable
		// observation by a crawl created after retirement can re-open the exact
		// revision; an identical or older raw replay must never resurrect it.
		var reobserved bool
		if err = tx.QueryRow(ctx, `SELECT EXISTS(
			SELECT 1 FROM source_crawl_observations obs
			JOIN source_crawls c ON c.id=obs.crawl_id
			WHERE obs.source_message_id=$1 AND c.workspace_id=$2 AND c.created_at>= $3)`,
			rev.SourceMessageID, domain.WorkspaceID, retiredAt).Scan(&reobserved); err != nil {
			return nil, err
		}
		if !reobserved {
			result.Stale = true
			result.Retired = true
			return result, tx.Commit(ctx)
		}
	}
	if found {
		if currentRevision.After(rev.RevisionAt) {
			result.Stale = true
			return result, tx.Commit(ctx)
		}
		if currentRevision.Equal(rev.RevisionAt) {
			if currentStatus == "review" {
				result.Ambiguous = true
				return result, tx.Commit(ctx)
			}
			if currentDigest == digest {
				// Re-apply the same immutable revision so a previous call that
				// dropped a derived row can converge. Every write below is
				// idempotent for an identical revision.
				result.Replay = true
			} else {
				if err = markMessageReviewTx(ctx, tx, rev.SourceMessageID, "ambiguous_same_second_revision"); err != nil {
					return nil, err
				}
				if err = commitMessageRevisionWithRawKey(ctx, tx, rev.SourceMessageID, rev.RevisionAt, digest, rev.RawRevisionKey, "review", "ambiguous_same_second_revision"); err != nil {
					return nil, err
				}
				result.Ambiguous = true
				return result, nil
			}
		}
	}

	existing, err := existingMessageItemsTx(ctx, tx, rev.SourceMessageID)
	if err != nil {
		return nil, err
	}
	itemHashes := make(map[string]string, len(rev.Items))
	for _, item := range rev.Items {
		itemHashes[item.SourceItemKey] = item.ContentHash
	}
	for key, old := range existing {
		if old.revision.After(rev.RevisionAt) {
			result.Stale = true
			return result, tx.Commit(ctx)
		}
		if old.revision.Equal(rev.RevisionAt) {
			hash, stillPresent := itemHashes[key]
			if !stillPresent || hash != old.hash {
				if err = markMessageReviewTx(ctx, tx, rev.SourceMessageID, "ambiguous_same_second_revision"); err != nil {
					return nil, err
				}
				if err = commitMessageRevisionWithRawKey(ctx, tx, rev.SourceMessageID, rev.RevisionAt, digest, rev.RawRevisionKey, "review", "ambiguous_same_second_revision"); err != nil {
					return nil, err
				}
				result.Ambiguous = true
				return result, nil
			}
		}
	}

	intentIDs := make([]uuid.UUID, len(rev.Items))
	for i, item := range rev.Items {
		intentIDs[i] = item.ID
	}
	storedIDs := make(map[uuid.UUID]uuid.UUID, len(rev.Items))
	for i, item := range rev.Items {
		outcome, err := upsertOfferTx(ctx, tx, item)
		if err != nil {
			return nil, err
		}
		if outcome.Ambiguous {
			return nil, fmt.Errorf("revision changed while applying %s", rev.SourceMessageID)
		}
		if !outcome.Applied {
			return nil, fmt.Errorf("item %s did not apply despite a newer message revision", item.SourceItemKey)
		}
		storedIDs[intentIDs[i]] = item.ID
	}

	itemsByID := make(map[uuid.UUID]*domain.Offer, len(rev.Items))
	for _, item := range rev.Items {
		itemsByID[item.ID] = item
	}
	for _, match := range rev.Matches {
		if match == nil {
			continue
		}
		if stored, ok := storedIDs[match.OfferID]; ok {
			match.OfferID = stored
		}
		offer, ok := itemsByID[match.OfferID]
		if !ok {
			return nil, fmt.Errorf("match references an offer outside revision %s", rev.SourceMessageID)
		}
		if offer.ProductID == nil {
			return nil, fmt.Errorf("match references an offer without a catalog product")
		}
		match.ProductID = *offer.ProductID
		if err = upsertMatchTx(ctx, tx, match); err != nil {
			return nil, err
		}
	}
	for _, draft := range rev.Drafts {
		if draft == nil {
			continue
		}
		if draft.OfferID == nil {
			return nil, fmt.Errorf("draft intent has no offer identity")
		}
		if stored, ok := storedIDs[*draft.OfferID]; ok {
			draft.OfferID = &stored
		}
		if _, ok := itemsByID[*draft.OfferID]; !ok {
			return nil, fmt.Errorf("draft references an offer outside revision %s", rev.SourceMessageID)
		}
		if err = createDraftTx(ctx, tx, draft); err != nil {
			return nil, err
		}
	}

	keys := make([]string, 0, len(rev.Items))
	for _, item := range rev.Items {
		keys = append(keys, item.SourceItemKey)
	}
	rows, err := tx.Query(ctx, `UPDATE offers SET listing_status='expired',source_revision_at=$2,updated_at=NOW()
		WHERE source_message_id=$1 AND source_revision_at<$2 AND NOT(source_item_key=ANY($3::text[]))
		  AND listing_status<>'expired' RETURNING id`, rev.SourceMessageID, rev.RevisionAt, keys)
	if err != nil {
		return nil, err
	}
	var retired []uuid.UUID
	for rows.Next() {
		var id uuid.UUID
		if err = rows.Scan(&id); err != nil {
			rows.Close()
			return nil, err
		}
		retired = append(retired, id)
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return nil, err
	}
	if err = invalidateDerivativesTx(ctx, tx, retired, "listing_item_withdrawn"); err != nil {
		return nil, err
	}
	if hasRetirement {
		// Either a newer revision or a later durable observation superseded the
		// recovery tombstone. Clear it atomically with the revision commit.
		if _, err = tx.Exec(ctx, `DELETE FROM source_message_retirements WHERE source_message_id=$1`, rev.SourceMessageID); err != nil {
			return nil, err
		}
	}
	if err = commitMessageRevisionWithRawKey(ctx, tx, rev.SourceMessageID, rev.RevisionAt, digest, rev.RawRevisionKey, "applied", ""); err != nil {
		return nil, err
	}
	result.Applied = !result.Replay
	return result, nil
}

type existingMessageItem struct {
	revision time.Time
	hash     string
}

func existingMessageItemsTx(ctx context.Context, tx pgx.Tx, sourceMessageID string) (map[string]existingMessageItem, error) {
	rows, err := tx.Query(ctx, `SELECT source_item_key,source_revision_at,content_hash FROM offers WHERE source_message_id=$1`, sourceMessageID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := map[string]existingMessageItem{}
	for rows.Next() {
		var key string
		var item existingMessageItem
		if err = rows.Scan(&key, &item.revision, &item.hash); err != nil {
			return nil, err
		}
		items[key] = item
	}
	return items, rows.Err()
}

func revisionDigest(rev *ListingRevision) string {
	type itemDigest struct {
		Key  string `json:"key"`
		Hash string `json:"hash"`
	}
	items := make([]itemDigest, 0, len(rev.Items))
	for _, item := range rev.Items {
		items = append(items, itemDigest{Key: item.SourceItemKey, Hash: item.ContentHash})
	}
	sort.Slice(items, func(i, j int) bool { return items[i].Key < items[j].Key })
	body, _ := json.Marshal([]any{"revision", rev.SourceMessageID, rev.RevisionAt.UTC().UnixNano(), rev.RawRevisionKey, items})
	return fmt.Sprintf("%x", sha256.Sum256(body))
}

func upsertMatchTx(ctx context.Context, tx pgx.Tx, res *domain.OfferMatchResult) error {
	if res.ID == uuid.Nil {
		res.ID = uuid.New()
	}
	if res.CreatedAt.IsZero() {
		res.CreatedAt = time.Now().UTC()
	}
	matchedJSON, err := json.Marshal(res.MatchedAttributes)
	if err != nil {
		return fmt.Errorf("marshal matched attributes: %w", err)
	}
	unmatchedJSON, err := json.Marshal(res.UnmatchedAttributes)
	if err != nil {
		return fmt.Errorf("marshal unmatched attributes: %w", err)
	}
	if res.Decision == "" {
		res.Decision = "eligible"
	}
	err = tx.QueryRow(ctx, `
		INSERT INTO offer_match_results (
			id, offer_id, interest_id, user_id, product_id, match_score, match_explanation,
			matched_attributes, unmatched_attributes, created_at, decision, decision_reason,
			offer_revision_at, offer_content_hash, interest_version
		) VALUES (
			$1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12,
			(SELECT source_revision_at FROM offers WHERE id=$2),
			(SELECT content_hash FROM offers WHERE id=$2),
			(SELECT version FROM interests WHERE id=$3)
		) ON CONFLICT(offer_id,user_id) DO UPDATE SET
		  interest_id=EXCLUDED.interest_id,product_id=EXCLUDED.product_id,
		  match_score=EXCLUDED.match_score,match_explanation=EXCLUDED.match_explanation,
		  matched_attributes=EXCLUDED.matched_attributes,unmatched_attributes=EXCLUDED.unmatched_attributes,
		  decision=EXCLUDED.decision,decision_reason=EXCLUDED.decision_reason,
		  offer_revision_at=EXCLUDED.offer_revision_at,offer_content_hash=EXCLUDED.offer_content_hash,
		  interest_version=EXCLUDED.interest_version,invalidated_at=NULL,invalidated_reason=''
		RETURNING id,created_at`,
		res.ID, res.OfferID, res.InterestID, res.UserID, res.ProductID,
		res.MatchScore, res.MatchExplanation, matchedJSON, unmatchedJSON, res.CreatedAt,
		res.Decision, res.DecisionReason,
	).Scan(&res.ID, &res.CreatedAt)
	if err != nil {
		return fmt.Errorf("create offer match result: %w", err)
	}
	return nil
}

func createDraftTx(ctx context.Context, tx pgx.Tx, c *domain.Conversation) error {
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
	missingJSON, _ := json.Marshal(c.MissingFields)
	collectedJSON, _ := json.Marshal(c.CollectedData)
	_, err := tx.Exec(ctx, `
		INSERT INTO conversations (
			id, offer_id, seller_id, product_id, state, consent_granted,
			approved_by_user_id, approved_at, questions_asked_count, max_questions,
			missing_fields, collected_data, notes,owner_id,draft_key,origin_key,purpose
		) VALUES (
			$1, $2, $3, $4, $5, $6,
			$7, $8, $9, $10,
			$11, $12, $13,$14,NULLIF($15,''),NULLIF($16,''),$17
		) ON CONFLICT DO NOTHING`,
		c.ID, c.OfferID, c.SellerID, c.ProductID, c.State, c.ConsentGranted,
		c.ApprovedByUserID, c.ApprovedAt, c.QuestionsAskedCount, c.MaxQuestions,
		missingJSON, collectedJSON, c.Notes, c.OwnerID, c.DraftKey, c.OriginKey, c.Purpose)
	return err
}
