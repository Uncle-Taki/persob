package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"math/big"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/policy"
)

type ShortlistRepo struct {
	db *DB
}

func NewShortlistRepo(db *DB) *ShortlistRepo {
	return &ShortlistRepo{db: db}
}

// Build creates one deterministic shortlist for a confirmed requirement
// version. Only live, currently eligible offers reach a cohort; incompatible
// pack sizes, currencies and price bases are reported separately, never mixed
// into a median. The run and its owner-inbox notification are written together.
func (r *ShortlistRepo) Build(ctx context.Context, ownerID, requirementID uuid.UUID) (*domain.ShortlistRun, error) {
	var version int
	var productID, interestID *uuid.UUID
	var activatedVersion *int64
	err := r.db.Pool.QueryRow(ctx, `SELECT v.version,v.product_id,v.activated_interest_id,v.activated_interest_version
		FROM owner_requirements r
		JOIN owner_requirement_versions v ON v.requirement_id=r.id AND v.version=r.confirmed_version
		JOIN users u ON u.id=r.owner_id AND u.active=true AND u.role='buyer'
		WHERE r.id=$1 AND r.owner_id=$2 AND r.confirmed_version IS NOT NULL AND v.status='confirmed'`,
		requirementID, ownerID).Scan(&version, &productID, &interestID, &activatedVersion)
	if err != nil {
		if err == pgx.ErrNoRows {
			return nil, fmt.Errorf("confirmed requirement not found")
		}
		return nil, err
	}
	if productID == nil || interestID == nil || activatedVersion == nil {
		return nil, fmt.Errorf("confirmed requirement has no activated interest")
	}
	var interest domain.Interest
	var currentVersion int64
	var requiredRaw []byte
	if err = r.db.Pool.QueryRow(ctx, `SELECT id,user_id,product_id,version,max_price_amount,price_basis,min_quantity,
		COALESCE(preferred_city,''),required_attributes,buy_enabled
		FROM interests WHERE id=$1 AND user_id=$2`, *interestID, ownerID).
		Scan(&interest.ID, &interest.UserID, &interest.ProductID, &currentVersion, &interest.MaxPriceAmount,
			&interest.PriceBasis, &interest.MinQuantity, &interest.PreferredCity, &requiredRaw, &interest.BuyEnabled); err != nil {
		return nil, err
	}
	interest.RequiredAttributes = requiredRaw
	interest.Version = currentVersion
	run := &domain.ShortlistRun{ID: uuid.New(), OwnerID: ownerID, RequirementID: requirementID,
		RequirementVersion: version, SnapshotInterestVersion: currentVersion,
		Items: []domain.ShortlistItem{}, Alternatives: []domain.ShortlistCohort{}}
	if !interest.BuyEnabled || currentVersion != *activatedVersion {
		run.Abstained = true
		run.Reason = "requirement changed after confirmation; confirm the current version"
		return r.persist(ctx, run)
	}

	rows, err := r.db.Pool.Query(ctx, `SELECT to_jsonb(o),COALESCE(o.content_hash,'')
		FROM interests i
		JOIN offers o ON o.product_id=i.product_id
		JOIN users u ON u.id=i.user_id AND u.active AND u.role='buyer'
		JOIN source_assignments sa ON sa.workspace_id=o.workspace_id AND sa.source_id=o.source_id AND sa.buyer_id=i.user_id
		JOIN telegram_sources ts ON ts.workspace_id=o.workspace_id AND ts.id=o.source_id
		WHERE i.id=$1 AND i.user_id=$2 AND i.buy_enabled=true
		  AND o.review_required_at IS NULL AND `+eligibleOffer+`
		  AND ts.is_active AND ts.deleted_at IS NULL AND ts.ingestion_status='active'
		  AND ts.reconciliation_required_at IS NULL
		  AND NOT EXISTS(SELECT 1 FROM seller_profiles sp WHERE sp.seller_id=o.seller_id AND (sp.opted_out OR sp.cooldown_until>NOW()))
		  AND NOT EXISTS(SELECT 1 FROM seller_claims sc
		      JOIN conversations c ON c.id=sc.conversation_id
		      WHERE sc.offer_id=o.id AND sc.owner_id=$2 AND sc.field='availability'
		        AND sc.status='approved' AND NOT sc.conflict AND sc.value_text='unavailable'
		        AND (sc.expires_at IS NULL OR sc.expires_at>NOW())
		        AND (sc.listing_revision IS NULL OR sc.listing_revision=o.source_revision_at)
		        AND c.owner_id=$2)
		ORDER BY o.id`, *interestID, ownerID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var offers []domain.Offer
	for rows.Next() {
		var raw []byte
		var contentHash string
		if err = rows.Scan(&raw, &contentHash); err != nil {
			return nil, err
		}
		var offer domain.Offer
		if err = json.Unmarshal(raw, &offer); err != nil {
			return nil, err
		}
		offer.ContentHash = contentHash
		offers = append(offers, offer)
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}

	type cohortData struct {
		key    string
		items  []domain.ShortlistItem
		prices []int64
	}
	cohorts := map[string]*cohortData{}
	var unknown []domain.ShortlistItem
	for _, offer := range offers {
		assessment := policy.EvaluateInterest(interest, &offer)
		if assessment.Decision == policy.DecisionExcluded {
			continue
		}
		if offer.ProductID == nil || offer.SourceID == nil {
			continue
		}
		key := cohortKey(&offer)
		item := domain.ShortlistItem{
			OfferID: offer.ID, ProductID: *offer.ProductID, SellerID: offer.SellerID,
			PriceAmount: offer.PriceAmount, Currency: offer.PriceCurrency, PriceBasis: offer.PriceBasis,
			PackSize: offer.PackSize, Quantity: offer.Quantity,
			Evidence: domain.ShortlistEvidence{OfferID: offer.ID, SourceMessageID: offer.SourceMessageID,
				SourceItemKey: offer.SourceItemKey, RevisionAt: offer.SourceRevisionAt,
				ContentHash: offer.ContentHash, SellerID: offer.SellerID, SellerCity: offer.SellerCity},
		}
		if assessment.Decision == policy.DecisionUnknown {
			item.ClarificationRequired = true
			item.Rationale = assessment.Reason
			item.Unknowns = []string{assessment.Reason}
			unknown = append(unknown, item)
			continue
		}
		if unit, ok := unitPriceToman(&offer); ok {
			item.UnitPriceToman = &unit
			c := cohorts[key]
			if c == nil {
				c = &cohortData{key: key}
				cohorts[key] = c
			}
			c.items = append(c.items, item)
			c.prices = append(c.prices, unit)
		} else {
			item.ClarificationRequired = true
			item.Rationale = "price terms are unknown or not comparable"
			item.Unknowns = []string{"price_basis", "currency_or_pack"}
			unknown = append(unknown, item)
		}
	}
	if len(cohorts) == 0 {
		run.Abstained = true
		run.Reason = "no live eligible offer has comparable price terms"
		run.Items = append(run.Items, unknown...)
		if len(unknown) > 0 {
			run.Uncertainty = fmt.Sprintf("%d offer(s) have unknown price terms", len(unknown))
		}
		return r.persist(ctx, run)
	}
	ordered := make([]*cohortData, 0, len(cohorts))
	for _, c := range cohorts {
		ordered = append(ordered, c)
	}
	sort.Slice(ordered, func(i, j int) bool {
		if len(ordered[i].items) != len(ordered[j].items) {
			return len(ordered[i].items) > len(ordered[j].items)
		}
		return ordered[i].key < ordered[j].key
	})
	best := ordered[0]
	run.CohortKey = best.key
	run.SampleSize = len(best.items)
	for _, c := range ordered {
		median := medianInt64(c.prices)
		reason := "comparable cohort"
		if c.key == best.key {
			reason = "selected comparable cohort"
		}
		run.Alternatives = append(run.Alternatives, domain.ShortlistCohort{Key: c.key,
			SampleSize: len(c.items), PricedSize: len(c.prices), MedianToman: &median, Reason: reason})
	}
	if len(best.items) < 2 {
		run.Abstained = true
		run.Reason = "comparable sample is too small for a shortlist"
		run.Uncertainty = fmt.Sprintf("only %d comparable offer(s)", len(best.items))
		return r.persist(ctx, run)
	}
	offerByID := map[uuid.UUID]*domain.Offer{}
	for i := range offers {
		offerByID[offers[i].ID] = &offers[i]
	}
	sort.Slice(best.items, func(i, j int) bool {
		a, b := best.items[i], best.items[j]
		cmp := compareUnitPrice(offerByID[a.OfferID], offerByID[b.OfferID])
		if cmp != 0 {
			return cmp < 0
		}
		if a.SellerID != b.SellerID {
			return a.SellerID < b.SellerID
		}
		return a.OfferID.String() < b.OfferID.String()
	})
	median := medianInt64(best.prices)
	lowestOffer := offerByID[best.items[0].OfferID]
	tiedLowest := 0
	for i := range best.items {
		if compareUnitPrice(offerByID[best.items[i].OfferID], lowestOffer) == 0 {
			tiedLowest++
		}
	}
	for i := range best.items {
		item := &best.items[i]
		isLowest := compareUnitPrice(offerByID[item.OfferID], lowestOffer) == 0
		switch {
		case isLowest && tiedLowest > 1:
			item.Rank = 1
			item.Tied = true
			item.Rationale = "tied lowest unit price in the comparable cohort"
		case isLowest:
			item.Rank = 1
			item.Rationale = "lowest unit price in the comparable cohort"
		default:
			item.Rank = i + 1
			if median > 0 {
				delta := new(big.Int).Sub(big.NewInt(*item.UnitPriceToman), big.NewInt(median))
				delta.Mul(delta, big.NewInt(100))
				delta.Quo(delta, big.NewInt(median))
				item.Rationale = fmt.Sprintf("%s%% above the cohort median", delta.String())
			} else {
				item.Rationale = "above the cohort median"
			}
		}
	}
	run.Items = append(run.Items, best.items...)
	run.Items = append(run.Items, unknown...)
	if tiedLowest > 1 {
		run.Uncertainty = "the lowest unit price is tied; no unique best offer"
	}
	if len(unknown) > 0 {
		if run.Uncertainty != "" {
			run.Uncertainty += "; "
		}
		run.Uncertainty += fmt.Sprintf("%d offer(s) excluded from ranking for unknown price terms", len(unknown))
	}
	if len(ordered) > 1 {
		if run.Uncertainty != "" {
			run.Uncertainty += "; "
		}
		run.Uncertainty += fmt.Sprintf("%d incompatible cohort(s) reported separately", len(ordered)-1)
	}
	return r.persist(ctx, run)
}

func cohortKey(o *domain.Offer) string {
	basis := strings.ToLower(strings.TrimSpace(o.PriceBasis))
	if basis == "" {
		basis = "unknown"
	}
	currency := string(o.PriceCurrency)
	if currency == "" {
		currency = "unknown"
	}
	pack := "0"
	switch basis {
	case "pack", "box", "carton":
		if o.PackSize == nil || *o.PackSize <= 0 {
			pack = "unknown"
		} else {
			pack = fmt.Sprint(*o.PackSize)
		}
	case "total":
		if o.Quantity <= 0 {
			pack = "unknown"
		} else {
			pack = fmt.Sprint(o.Quantity)
		}
	}
	if o.PriceAmount == nil {
		currency = "unknown"
	}
	return currency + "|" + basis + "|" + pack
}

func unitPriceToman(o *domain.Offer) (int64, bool) {
	ratio, ok := unitPriceRatio(o)
	if !ok {
		return 0, false
	}
	// unitPriceRatio is exact rial per unit; divide by 10 without rounding
	// overflow, then floor for the integer display contract.
	toman := new(big.Rat).Quo(ratio, big.NewRat(10, 1))
	whole := new(big.Int).Quo(toman.Num(), toman.Denom())
	if !whole.IsInt64() {
		return 0, false
	}
	return whole.Int64(), true
}

func unitPriceRatio(o *domain.Offer) (*big.Rat, bool) {
	if o == nil || o.PriceAmount == nil || *o.PriceAmount < 0 {
		return nil, false
	}
	amount := new(big.Int).SetInt64(*o.PriceAmount)
	var units int64
	switch strings.ToLower(strings.TrimSpace(o.PriceBasis)) {
	case "unit":
		units = 1
	case "pack", "box", "carton":
		if o.PackSize == nil || *o.PackSize <= 0 {
			return nil, false
		}
		units = int64(*o.PackSize)
	case "total":
		if o.Quantity <= 0 {
			return nil, false
		}
		units = int64(o.Quantity)
	default:
		return nil, false
	}
	switch o.PriceCurrency {
	case domain.CurrencyToman:
		amount.Mul(amount, big.NewInt(10))
	case domain.CurrencyRial:
	default:
		return nil, false
	}
	return new(big.Rat).SetFrac(amount, big.NewInt(units)), true
}

func compareUnitPrice(a, b *domain.Offer) int {
	ar, aok := unitPriceRatio(a)
	br, bok := unitPriceRatio(b)
	if !aok || !bok {
		if aok == bok {
			return 0
		}
		if aok {
			return -1
		}
		return 1
	}
	return ar.Cmp(br)
}

func toToman(amount int64, currency domain.Currency) (int64, bool) {
	switch currency {
	case domain.CurrencyToman:
		return amount, true
	case domain.CurrencyRial:
		return amount / 10, true
	default:
		return 0, false
	}
}

func medianInt64(values []int64) int64 {
	if len(values) == 0 {
		return 0
	}
	sorted := append([]int64(nil), values...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	mid := len(sorted) / 2
	if len(sorted)%2 == 1 {
		return sorted[mid]
	}
	sum := new(big.Int).Add(big.NewInt(sorted[mid-1]), big.NewInt(sorted[mid]))
	sum.Quo(sum, big.NewInt(2))
	if !sum.IsInt64() {
		return sorted[mid]
	}
	return sum.Int64()
}

func (r *ShortlistRepo) persist(ctx context.Context, run *domain.ShortlistRun) (*domain.ShortlistRun, error) {
	items, _ := json.Marshal(run.Items)
	alternatives, _ := json.Marshal(run.Alternatives)
	tx, err := r.db.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	// Revalidate the snapshot identity under share locks before publishing a
	// result. A confirmation or requirement edit that landed mid-build must not
	// be certified by this run.
	var confirmedVersion, interestVersion int64
	if err = tx.QueryRow(ctx, `SELECT r.confirmed_version,i.version FROM owner_requirements r
		JOIN owner_requirement_versions v ON v.requirement_id=r.id AND v.version=r.confirmed_version AND v.status='confirmed'
		JOIN interests i ON i.id=v.activated_interest_id AND i.user_id=r.owner_id
		WHERE r.id=$1 AND r.owner_id=$2 AND r.confirmed_version IS NOT NULL
		FOR SHARE OF r,v,i`, run.RequirementID, run.OwnerID).Scan(&confirmedVersion, &interestVersion); err != nil {
		if err == pgx.ErrNoRows {
			return nil, fmt.Errorf("requirement changed while building the shortlist; refresh and retry")
		}
		return nil, err
	}
	if int(confirmedVersion) != run.RequirementVersion || interestVersion != run.SnapshotInterestVersion {
		return nil, fmt.Errorf("requirement changed while building the shortlist; refresh and retry")
	}
	if len(run.Items) > 0 {
		expected := map[uuid.UUID]domain.ShortlistItem{}
		ids := make([]uuid.UUID, 0, len(run.Items))
		for _, item := range run.Items {
			expected[item.OfferID] = item
			ids = append(ids, item.OfferID)
		}
		rows, qerr := tx.Query(ctx, `SELECT o.id,o.source_id,o.source_revision_at,
			COALESCE(o.source_message_id,''),COALESCE(o.source_item_key,''),COALESCE(o.content_hash,'')
			FROM offers o
			JOIN telegram_sources ts ON ts.workspace_id=o.workspace_id AND ts.id=o.source_id
			JOIN source_assignments sa ON sa.workspace_id=o.workspace_id AND sa.source_id=o.source_id AND sa.buyer_id=$2
			WHERE o.id=ANY($1::uuid[]) AND o.listing_status='active'
			  AND (o.expiration_date IS NULL OR o.expiration_date>NOW())
			  AND (o.listing_expires_at IS NULL OR o.listing_expires_at>NOW())
			  AND ts.is_active=true AND ts.deleted_at IS NULL AND ts.ingestion_status='active'
			  AND ts.reconciliation_required_at IS NULL
			  AND NOT EXISTS(SELECT 1 FROM seller_profiles sp WHERE sp.seller_id=o.seller_id AND (sp.opted_out OR sp.cooldown_until>NOW()))
			  AND NOT EXISTS(SELECT 1 FROM seller_claims sc JOIN conversations c ON c.id=sc.conversation_id
			      WHERE sc.offer_id=o.id AND sc.owner_id=$2 AND sc.field='availability'
			        AND sc.status='approved' AND NOT sc.conflict AND sc.value_text='unavailable'
			        AND (sc.expires_at IS NULL OR sc.expires_at>NOW())
			        AND (sc.listing_revision IS NULL OR sc.listing_revision=o.source_revision_at)
			        AND c.owner_id=$2)
			FOR SHARE OF o,ts,sa`, ids, run.OwnerID)
		if qerr != nil {
			return nil, qerr
		}
		seen := 0
		for rows.Next() {
			var id, sourceID uuid.UUID
			var revision time.Time
			var messageID, itemKey, hash string
			if qerr = rows.Scan(&id, &sourceID, &revision, &messageID, &itemKey, &hash); qerr != nil {
				rows.Close()
				return nil, qerr
			}
			item, ok := expected[id]
			if !ok || !item.Evidence.RevisionAt.Equal(revision) || item.Evidence.SourceMessageID != messageID ||
				item.Evidence.SourceItemKey != itemKey || item.Evidence.ContentHash != hash {
				rows.Close()
				return nil, fmt.Errorf("offer or source changed while building the shortlist; refresh and retry")
			}
			seen++
		}
		if qerr = rows.Err(); qerr != nil {
			rows.Close()
			return nil, qerr
		}
		rows.Close()
		if seen != len(expected) {
			return nil, fmt.Errorf("offer or source changed while building the shortlist; refresh and retry")
		}
	}
	if err = tx.QueryRow(ctx, `INSERT INTO shortlist_runs(id,owner_id,requirement_id,requirement_version,
		cohort_key,sample_size,abstained,reason,uncertainty,items,alternatives,created_at)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,NOW()) RETURNING created_at`,
		run.ID, run.OwnerID, run.RequirementID, run.RequirementVersion, run.CohortKey, run.SampleSize,
		run.Abstained, run.Reason, run.Uncertainty, items, alternatives).Scan(&run.CreatedAt); err != nil {
		return nil, err
	}
	kind, subject, body := "shortlist_ready", "پیشنهادهای قابل مقایسه آماده است", fmt.Sprintf("%d آگهی در cohort %s", run.SampleSize, run.CohortKey)
	if run.Abstained {
		kind, subject, body = "shortlist_abstained", "شورت‌لیست کافی نیست", run.Reason
	}
	if _, err = tx.Exec(ctx, `INSERT INTO owner_inbox(owner_id,kind,subject,body,requirement_id)
		VALUES($1,$2,$3,$4,$5)`, run.OwnerID, kind, subject, body, run.RequirementID); err != nil {
		return nil, err
	}
	if _, err = tx.Exec(ctx, `INSERT INTO audit_logs(actor_id,action,entity_type,entity_id,payload)
		VALUES($1,'shortlist.built','owner_requirement',$2,$3)`, run.OwnerID.String(), run.RequirementID.String(),
		map[string]any{"version": run.RequirementVersion, "abstained": run.Abstained,
			"cohort": run.CohortKey, "sample_size": run.SampleSize, "items": len(run.Items)}); err != nil {
		return nil, err
	}
	if err = tx.Commit(ctx); err != nil {
		return nil, err
	}
	return run, nil
}
