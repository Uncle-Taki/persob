package analytics

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/storage/postgres"
)

type Engine struct {
	offerRepo     *postgres.OfferRepo
	productRepo   *postgres.ProductRepo
	analyticsRepo *postgres.AnalyticsRepo
}

func NewEngine(
	offerRepo *postgres.OfferRepo,
	productRepo *postgres.ProductRepo,
	analyticsRepo *postgres.AnalyticsRepo,
) *Engine {
	return &Engine{
		offerRepo:     offerRepo,
		productRepo:   productRepo,
		analyticsRepo: analyticsRepo,
	}
}

// CalculateProductStatistics calculates comprehensive statistics for a product based on active offers
func (e *Engine) CalculateProductStatistics(ctx context.Context, productID uuid.UUID) (*domain.PriceStatistics, error) {
	return e.calculateProductStatistics(ctx, productID, nil)
}

func (e *Engine) CalculateProductStatisticsForUser(ctx context.Context, productID, userID uuid.UUID) (*domain.PriceStatistics, error) {
	return e.calculateProductStatistics(ctx, productID, &userID)
}

func (e *Engine) calculateProductStatistics(ctx context.Context, productID uuid.UUID, assignedUser *uuid.UUID) (*domain.PriceStatistics, error) {
	product, err := e.productRepo.GetByID(ctx, productID)
	if err != nil {
		return nil, fmt.Errorf("get product: %w", err)
	}
	if product == nil {
		return nil, fmt.Errorf("product not found: %s", productID)
	}

	var offers []domain.Offer
	if assignedUser == nil {
		offers, err = e.offerRepo.GetActiveOffersByProductID(ctx, productID)
	} else {
		offers, _, err = e.offerRepo.List(ctx, postgres.OfferFilter{ProductID: &productID, ListingStatus: "active", AssignedUserID: assignedUser, Unbounded: true})
	}
	if err != nil {
		return nil, fmt.Errorf("get active offers: %w", err)
	}

	cBasis, cPack := CanonicalBasis(product)
	var prices []int64
	for _, o := range offers {
		if normP, ok := NormalizePriceToBasis(o, cBasis, cPack); ok && normP > 0 {
			prices = append(prices, normP)
		}
	}
	if len(prices) == 0 {
		basisGroups := map[string][]int64{}
		for _, o := range offers {
			if o.PriceAmount != nil && *o.PriceAmount > 0 && o.PriceBasis != "" && o.PriceBasis != "unknown" {
				basisGroups[o.PriceBasis] = append(basisGroups[o.PriceBasis], domain.TomanAmount(*o.PriceAmount, o.PriceCurrency))
			}
		}
		for b, grp := range basisGroups {
			if len(grp) > len(prices) {
				prices = grp
				cBasis = b
			}
		}
	}

	if len(prices) == 0 {
		return &domain.PriceStatistics{
			ProductID:      productID,
			ProductName:    product.Name,
			Currency:       domain.CurrencyToman,
			SampleCount:    0,
			PriceTrend:     "insufficient_data",
			Methodology:    "No confirmed compatible price observations available",
			LastCalculated: time.Now(),
		}, nil
	}

	// Filter outliers using Interquartile Range (IQR)
	cleanPrices := filterOutliersIQR(prices)
	if len(cleanPrices) == 0 {
		cleanPrices = prices
	}

	sort.Slice(cleanPrices, func(i, j int) bool { return cleanPrices[i] < cleanPrices[j] })

	sampleCount := len(cleanPrices)
	minPrice := cleanPrices[0]
	maxPrice := cleanPrices[sampleCount-1]

	var sum int64
	for _, p := range cleanPrices {
		sum += p
	}
	avgPrice := sum / int64(sampleCount)

	var medianPrice int64
	if sampleCount%2 == 1 {
		medianPrice = cleanPrices[sampleCount/2]
	} else {
		medianPrice = (cleanPrices[(sampleCount/2)-1] + cleanPrices[sampleCount/2]) / 2
	}

	priceRange := maxPrice - minPrice

	// Distribution (5 buckets)
	distribution := computeDistribution(cleanPrices, minPrice, maxPrice, 5)

	// Price trend
	trend := determinePriceTrend(offers)

	stats := &domain.PriceStatistics{
		ProductID:      productID,
		ProductName:    product.Name,
		Currency:       domain.CurrencyToman,
		MinPrice:       minPrice,
		MaxPrice:       maxPrice,
		AvgPrice:       avgPrice,
		MedianPrice:    medianPrice,
		PriceRange:     priceRange,
		SampleCount:    sampleCount,
		PriceTrend:     trend,
		Distribution:   distribution,
		Methodology:    "IQR-filtered confirmed seller advertisements in Iranian Toman (IRR_TOMAN)",
		LastCalculated: time.Now(),
	}

	// Scoped buyer calculations must never overwrite the workspace-wide cached
	// aggregate; doing so would leak one buyer's denominator into another view.
	if assignedUser == nil {
		_ = e.analyticsRepo.UpsertAggregate(ctx, stats)
	}

	return stats, nil
}

// ScoreAndRankOffers calculates explainable scores for all offers and sorts them
func (e *Engine) ScoreAndRankOffers(offers []domain.Offer, medianPrice int64, sortBy domain.SortBy) []domain.ScoredOffer {
	scored := make([]domain.ScoredOffer, len(offers))

	for i, o := range offers {
		breakdown := ScoreOffer(o, medianPrice)
		scored[i] = domain.ScoredOffer{
			Offer:          o,
			ScoreBreakdown: breakdown,
		}
	}

	SortScoredOffers(scored, sortBy)
	return scored
}

func SortScoredOffers(scored []domain.ScoredOffer, sortBy domain.SortBy) {
	// Sort
	switch sortBy {
	case domain.SortByBestOffer:
		sort.Slice(scored, func(i, j int) bool {
			if scored[i].ScoreBreakdown.FinalScore == scored[j].ScoreBreakdown.FinalScore {
				return scored[i].Offer.ID.String() < scored[j].Offer.ID.String()
			}
			return scored[i].ScoreBreakdown.FinalScore > scored[j].ScoreBreakdown.FinalScore
		})
	case domain.SortByLowestPrice:
		sort.Slice(scored, func(i, j int) bool {
			p1 := int64(1<<62 - 1)
			if scored[i].Offer.PriceAmount != nil {
				p1 = domain.TomanAmount(*scored[i].Offer.PriceAmount, scored[i].Offer.PriceCurrency)
			}
			p2 := int64(1<<62 - 1)
			if scored[j].Offer.PriceAmount != nil {
				p2 = domain.TomanAmount(*scored[j].Offer.PriceAmount, scored[j].Offer.PriceCurrency)
			}
			return p1 < p2
		})
	case domain.SortByHighestPrice:
		sort.Slice(scored, func(i, j int) bool {
			var p1, p2 int64
			if scored[i].Offer.PriceAmount != nil {
				p1 = domain.TomanAmount(*scored[i].Offer.PriceAmount, scored[i].Offer.PriceCurrency)
			}
			if scored[j].Offer.PriceAmount != nil {
				p2 = domain.TomanAmount(*scored[j].Offer.PriceAmount, scored[j].Offer.PriceCurrency)
			}
			return p1 > p2
		})
	case domain.SortByFreshness, domain.SortByNewest:
		sort.Slice(scored, func(i, j int) bool {
			return scored[i].Offer.CreatedAt.After(scored[j].Offer.CreatedAt)
		})
	case domain.SortByConfidence:
		sort.Slice(scored, func(i, j int) bool {
			return scored[i].Offer.ExtractionConfidence > scored[j].Offer.ExtractionConfidence
		})
	default:
		// Default to Best Offer
		sort.Slice(scored, func(i, j int) bool {
			if scored[i].ScoreBreakdown.FinalScore == scored[j].ScoreBreakdown.FinalScore {
				return scored[i].Offer.ID.String() < scored[j].Offer.ID.String()
			}
			return scored[i].ScoreBreakdown.FinalScore > scored[j].ScoreBreakdown.FinalScore
		})
	}

}

func filterOutliersIQR(prices []int64) []int64 {
	if len(prices) < 4 {
		return prices
	}

	sorted := make([]int64, len(prices))
	copy(sorted, prices)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })

	n := len(sorted)
	q1 := sorted[n/4]
	q3 := sorted[(3*n)/4]
	iqr := q3 - q1

	lowerBound := q1 - int64(1.5*float64(iqr))
	upperBound := q3 + int64(1.5*float64(iqr))

	var clean []int64
	for _, p := range sorted {
		if p >= lowerBound && p <= upperBound {
			clean = append(clean, p)
		}
	}
	return clean
}

func computeDistribution(prices []int64, min, max int64, numBuckets int) []domain.PriceBucket {
	if numBuckets <= 0 || min == max || len(prices) == 0 {
		return []domain.PriceBucket{
			{RangeStart: min, RangeEnd: max, Count: len(prices)},
		}
	}

	step := (max - min) / int64(numBuckets)
	if step == 0 {
		step = 1
	}

	buckets := make([]domain.PriceBucket, numBuckets)
	for i := 0; i < numBuckets; i++ {
		start := min + int64(i)*step
		end := start + step
		if i == numBuckets-1 {
			end = max
		}
		buckets[i] = domain.PriceBucket{
			RangeStart: start,
			RangeEnd:   end,
			Count:      0,
		}
	}

	for _, p := range prices {
		placed := false
		for i := range buckets {
			if (p >= buckets[i].RangeStart && p < buckets[i].RangeEnd) || (i == numBuckets-1 && p <= buckets[i].RangeEnd) {
				buckets[i].Count++
				placed = true
				break
			}
		}
		if !placed && len(buckets) > 0 {
			buckets[len(buckets)-1].Count++
		}
	}

	return buckets
}

func determinePriceTrend(offers []domain.Offer) string {
	if len(offers) < 3 {
		return "insufficient_data"
	}

	now := time.Now()
	var recentSum, olderSum int64
	var recentCount, olderCount int

	for _, o := range offers {
		if o.PriceAmount == nil || *o.PriceAmount <= 0 {
			continue
		}
		published := o.CreatedAt
		if o.SourcePublishedAt != nil {
			published = *o.SourcePublishedAt
		}
		age := now.Sub(published)
		if age <= 48*time.Hour {
			recentSum += domain.TomanAmount(*o.PriceAmount, o.PriceCurrency)
			recentCount++
		} else {
			olderSum += domain.TomanAmount(*o.PriceAmount, o.PriceCurrency)
			olderCount++
		}
	}

	if recentCount == 0 || olderCount == 0 {
		return "stable"
	}

	recentAvg := float64(recentSum) / float64(recentCount)
	olderAvg := float64(olderSum) / float64(olderCount)

	diffPct := (recentAvg - olderAvg) / olderAvg
	if diffPct > 0.03 {
		return "rising"
	} else if diffPct < -0.03 {
		return "falling"
	}
	return "stable"
}

// CanonicalBasis determines the default packaging basis and pack quantity of a catalog product
func CanonicalBasis(product *domain.Product) (string, int) {
	if product == nil {
		return "unit", 1
	}
	norm := strings.ToLower(product.Unit)
	ps := 1
	if product.PackSize != nil && *product.PackSize > 0 {
		ps = *product.PackSize
	}
	if strings.Contains(norm, "کارتن") || strings.Contains(norm, "carton") {
		return "carton", ps
	}
	if strings.Contains(norm, "جعبه") || strings.Contains(norm, "box") {
		return "box", ps
	}
	if strings.Contains(norm, "بسته") || strings.Contains(norm, "pack") {
		return "pack", ps
	}
	if ps > 1 {
		return "pack", ps
	}
	return "unit", ps
}

// NormalizePriceToBasis normalizes an offer's price to the target canonical basis when compatible
func NormalizePriceToBasis(o domain.Offer, canonicalBasis string, canonicalPackSize int) (int64, bool) {
	if o.PriceAmount == nil || *o.PriceAmount <= 0 {
		return 0, false
	}
	amount := domain.TomanAmount(*o.PriceAmount, o.PriceCurrency)
	basis := o.PriceBasis
	if basis == "" || basis == "unknown" {
		return 0, false
	}
	offerPackSize := 1
	if o.PackSize != nil && *o.PackSize > 0 {
		offerPackSize = *o.PackSize
	}

	if basis == canonicalBasis {
		if canonicalBasis == "unit" {
			return amount, true
		}
		if offerPackSize == canonicalPackSize || canonicalPackSize <= 0 {
			return amount, true
		}
		if offerPackSize > 0 {
			unitPrice := float64(amount) / float64(offerPackSize)
			return int64(unitPrice * float64(canonicalPackSize)), true
		}
		return amount, true
	}

	// Different basis: normalize if relationship is known
	if canonicalBasis == "unit" && offerPackSize > 0 && (basis == "box" || basis == "pack") {
		return int64(float64(amount) / float64(offerPackSize)), true
	}
	if (canonicalBasis == "box" || canonicalBasis == "pack") && canonicalPackSize > 0 && basis == "unit" {
		return amount * int64(canonicalPackSize), true
	}

	// Incompatible or unknown packaging ratio
	return 0, false
}
