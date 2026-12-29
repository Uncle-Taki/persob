package analytics_test

import (
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/perso/perso-mind/internal/analytics"
	"github.com/perso/perso-mind/internal/domain"
)

// BenchmarkScoreAndRankOffers is the repeatable P1-02 workload. Run it with
// `go test ./internal/analytics -bench BenchmarkScoreAndRankOffers -benchmem`.
// Ten thousand offers approximate a broad workspace catalog and exercise the
// same full-population ranking path used before API pagination. The fixture
// uses five deterministic catalog cohorts with valid pack/box/unit bases,
// mixed Toman/Rial prices, and small pack sizes so every offer takes the real
// compatible-price normalization and scoring path rather than abstaining.
func BenchmarkScoreAndRankOffers(b *testing.B) {
	const offerCount = 10_000
	const medianPrice = 1_200_000

	now := time.Now().UTC()
	units := []string{"pack", "box", "pack", "unit", "box"}
	packSizes := []int{24, 12, 30, 1, 24}
	products := make([]domain.Product, len(units))
	for c := range products {
		packSize := packSizes[c]
		products[c] = domain.Product{
			ID:       uuid.NewSHA1(uuid.NameSpaceOID, []byte("persob-p1j-benchmark-product-"+strconv.Itoa(c))),
			Name:     "Synthetic healthcare cohort " + strconv.Itoa(c),
			Brand:    "SyntheticBrand",
			Model:    "cohort-" + strconv.Itoa(c),
			Category: "synthetic-benchmark",
			Unit:     units[c],
			PackSize: &packSize,
		}
	}

	conditions := []domain.ItemCondition{
		domain.ConditionNew, domain.ConditionLikeNew, domain.ConditionUsedGood,
		domain.ConditionUsedFair, domain.ConditionUnknown,
	}
	cities := []string{"تهران", "مشهد", "اصفهان", "شیراز", "تبریز"}
	offers := make([]domain.Offer, offerCount)
	for i := range offers {
		product := &products[i%len(products)]
		cBasis, cPack := analytics.CanonicalBasis(product)
		basis, packSize := cBasis, cPack
		tomanPrice := int64(1_000_000 + (i*7919)%400_000)
		amount := tomanPrice
		switch {
		case cBasis == "unit" && i%2 == 1:
			// Exercise normalization from a pack into a unit canonical basis.
			basis, packSize = "pack", 6
			amount = tomanPrice * int64(packSize)
		case cBasis != "unit" && i%2 == 1:
			// Exercise normalization from a unit offer into a pack/box basis.
			basis, packSize = "unit", 1
			amount = tomanPrice / int64(cPack)
			if amount < 1 {
				amount = 1
			}
		}
		currency := domain.CurrencyToman
		if i%3 == 0 {
			currency = domain.CurrencyRial
			amount *= 10
		}
		published := now.Add(-time.Duration(i%720) * time.Hour)
		variantMatch := i%7 != 0
		pack := packSize
		offers[i] = domain.Offer{
			ID:                   uuid.NewSHA1(uuid.NameSpaceOID, []byte("persob-p1j-benchmark-offer-"+strconv.Itoa(i))),
			ProductID:            &product.ID,
			Product:              product,
			SellerID:             int64(10_000 + i%500),
			Brand:                product.Brand,
			Model:                product.Model,
			Condition:            conditions[i%len(conditions)],
			Quantity:             1 + i%10,
			PriceAmount:          &amount,
			PriceCurrency:        currency,
			PriceConfidence:      0.95,
			PriceBasis:           basis,
			PackSize:             &pack,
			VariantMatch:         &variantMatch,
			ExtractionConfidence: 0.7 + float64(i%30)/100,
			SellerCity:           cities[i%len(cities)],
			ListingStatus:        domain.ListingStatusActive,
			CreatedAt:            published,
			SourcePublishedAt:    &published,
		}
	}

	// Validate the fixture before timing: compatible offers must take the real
	// price-competitiveness branch (0.5 is the abstention/incompatible default).
	sample := (&analytics.Engine{}).ScoreAndRankOffers(offers, medianPrice, domain.SortByBestOffer)
	if len(sample) != len(offers) {
		b.Fatalf("sample ranked %d offers, want %d", len(sample), len(offers))
	}
	for i, scored := range sample {
		if scored.ScoreBreakdown.PriceCompetitiveness == 0.5 {
			b.Fatalf("offer %d abstained on compatible price fixture: basis=%q pack=%d", i, offers[i].PriceBasis, *offers[i].PackSize)
		}
	}

	b.Logf("fixture: %d offers, %d product cohorts, median=%d, mixed Toman/Rial and pack/box/unit bases", offerCount, len(products), medianPrice)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ranked := (&analytics.Engine{}).ScoreAndRankOffers(offers, medianPrice, domain.SortByBestOffer)
		if len(ranked) != len(offers) {
			b.Fatalf("ranked %d offers, want %d", len(ranked), len(offers))
		}
	}
}
