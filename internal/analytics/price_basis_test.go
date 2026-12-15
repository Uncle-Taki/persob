package analytics_test

import (
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/perso/perso-mind/internal/analytics"
	"github.com/perso/perso-mind/internal/domain"
)

func TestPriceBasisNormalizationAndExclusion(t *testing.T) {
	pack10 := 10
	productBox := &domain.Product{
		ID:       uuid.New(),
		Name:     "دستکش لاتکس",
		Unit:     "جعبه ۱۰ عددی",
		PackSize: &pack10,
	}

	canonicalBasis, canonicalPack := analytics.CanonicalBasis(productBox)
	if canonicalBasis != "box" || canonicalPack != 10 {
		t.Fatalf("Expected canonical basis 'box' and pack 10, got %s / %d", canonicalBasis, canonicalPack)
	}

	pBox := int64(100_000)
	offerBox := domain.Offer{
		PriceAmount:   &pBox,
		PriceCurrency: domain.CurrencyToman,
		PriceBasis:    "box",
		PackSize:      &pack10,
		Product:       productBox,
	}
	normBox, ok := analytics.NormalizePriceToBasis(offerBox, canonicalBasis, canonicalPack)
	if !ok || normBox != 100_000 {
		t.Fatalf("Expected normalized box price 100,000, got %d (ok=%v)", normBox, ok)
	}

	// Single unit offer should scale up to box of 10
	pUnit := int64(10_000)
	pack1 := 1
	offerUnit := domain.Offer{
		PriceAmount:   &pUnit,
		PriceCurrency: domain.CurrencyToman,
		PriceBasis:    "unit",
		PackSize:      &pack1,
		Product:       productBox,
	}
	normUnit, ok := analytics.NormalizePriceToBasis(offerUnit, canonicalBasis, canonicalPack)
	if !ok || normUnit != 100_000 {
		t.Fatalf("Expected unit price scaled to box 100,000, got %d (ok=%v)", normUnit, ok)
	}

	// Unknown basis offer must NOT be compatible
	pUnknown := int64(50_000)
	offerUnknown := domain.Offer{
		PriceAmount:   &pUnknown,
		PriceCurrency: domain.CurrencyToman,
		PriceBasis:    "unknown",
		Product:       productBox,
	}
	_, ok = analytics.NormalizePriceToBasis(offerUnknown, canonicalBasis, canonicalPack)
	if ok {
		t.Fatalf("Expected unknown basis offer to be rejected from normalization")
	}

	// Carton without known packaging ratio must NOT be compatible
	pCarton := int64(1_000_000)
	offerCarton := domain.Offer{
		PriceAmount:   &pCarton,
		PriceCurrency: domain.CurrencyToman,
		PriceBasis:    "carton",
		Product:       productBox,
	}
	_, ok = analytics.NormalizePriceToBasis(offerCarton, canonicalBasis, canonicalPack)
	if ok {
		t.Fatalf("Expected incompatible carton offer to be rejected")
	}
}

func TestScoreOfferPriceBasisAndPersianCondition(t *testing.T) {
	medianPrice := int64(100_000)
	price := int64(80_000)
	pack1 := 1

	product := &domain.Product{
		ID:   uuid.New(),
		Name: "سرم نمکی",
		Unit: "بطری ۵۰۰ میلی‌لیتر",
	}

	offer := domain.Offer{
		PriceAmount:          &price,
		PriceCurrency:        domain.CurrencyToman,
		PriceBasis:           "unit",
		PackSize:             &pack1,
		Condition:            domain.ConditionNew,
		CreatedAt:            time.Now().Add(-1 * time.Hour),
		ExtractionConfidence: 0.95,
		Product:              product,
	}

	score := analytics.ScoreOffer(offer, medianPrice)
	if score.PriceCompetitiveness < 0.95 {
		t.Errorf("Expected top price competitiveness for compatible 20%% cheaper offer, got %f", score.PriceCompetitiveness)
	}
	if !strings.Contains(score.Explanation, "وضعیت کالا: نو") {
		t.Errorf("Expected Persian condition 'نو' in explanation, got %s", score.Explanation)
	}

	// Now test with unknown basis: should get neutral 0.50 price competitiveness
	offer.PriceBasis = "unknown"
	unknownScore := analytics.ScoreOffer(offer, medianPrice)
	if unknownScore.PriceCompetitiveness != 0.50 {
		t.Errorf("Expected neutral price score 0.50 for unknown basis, got %f", unknownScore.PriceCompetitiveness)
	}
	if !strings.Contains(unknownScore.Explanation, "مبنا نامشخص یا ناسازگار") {
		t.Errorf("Expected 'مبنا نامشخص یا ناسازگار' in explanation, got %s", unknownScore.Explanation)
	}
}
