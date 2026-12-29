package buyerworkflow

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/perso/perso-mind/internal/domain"
)

func previewProducts() []domain.Product {
	rice := domain.Product{ID: uuid.New(), Name: "برنج طارم ایرانی", NormalizedName: "برنج طارم ایرانی"}
	phone := domain.Product{ID: uuid.New(), Name: "آیفون ۱۵ پرو", NormalizedName: "آیفون ۱۵ پرو"}
	phone.Aliases = []domain.ProductAlias{{Alias: "آیفون 15 پرو"}}
	return []domain.Product{rice, phone}
}

func TestPersianRequirementExampleClarifiesPreferencesAndCapturesFields(t *testing.T) {
	products := previewProducts()
	now := time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC) // Thursday
	preview := ParseRequest("دنبال ۲۰ کیلو برنج طارم ایرانی هستم، ترجیحاً تولید امسال، تا کیلویی ۲۵۰ هزار تومان، برای تهران تا آخر هفته.", products, now)
	if !preview.Ready() {
		t.Fatalf("expected ready preview: %+v", preview.Clarifications)
	}
	if preview.ProductID == nil || *preview.ProductID != products[0].ID {
		t.Fatalf("product = %v", preview.ProductID)
	}
	if preview.Quantity == nil || *preview.Quantity != 20 || preview.Unit != "kg" {
		t.Fatalf("quantity=%v unit=%q", preview.Quantity, preview.Unit)
	}
	if preview.Location != "تهران" {
		t.Fatalf("location=%q", preview.Location)
	}
	if preview.MaxPriceAmount == nil || *preview.MaxPriceAmount != 250_000 || preview.MaxPriceCurrency != domain.CurrencyToman {
		t.Fatalf("price=%v currency=%q", preview.MaxPriceAmount, preview.MaxPriceCurrency)
	}
	if preview.PriceBasis != "unit" {
		t.Fatalf("basis=%q", preview.PriceBasis)
	}
	if preview.Deadline == nil || preview.Deadline.Format("2006-01-02") != "2026-12-18" {
		t.Fatalf("deadline=%v", preview.Deadline)
	}
	foundPreference := false
	for _, c := range preview.Clarifications {
		if c.Field == "preferences" && !c.Blocking {
			foundPreference = true
		}
	}
	if !foundPreference {
		t.Fatalf("preference not surfaced as optional clarification: %+v", preview.Clarifications)
	}
}

func TestPersianRequirementDigitsRialAndBlockingClarifications(t *testing.T) {
	products := previewProducts()
	now := time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)
	arial := ParseRequest("خرید ٢٠ كيلو برنج طارم ایرانی تا ۲۵۰۰۰۰۰ ریال تهران", products, now)
	if arial.Quantity == nil || *arial.Quantity != 20 || arial.Unit != "kg" {
		t.Fatalf("arabic digits not normalized: %+v", arial)
	}
	if arial.MaxPriceAmount == nil || *arial.MaxPriceAmount != 250_000 || arial.MaxPriceCurrency != domain.CurrencyRial {
		t.Fatalf("rial conversion=%v %q", arial.MaxPriceAmount, arial.MaxPriceCurrency)
	}
	total := ParseRequest("خرید ۲ عدد آیفون ۱۵ پرو مجموعا ۹۸۰۰۰۰۰۰ تومان تهران", products, now)
	if total.Ready() {
		t.Fatal("total price basis was accepted without clarification")
	}
	nonMultiple := ParseRequest("خرید ۲ عدد آیفون ۱۵ پرو تا ۹۸۰۰۰۰۰۱ ریال تهران", products, now)
	if nonMultiple.Ready() {
		t.Fatal("non-multiple rial amount was rounded")
	}
	unknownCurrency := ParseRequest("خرید ۲ عدد آیفون ۱۵ پرو تا ۹۸ میلیون تهران", products, now)
	if unknownCurrency.Ready() {
		t.Fatalf("unknown currency was assumed: %+v", unknownCurrency)
	}
	ambiguousProducts := ParseRequest("خرید ۲ عدد برنج طارم ایرانی و آیفون ۱۵ پرو تهران", products, now)
	if ambiguousProducts.Ready() || len(ambiguousProducts.ProductCandidates) < 2 {
		t.Fatalf("two-product ambiguity not preserved: %+v", ambiguousProducts)
	}
	unsupported := ParseRequest("یک چیزی لازم دارم", products, now)
	if unsupported.Ready() {
		t.Fatal("unsupported input was accepted")
	}
}

func TestPersianRequirementMissingBudgetAndBasisClarifyWithoutBlocking(t *testing.T) {
	products := previewProducts()
	now := time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)
	preview := ParseRequest("خرید ۲ عدد آیفون ۱۵ پرو تهران", products, now)
	if !preview.Ready() {
		t.Fatalf("missing optional budget blocked confirmation: %+v", preview.Clarifications)
	}
	fields := map[string]bool{}
	for _, c := range preview.Clarifications {
		fields[c.Field] = true
	}
	if !fields["budget"] || !fields["price_basis"] {
		t.Fatalf("missing budget/basis not surfaced: %+v", preview.Clarifications)
	}
	if preview.PriceBasis != "" {
		t.Fatalf("missing basis was invented: %q", preview.PriceBasis)
	}
	both := ParseRequest("خرید ۲ عدد آیفون ۱۵ پرو هر عدد و هر بسته تا ۹۸۰۰۰۰۰۰ تومان تهران", products, now)
	if both.Ready() {
		t.Fatal("conflicting price bases did not require clarification")
	}
}
