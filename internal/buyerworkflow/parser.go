// Package buyerworkflow turns authenticated owner text into a deterministic
// requirement preview and provides the policy helpers shared by the buyer
// shortlist, evidence, approval and quote repositories.
package buyerworkflow

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/nlp"
)

var (
	quantityRegex   = regexp.MustCompile(`(?i)(\d{1,6})\s*(عدد|واحد|دستگاه|بسته|کارتن|جعبه|کیلوگرم|کیلو|گرم|لیتر|متر|سی\s*سی|قرص|ویال|آمپول)`)
	cityRegex       = regexp.MustCompile(`(?i)(تهران|مشهد|اصفهان|شیراز|تبریز|کرج|اهواز|قم|رشت|ارومیه|یزد|ساری|کرمان|همدان|کیش)`)
	isoDeadline     = regexp.MustCompile(`(?i)(?:تا|مهلت|deadline)\s*(?:تاریخ\s*)?(\d{4}-\d{2}-\d{2})`)
	relDeadline     = regexp.MustCompile(`(?i)(?:تا|مهلت)\s*(\d{1,2})\s*(روز|هفته|ماه)\s*(?:دیگر|بعد)?`)
	tomorrowRegex   = regexp.MustCompile(`(?i)تا\s*فردا`)
	endWeekRegex    = regexp.MustCompile(`(?i)(?:تا\s*)?(?:آخر|پایان)\s*هفته`)
	nextWeekRegex   = regexp.MustCompile(`(?i)(?:تا\s*)?هفته[ٔ\s]*آینده`)
	explicitRial    = regexp.MustCompile(`(?i)(ریال|rial)`)
	explicitToman   = regexp.MustCompile(`(?i)(تومان|تومن|toman|(?:^|\s)م\s*ت(?:\s|$)|(?:^|\s)ت(?:\s|$))`)
	totalPriceBasis = regexp.MustCompile(`(?i)(مجموع|جمعا|در کل|قیمت کل|کل قیمت|مقطوع)`)
	perUnitBasis    = regexp.MustCompile(`(?i)(کیلویی|هر\s*کیلو|هر\s*کیلوگرم|دانه\s*ای|هر\s*عدد|هر\s*واحد|هر\s*دستگاه|برای\s*هر\s*(کیلو|کیلوگرم|واحد|عدد|دستگاه))`)
	perPackBasis    = regexp.MustCompile(`(?i)(بسته\s*ای|هر\s*بسته|برای\s*هر\s*بسته|جعبه\s*ای|هر\s*جعبه|کارتنی|هر\s*کارتن|برای\s*هر\s*(بسته|جعبه|کارتن))`)
	preferenceRegex = regexp.MustCompile(`(?i)(ترجیح|اولویت|ترجیحاً)`)
)

var unitNames = map[string]string{
	"عدد":     "unit",
	"واحد":    "unit",
	"دستگاه":  "device",
	"بسته":    "pack",
	"کارتن":   "carton",
	"جعبه":    "box",
	"کیلو":    "kg",
	"کیلوگرم": "kg",
	"گرم":     "g",
	"لیتر":    "l",
	"متر":     "m",
	"سی سی":   "ml",
	"قرص":     "tablet",
	"ویال":    "vial",
	"آمپول":   "ampoule",
}

// Preview is a parsed, not yet persisted owner request.
type Preview struct {
	RawText            string                    `json:"raw_text"`
	ProductID          *uuid.UUID                `json:"product_id,omitempty"`
	ProductCandidates  []domain.ProductCandidate `json:"product_candidates"`
	Quantity           *int                      `json:"quantity,omitempty"`
	Unit               string                    `json:"unit,omitempty"`
	Location           string                    `json:"location,omitempty"`
	Deadline           *time.Time                `json:"deadline,omitempty"`
	MaxPriceAmount     *int64                    `json:"max_price_amount,omitempty"`
	MaxPriceCurrency   domain.Currency           `json:"max_price_currency,omitempty"`
	PriceBasis         string                    `json:"price_basis,omitempty"`
	RequiredAttributes json.RawMessage           `json:"required_attributes,omitempty"`
	Clarifications     []domain.Clarification    `json:"clarifications"`
}

// Ready reports whether the preview can activate a requirement. Ambiguous
// products and missing quantity remain explicit clarification work.
func (p *Preview) Ready() bool {
	if p == nil || p.ProductID == nil || p.Quantity == nil || *p.Quantity <= 0 || p.Unit == "" {
		return false
	}
	for _, clarification := range p.Clarifications {
		if clarification.Blocking {
			return false
		}
	}
	return true
}

// ParseRequest is deterministic and catalog-bound. It never calls a model and
// never activates anything; the caller stores the returned version as a draft.
func ParseRequest(text string, products []domain.Product, now time.Time) *Preview {
	p := &Preview{RawText: strings.TrimSpace(text), MaxPriceCurrency: domain.CurrencyUnknown}
	if p.RawText == "" {
		p.Clarifications = append(p.Clarifications, domain.Clarification{Field: "text", Message: "متن درخواست خالی است.", Blocking: true})
		return p
	}
	normalized := nlp.Normalize(p.RawText)
	cleaned := " " + nlp.CleanSearchKey(normalized) + " "
	candidates := matchProducts(cleaned, products)
	p.ProductCandidates = candidates
	switch len(candidates) {
	case 1:
		id := candidates[0].ProductID
		p.ProductID = &id
	case 0:
		p.Clarifications = append(p.Clarifications, domain.Clarification{Field: "product", Message: "محصول در کاتالوگ مشخص نشد؛ یک محصول را انتخاب کنید.", Blocking: true})
	default:
		p.Clarifications = append(p.Clarifications, domain.Clarification{Field: "product", Message: "بیش از یک محصول قابل تطبیق است؛ محصول دقیق را انتخاب کنید.", Blocking: true})
	}

	if match := quantityRegex.FindStringSubmatch(normalized); len(match) == 3 {
		if n, err := strconv.Atoi(match[1]); err == nil && n > 0 {
			quantity := n
			p.Quantity = &quantity
			p.Unit = unitNames[strings.TrimSpace(match[2])]
			if p.Unit == "" {
				p.Unit = strings.TrimSpace(match[2])
			}
		}
	}
	if p.Quantity == nil {
		p.Clarifications = append(p.Clarifications, domain.Clarification{Field: "quantity", Message: "مقدار درخواستی مشخص نیست.", Blocking: true})
	} else if p.Unit == "" {
		p.Clarifications = append(p.Clarifications, domain.Clarification{Field: "unit", Message: "واحد مقدار مشخص نیست.", Blocking: true})
	}

	if match := cityRegex.FindStringSubmatch(normalized); len(match) == 2 {
		p.Location = match[1]
	} else {
		p.Clarifications = append(p.Clarifications, domain.Clarification{Field: "location", Message: "محل تحویل مشخص نیست (اختیاری)."})
	}

	p.Deadline = parseDeadline(normalized, now)
	if p.Deadline == nil {
		p.Clarifications = append(p.Clarifications, domain.Clarification{Field: "deadline", Message: "مهلت تحویل مشخص نیست (اختیاری)."})
	}

	switch {
	case totalPriceBasis.MatchString(normalized):
		p.Clarifications = append(p.Clarifications, domain.Clarification{Field: "price_basis", Message: "مبنای قیمت (کل یا هر واحد) مشخص نیست؛ لطفاً قیمت هر واحد یا هر بسته را مشخص کنید.", Blocking: true})
	case perUnitBasis.MatchString(normalized) && perPackBasis.MatchString(normalized):
		p.Clarifications = append(p.Clarifications, domain.Clarification{Field: "price_basis", Message: "چند مبنای قیمت متفاوت در متن آمده است؛ قیمت هر واحد یا هر بسته را مشخص کنید.", Blocking: true})
	case perPackBasis.MatchString(normalized):
		p.PriceBasis = "pack"
	case perUnitBasis.MatchString(normalized):
		p.PriceBasis = "unit"
	default:
		p.Clarifications = append(p.Clarifications, domain.Clarification{Field: "price_basis", Message: "مبنای سقف قیمت مشخص نیست؛ لطفاً قیمت هر واحد، هر بسته یا کل را صریح کنید."})
	}
	if preferenceRegex.MatchString(normalized) {
		p.Clarifications = append(p.Clarifications, domain.Clarification{Field: "preferences", Message: "ترجیح ذکرشده به‌صورت شرط الزامی اعمال نشد؛ در صورت نیاز آن را به شرط صریح تبدیل کنید."})
	}
	prices := nlp.ParsePrices(normalized)
	if len(prices) > 0 {
		amount := prices[0].Amount
		currency := explicitPriceCurrency(prices[0].Raw)
		p.MaxPriceCurrency = currency
		switch currency {
		case domain.CurrencyRial:
			if amount%10 != 0 {
				p.Clarifications = append(p.Clarifications, domain.Clarification{Field: "price_currency", Message: "مبلغ ریالی باید مضرب ده باشد تا بدون گرد کردن به تومان تبدیل شود.", Blocking: true})
				break
			}
			amount /= 10
			p.MaxPriceAmount = &amount
		case domain.CurrencyToman:
			p.MaxPriceAmount = &amount
		default:
			p.Clarifications = append(p.Clarifications, domain.Clarification{Field: "price_currency", Message: "واحد پول قیمت مشخص نیست؛ لطفاً تومان یا ریال را مشخص کنید.", Blocking: true})
		}
	} else {
		p.Clarifications = append(p.Clarifications, domain.Clarification{Field: "budget", Message: "سقف بودجه مشخص نیست (اختیاری)."})
	}
	if len(prices) > 1 {
		distinct := map[int64]bool{}
		for _, price := range prices {
			distinct[price.Amount] = true
		}
		if len(distinct) > 1 {
			p.Clarifications = append(p.Clarifications, domain.Clarification{Field: "price", Message: "چند مبلغ متفاوت در متن آمده است؛ سقف بودجه را مشخص کنید.", Blocking: true})
		}
	}

	required := map[string]string{}
	switch {
	case regexp.MustCompile(`(?i)(در\s*حد\s*نو)`).MatchString(normalized):
		required["condition"] = string(domain.ConditionLikeNew)
	case regexp.MustCompile(`(?i)(دست\s*دوم|کارکرده|استفاده\s*شده)`).MatchString(normalized):
		required["condition"] = string(domain.ConditionUsedGood)
	case regexp.MustCompile(`(?i)(?:^|\s)نو(?:\s|$)`).MatchString(normalized):
		required["condition"] = string(domain.ConditionNew)
	}
	if len(required) > 0 {
		raw, _ := json.Marshal(required)
		p.RequiredAttributes = raw
	} else {
		p.RequiredAttributes = json.RawMessage(`{}`)
	}
	return p
}

// explicitPriceCurrency reads the currency marker from the exact matched price
// span. Missing markers stay unknown instead of being assumed to be Toman.
func explicitPriceCurrency(raw string) domain.Currency {
	span := nlp.Normalize(raw)
	if explicitRial.MatchString(span) {
		return domain.CurrencyRial
	}
	if explicitToman.MatchString(span) {
		return domain.CurrencyToman
	}
	return domain.CurrencyUnknown
}

func matchProducts(cleaned string, products []domain.Product) []domain.ProductCandidate {
	type hit struct {
		domain.ProductCandidate
		key string
	}
	byID := map[uuid.UUID]hit{}
	add := func(p domain.Product, key string, confidence float64, reason string) {
		key = strings.TrimSpace(key)
		if len([]rune(key)) < 3 {
			return
		}
		if !strings.Contains(cleaned, " "+key+" ") {
			return
		}
		if previous, ok := byID[p.ID]; ok && previous.Confidence >= confidence {
			return
		}
		byID[p.ID] = hit{
			ProductCandidate: domain.ProductCandidate{ProductID: p.ID, Name: p.Name, Confidence: confidence, Reason: reason},
			key:              key,
		}
	}
	for _, p := range products {
		name := nlp.CleanSearchKey(p.Name)
		add(p, name, 0.98, "exact catalog name")
		if p.NormalizedName != "" {
			add(p, nlp.CleanSearchKey(p.NormalizedName), 0.95, "normalized catalog name")
		}
		for _, alias := range p.Aliases {
			add(p, nlp.CleanSearchKey(alias.Alias), 0.90, "catalog alias: "+alias.Alias)
		}
	}
	hits := make([]hit, 0, len(byID))
	for _, h := range byID {
		hits = append(hits, h)
	}
	// A shorter catalog name inside a longer matched name ("iPhone 15" inside
	// "iPhone 15 Pro") is less specific, not a second product.
	filtered := hits[:0]
	for i, h := range hits {
		lessSpecific := false
		for j, other := range hits {
			if i == j {
				continue
			}
			if strings.Contains(" "+other.key+" ", " "+h.key+" ") && len(other.key) > len(h.key) {
				lessSpecific = true
				break
			}
		}
		if !lessSpecific {
			filtered = append(filtered, h)
		}
	}
	sort.Slice(filtered, func(i, j int) bool {
		if filtered[i].Confidence != filtered[j].Confidence {
			return filtered[i].Confidence > filtered[j].Confidence
		}
		if len(filtered[i].key) != len(filtered[j].key) {
			return len(filtered[i].key) > len(filtered[j].key)
		}
		return filtered[i].ProductID.String() < filtered[j].ProductID.String()
	})
	out := make([]domain.ProductCandidate, 0, len(filtered))
	for _, h := range filtered {
		out = append(out, h.ProductCandidate)
	}
	return out
}

func parseDeadline(text string, now time.Time) *time.Time {
	if match := isoDeadline.FindStringSubmatch(text); len(match) == 2 {
		if parsed, err := time.Parse("2006-01-02", match[1]); err == nil {
			utc := parsed.UTC()
			return &utc
		}
	}
	if match := relDeadline.FindStringSubmatch(text); len(match) == 3 {
		n, _ := strconv.Atoi(match[1])
		if n > 0 {
			days := n
			switch match[2] {
			case "هفته":
				days = n * 7
			case "ماه":
				days = n * 30
			}
			deadline := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC).AddDate(0, 0, days)
			return &deadline
		}
	}
	if tomorrowRegex.MatchString(text) {
		deadline := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC).AddDate(0, 0, 1)
		return &deadline
	}
	if endWeekRegex.MatchString(text) {
		days := (int(time.Friday) - int(now.Weekday()) + 7) % 7
		deadline := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC).AddDate(0, 0, days)
		return &deadline
	}
	if nextWeekRegex.MatchString(text) {
		deadline := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC).AddDate(0, 0, 7)
		return &deadline
	}
	return nil
}

// Digest binds a confirmation to the exact preview bytes and fields the owner
// reviewed. The repository recomputes it under lock before activation.
func Digest(rawText, productID string, quantity *int, unit, location string, deadline *time.Time, maxPrice *int64, currency string) string {
	quantityText := ""
	if quantity != nil {
		quantityText = strconv.Itoa(*quantity)
	}
	deadlineText := ""
	if deadline != nil {
		deadlineText = deadline.UTC().Format("2006-01-02")
	}
	priceText := ""
	if maxPrice != nil {
		priceText = strconv.FormatInt(*maxPrice, 10)
	}
	sum := sha256.Sum256([]byte(strings.Join([]string{
		strings.TrimSpace(rawText), productID, quantityText, unit, location, deadlineText, priceText, currency,
	}, "\x1f")))
	return fmt.Sprintf("%x", sum[:])
}

// QuoteDigest binds a counter to the exact approved amount, currency, basis,
// pack, quantity and round. Any changed byte invalidates the approval.
func QuoteDigest(conversationID uuid.UUID, quoteID uuid.UUID, amount int64, currency, basis string, packSize *int, quantity *int, round int) string {
	packText, quantityText := "", ""
	if packSize != nil {
		packText = strconv.Itoa(*packSize)
	}
	if quantity != nil {
		quantityText = strconv.Itoa(*quantity)
	}
	sum := sha256.Sum256([]byte(strings.Join([]string{
		conversationID.String(), quoteID.String(), strconv.FormatInt(amount, 10), currency, basis,
		packText, quantityText, strconv.Itoa(round),
	}, "\x1f")))
	return fmt.Sprintf("%x", sum[:])
}

// ToToman converts a quote amount for cap comparison. An unknown currency is
// not comparable and callers must reject the action instead of guessing.
func ToToman(amount int64, currency domain.Currency) (int64, bool) {
	switch currency {
	case domain.CurrencyToman:
		return amount, true
	case domain.CurrencyRial:
		return amount / 10, true
	default:
		return 0, false
	}
}
