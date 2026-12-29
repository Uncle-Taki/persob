package conversation

import (
	"context"
	"fmt"
	"github.com/google/uuid"
	"github.com/perso/perso-mind/internal/config"
	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/llm"
	"github.com/perso/perso-mind/internal/nlp"
	"github.com/perso/perso-mind/internal/storage/mongodb"
	"github.com/perso/perso-mind/internal/storage/postgres"
	"github.com/perso/perso-mind/internal/telegram"
	"regexp"
	"strings"
	"time"
)

var optOutRegex = regexp.MustCompile(`(?i)(مزاحم نشو|پیام نده|لغو|بلاک|نمیخوام|دیگه نپرس|استپ|\bstop\b)`)

// IsSellerStop recognizes an explicit request to stop receiving messages.
func IsSellerStop(text string) bool {
	return optOutRegex.MatchString(nlp.CleanSearchKey(text))
}

type Manager struct {
	cfg            *config.Config
	pgConvRepo     *postgres.ConversationRepo
	mongoConvRepo  *mongodb.ConversationRepo
	auditRepo      *postgres.AuditRepo
	sellerRepo     *postgres.SellerProfileRepo
	telegramClient telegram.TelegramClient
	llmProvider    llm.Provider
}

func NewManager(c *config.Config, p *postgres.ConversationRepo, m *mongodb.ConversationRepo, a *postgres.AuditRepo, t telegram.TelegramClient, l llm.Provider) *Manager {
	return &Manager{cfg: c, pgConvRepo: p, mongoConvRepo: m, auditRepo: a, telegramClient: t, llmProvider: l}
}
func (m *Manager) SetSellerRepo(r *postgres.SellerProfileRepo) { m.sellerRepo = r }
func (m *Manager) InitConversation(ctx context.Context, o *domain.Offer, missing []domain.MissingField) (*domain.Conversation, error) {
	return m.InitConversationForPurpose(ctx, o, missing, domain.PurposeListingIntake)
}

// InitConversationForPurpose creates a supervised draft for one explicit
// purpose. A price-clarification draft is limited to the price question and
// carries its own approval purpose.
func (m *Manager) InitConversationForPurpose(ctx context.Context, o *domain.Offer, missing []domain.MissingField, purpose string) (*domain.Conversation, error) {
	c, err := m.DraftIntent(ctx, o, missing, purpose)
	if err != nil || c == nil {
		return nil, err
	}
	if err := m.pgConvRepo.Create(ctx, c); err != nil {
		return nil, err
	}
	return m.pgConvRepo.GetByID(ctx, c.ID)
}

// DraftIntent constructs the supervised draft that would be created for one
// offer without persisting it. Ingestion uses this to write matches and draft
// intents in the same message-revision transaction.
func (m *Manager) DraftIntent(ctx context.Context, o *domain.Offer, missing []domain.MissingField, purpose string) (*domain.Conversation, error) {
	if !domain.ValidPurpose(purpose) {
		return nil, fmt.Errorf("unsupported conversation purpose")
	}
	if len(missing) == 0 || o.SellerID <= 0 {
		return nil, nil
	}
	if m.sellerRepo != nil {
		p, err := m.sellerRepo.GetByID(ctx, o.SellerID)
		if err != nil {
			return nil, err
		}
		if p != nil && (p.OptedOut || (p.CooldownUntil != nil && p.CooldownUntil.After(time.Now()))) {
			return nil, nil
		}
	}
	owner := o.OwnerID
	if owner == nil {
		owner = m.cfg.OwnerID()
	}
	ownerValue := uuid.Nil
	if owner != nil {
		ownerValue = *owner
	}
	// One active seller-purpose draft per operator/account; related offers remain in matches.
	key := owner.String() + ":" + fmt.Sprint(o.SellerID) + ":" + purpose
	c := &domain.Conversation{ID: uuid.New(), OwnerID: owner, DraftKey: key, OriginKey: domain.DraftOriginKey(ownerValue, o), OfferID: &o.ID, SellerID: o.SellerID, ProductID: o.ProductID, State: domain.ConvStateAwaitingApproval, Purpose: purpose, MissingFields: missing, CollectedData: map[string]any{}, MaxQuestions: m.cfg.ConversationMaxQuestions, Notes: "Draft for a matching purchase interest"}
	if purpose == domain.PurposePriceClarification {
		c.MaxQuestions = 1
		c.Notes = "Supervised price clarification for a capped requirement"
	}
	if purpose == domain.PurposeAvailabilityCheck {
		c.MaxQuestions = 1
		c.Notes = "Supervised availability question; the seller answer is scoped evidence"
	}
	return c, nil
}
func (m *Manager) Approve(ctx context.Context, id, user uuid.UUID) error {
	return m.approve(ctx, id, user, false, "")
}

func (m *Manager) ApproveWithMessage(ctx context.Context, id, user uuid.UUID, message string) error {
	return m.approve(ctx, id, user, false, message)
}

// ApproveAsAdmin preserves the buyer as owner while recording the approving administrator.
func (m *Manager) ApproveAsAdmin(ctx context.Context, id, admin uuid.UUID) error {
	return m.approve(ctx, id, admin, true, "")
}

func (m *Manager) ApproveAsAdminWithMessage(ctx context.Context, id, admin uuid.UUID, message string) error {
	return m.approve(ctx, id, admin, true, message)
}

func (m *Manager) approve(ctx context.Context, id, actor uuid.UUID, administrator bool, message string) error {
	if !m.cfg.OutreachEnabled {
		return fmt.Errorf("outreach is disabled by configuration")
	}
	c, err := m.pgConvRepo.GetByID(ctx, id)
	if err != nil {
		return err
	}
	if c == nil {
		return fmt.Errorf("conversation not found")
	}
	if c.OwnerID == nil || (!administrator && *c.OwnerID != actor) {
		return fmt.Errorf("conversation not authorized")
	}
	if administrator {
		allowed, err := m.pgConvRepo.HasCurrentBuyerGrant(ctx, id)
		if err != nil {
			return err
		}
		if !allowed {
			return fmt.Errorf("buyer account, interest, or source grant is no longer active")
		}
	}
	// The repository rechecks the exact terms under lock and binds the
	// approval to the listing revision, requirement version, executor account,
	// approved pricing terms and a deadline. A missing authenticated account
	// fails closed rather than assigning a sender at dispatch time.
	greeting := strings.TrimSpace(message)
	if greeting == "" {
		greeting = "سلام! من دستیار خودکار پرسو هستم. برای تکمیل مشخصات آگهی شما مایل هستید چند سؤال کوتاه بپرسم؟"
		if c.Purpose == domain.PurposePriceClarification {
			greeting = "سلام! برای بررسی قیمت این آگهی اجازه می‌دهید یک سؤال کوتاه درباره قیمت نهایی بپرسم؟"
		}
		if c.Purpose == domain.PurposeAvailabilityCheck {
			greeting = "سلام! برای بررسی موجود بودن این کالا اجازه می‌دهید یک سؤال کوتاه درباره موجودی و مقدار فعلی بپرسم؟"
		}
	}
	if len([]rune(greeting)) > 2000 {
		return fmt.Errorf("exact contact message is too long")
	}
	_, err = m.pgConvRepo.ApproveConversation(ctx, id, actor, administrator, m.cfg.TelegramAccountID, greeting)
	return err
}
func (m *Manager) Pause(ctx context.Context, id uuid.UUID) error {
	return m.pgConvRepo.Pause(ctx, id)
}
func (m *Manager) Resume(ctx context.Context, id uuid.UUID) (*domain.Conversation, error) {
	return m.pgConvRepo.Resume(ctx, id)
}

// Close is an operator cancellation, not a seller decline and not a successful
// completion. Pending work is cancelled in the same transaction.
func (m *Manager) Close(ctx context.Context, id uuid.UUID) error {
	return m.pgConvRepo.Cancel(ctx, id)
}
func (m *Manager) setState(ctx context.Context, id uuid.UUID, state domain.ConversationState) error {
	c, err := m.pgConvRepo.GetByID(ctx, id)
	if err != nil {
		return err
	}
	if c == nil {
		return fmt.Errorf("conversation not found")
	}
	if err = Transition(c.State, state); err != nil {
		return err
	}
	c.State = state
	return m.pgConvRepo.SaveProgress(ctx, c, "")
}
func (m *Manager) HandleIncomingSellerMessage(ctx context.Context, id uuid.UUID, text string) (string, error) {
	c, err := m.pgConvRepo.GetByID(ctx, id)
	if err != nil {
		return "", err
	}
	if c == nil {
		return "", fmt.Errorf("conversation not found")
	}
	if c.CollectedData == nil {
		c.CollectedData = map[string]any{}
	}
	if IsSellerStop(text) {
		c.State = domain.ConvStateOptedOut
		if m.sellerRepo != nil {
			if err = m.sellerRepo.SetOptOut(ctx, c.SellerID, true); err != nil {
				return "", err
			}
		}
		return "", m.pgConvRepo.SaveProgress(ctx, c, "")
	}
	reply := ""
	switch c.State {
	case domain.ConvStateAwaitingConsent:
		accepted, known := llm.ConsentDecision(text)
		if !known {
			if c.QuestionsAskedCount >= c.MaxQuestions {
				c.State = domain.ConvStateDeclined
				break
			}
			c.QuestionsAskedCount++
			reply = "آیا اجازه می‌دهید چند سؤال درباره همین آگهی بپرسم؟ لطفاً بله یا خیر بفرمایید."
			break
		}
		if !accepted {
			c.State = domain.ConvStateDeclined
			break
		}
		c.ConsentGranted = true
		reply = m.nextQuestion(c)
	case domain.ConvStateWaitingForReply:
		if !c.ConsentGranted {
			return "", fmt.Errorf("seller consent is required")
		}
		if len(c.MissingFields) == 0 {
			if c.Purpose == domain.PurposeAvailabilityCheck {
				c.State = domain.ConvStateActive
				c.Notes = "Availability answer recorded; awaiting owner review"
			} else {
				c.State = domain.ConvStateCompleted
			}
			break
		}
		before := collectedKeys(c.CollectedData)
		field := c.MissingFields[0]
		if !extractAnswer(text, field, c.CollectedData) {
			if c.QuestionsAskedCount >= c.MaxQuestions {
				if c.Purpose == domain.PurposeAvailabilityCheck {
					c.State = domain.ConvStateActive
					c.Notes = "Question budget exhausted; awaiting owner review"
				} else {
					c.State = domain.ConvStateCompleted
					c.Notes = "Question budget exhausted; unresolved fields retained"
				}
				break
			}
			c.QuestionsAskedCount++
			reply = "پاسخ قابل ثبت نبود. " + fallbackQuestion(c.MissingFields[0], "کالا")
			break
		}
		// Only keys this reply supplied are recorded as claims. Older answers
		// must not be attributed to a newer prompt.
		ctx = postgres.WithClaimFields(ctx, addedKeys(before, c.CollectedData))
		c.MissingFields = c.MissingFields[1:]
		reply = m.nextQuestion(c)
	default:
		return "", nil
	}
	if err = m.pgConvRepo.SaveProgress(ctx, c, reply); err != nil {
		return "", err
	}
	if c.State == domain.ConvStateCompleted && m.sellerRepo != nil {
		if err = m.sellerRepo.SetCooldown(ctx, c.SellerID, time.Now().Add(m.cfg.ConversationCooldown)); err != nil {
			return "", err
		}
	}
	return reply, nil
}
func (m *Manager) nextQuestion(c *domain.Conversation) string {
	if len(c.MissingFields) == 0 || c.QuestionsAskedCount >= c.MaxQuestions {
		if c.Purpose == domain.PurposeAvailabilityCheck {
			c.State = domain.ConvStateActive
			c.Notes = "Availability recorded; awaiting owner review"
			return ""
		}
		c.State = domain.ConvStateCompleted
		c.Notes = "Intake ended; unresolved fields remain visible"
		return ""
	}
	c.State = domain.ConvStateWaitingForReply
	c.QuestionsAskedCount++
	return fallbackQuestion(c.MissingFields[0], "کالا")
}
func collectedKeys(data map[string]any) map[string]bool {
	keys := make(map[string]bool, len(data))
	for key := range data {
		keys[key] = true
	}
	return keys
}

func addedKeys(before map[string]bool, data map[string]any) []string {
	var keys []string
	for key := range data {
		if !before[key] {
			keys = append(keys, key)
		}
	}
	return keys
}

func extractAnswer(text string, f domain.MissingField, data map[string]any) bool {
	text = strings.TrimSpace(text)
	if len([]rune(text)) < 2 || len([]rune(text)) > 200 {
		return false
	}
	switch f {
	case domain.FieldPrice:
		prices := nlp.ParsePrices(text)
		if len(prices) == 0 {
			if match := explicitPriceAnswer.FindStringSubmatch(nlp.Normalize(text)); len(match) == 3 {
				amount, err := nlp.ParsePersianNumber(match[1])
				if err == nil {
					currency := domain.CurrencyToman
					if match[2] == "ریال" {
						currency = domain.CurrencyRial
					}
					prices = []nlp.ParsedPrice{{Amount: amount, Currency: currency, Raw: text}}
				}
			}
		}
		if len(prices) != 1 || prices[0].Amount <= 0 {
			return false
		}
		data["price_amount"] = prices[0].Amount
		data["price_currency"] = string(prices[0].Currency)
		data["price_raw"] = prices[0].Raw
	case domain.FieldCondition:
		norm := nlp.CleanSearchKey(text)
		choices := map[string]domain.ItemCondition{"آکبند": domain.ConditionNew, "نو": domain.ConditionNew, "new": domain.ConditionNew, "در حد نو": domain.ConditionLikeNew, "like new": domain.ConditionLikeNew, "کارکرده": domain.ConditionUsedFair, "used": domain.ConditionUsedFair, "کارکرده تمیز": domain.ConditionUsedGood}
		condition, ok := choices[norm]
		if !ok {
			return false
		}
		data["condition"] = string(condition)
	case domain.FieldBranded:
		norm := nlp.CleanSearchKey(text)
		switch norm {
		case "بله", "اصل", "اصلی", "اورجینال", "yes", "original":
			data["branded"] = true
		case "خیر", "نه", "اصل نیست", "غیراصل", "طرح", "کپی", "no":
			data["branded"] = false
		default:
			return false
		}
	case domain.FieldManufacturer:
		norm := nlp.CleanSearchKey(text)
		if norm == "نامشخص" || norm == "نمیدانم" || norm == "نمی دانم" || norm == "unknown" || !regexp.MustCompile(`[\p{L}]`).MatchString(text) {
			return false
		}
		data["manufacturer"] = text
	case domain.FieldWarranty, domain.FieldExpiration:
		if text == "ندارد" || strings.EqualFold(text, "none") {
			data[string(f)] = ""
			break
		}
		parsed, err := time.Parse("2006-01-02", nlp.Normalize(text))
		if err != nil {
			return false
		}
		data[string(f)] = parsed.Format("2006-01-02")
	case domain.FieldCity:
		result := extractionCity.FindString(nlp.Normalize(text))
		if result == "" {
			return false
		}
		data["seller_city"] = result
	case domain.FieldTehranArea:
		if strings.Contains(text, "نمی") || strings.Contains(text, "نامشخص") {
			return false
		}
		data["seller_tehran_area"] = text
	case domain.FieldAvailability:
		norm := nlp.CleanSearchKey(text)
		switch {
		case strings.Contains(norm, "ناموجود") || strings.Contains(norm, "نیست") ||
			strings.Contains(norm, "unavailable") || strings.Contains(norm, "out of stock"):
			data["availability"] = "unavailable"
		case strings.Contains(norm, "موجود") || strings.Contains(norm, "هست") ||
			strings.Contains(norm, "بله") || strings.Contains(norm, "available") ||
			strings.Contains(norm, "in stock"):
			data["availability"] = "available"
		default:
			return false
		}
		if prices := nlp.ParsePrices(text); len(prices) == 1 && prices[0].Amount > 0 &&
			(prices[0].Currency == domain.CurrencyToman || prices[0].Currency == domain.CurrencyRial) {
			data["price_amount"] = prices[0].Amount
			data["price_currency"] = string(prices[0].Currency)
			data["price_raw"] = prices[0].Raw
		}
	default:
		return false
	}
	return true
}

var extractionCity = regexp.MustCompile(`تهران|مشهد|اصفهان|شیراز|تبریز|کرج|اهواز|قم|رشت|ارومیه|یزد|ساری|کرمان|همدان|کیش`)

func fallbackQuestion(field domain.MissingField, name string) string {
	switch field {
	case domain.FieldPrice:
		return fmt.Sprintf("قیمت نهایی %s را با واحد تومان یا ریال بفرمایید.", name)
	case domain.FieldCondition:
		return "وضعیت کالا چیست؟ لطفاً نو، در حد نو یا کارکرده بفرمایید."
	case domain.FieldBranded:
		return "کالا اصل است؟ لطفاً بله یا خیر بفرمایید."
	case domain.FieldManufacturer:
		return "نام شرکت سازنده کالا چیست؟"
	case domain.FieldWarranty:
		return "گارانتی تا چه تاریخی معتبر است؟ تاریخ میلادی YYYY-MM-DD یا «ندارد» بفرمایید."
	case domain.FieldExpiration:
		return "تاریخ انقضای محصول را به میلادی YYYY-MM-DD یا «ندارد» بفرمایید."
	case domain.FieldCity:
		return "کالا در کدام شهر است؟"
	case domain.FieldTehranArea:
		return "در کدام محدوده یا بازار تهران امکان تحویل دارید؟"
	case domain.FieldAvailability:
		return "آیا این کالا همین حالا موجود است؟ لطفاً بله یا خیر بفرمایید."
	default:
		return "مشخصات تکمیلی آگهی را بفرمایید."
	}
}

var explicitPriceAnswer = regexp.MustCompile(`^(?:قیمت\s*[:=-]?\s*)?([0-9,،.]+)\s*(تومان|تومن|ریال)$`)
