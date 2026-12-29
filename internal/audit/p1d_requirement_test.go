//go:build audit

package audit_test

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"testing"

	"github.com/google/uuid"

	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/storage/postgres"
)

type p1dPreviewPayload struct {
	Requirement domain.OwnerRequirement        `json:"requirement"`
	Preview     domain.OwnerRequirementVersion `json:"preview"`
}

func p1dPreview(t *testing.T, b *p1cHTTPBrowser, text string, requirementID *uuid.UUID) (int, *p1dPreviewPayload) {
	t.Helper()
	body := map[string]any{"text": text}
	if requirementID != nil {
		body["requirement_id"] = requirementID.String()
	}
	code, raw := b.do(t, http.MethodPost, "/api/v1/requirements/preview", body)
	if code != http.StatusOK {
		return code, nil
	}
	var payload p1dPreviewPayload
	decodeP1CData(t, raw, &payload)
	return code, &payload
}

func p1dConfirmRaw(t *testing.T, b *p1cHTTPBrowser, requirementID uuid.UUID, version int, digest string) (int, []byte) {
	t.Helper()
	return b.do(t, http.MethodPost, "/api/v1/requirements/"+requirementID.String()+"/confirm",
		map[string]any{"version": version, "digest": digest})
}

func p1dConfirm(t *testing.T, b *p1cHTTPBrowser, requirementID uuid.UUID, version int, digest string) (int, *domain.OwnerRequirement) {
	t.Helper()
	code, raw := p1dConfirmRaw(t, b, requirementID, version, digest)
	if code != http.StatusOK {
		return code, nil
	}
	var requirement domain.OwnerRequirement
	decodeP1CData(t, raw, &requirement)
	return code, &requirement
}

func p1dConfirmConflict(t *testing.T, b *p1cHTTPBrowser, requirementID uuid.UUID, version int, digest, wantError string) {
	t.Helper()
	code, raw := p1dConfirmRaw(t, b, requirementID, version, digest)
	var envelope struct {
		Success bool   `json:"success"`
		Error   string `json:"error"`
	}
	if err := json.Unmarshal(raw, &envelope); err != nil || code != http.StatusConflict ||
		envelope.Success || envelope.Error != wantError {
		t.Fatalf("stale confirmation code=%d body=%s want 409 error=%q", code, raw, wantError)
	}
}

func p1dRequirementSnapshot(t *testing.T, ctx context.Context, db *postgres.DB, ownerID, requirementID uuid.UUID) string {
	t.Helper()
	var snapshot string
	if err := db.Pool.QueryRow(ctx, `SELECT format(
		'status=%s current=%s confirmed=%s updated=%s versions=%s confirmed_versions=%s interests=%s approvals=%s outbound=%s matches=%s conversations=%s audits=%s',
		r.status, r.current_version, COALESCE(r.confirmed_version,0), r.updated_at::text,
		(SELECT COUNT(*) FROM owner_requirement_versions v WHERE v.requirement_id=r.id),
		(SELECT COUNT(*) FROM owner_requirement_versions v WHERE v.requirement_id=r.id AND (v.status='confirmed' OR v.confirmed_at IS NOT NULL)),
		(SELECT COUNT(*) FROM interests i WHERE i.user_id=r.owner_id),
		(SELECT COUNT(*) FROM action_approvals),
		(SELECT COUNT(*) FROM outbound_messages),
		(SELECT COUNT(*) FROM offer_match_results),
		(SELECT COUNT(*) FROM conversations),
		(SELECT COUNT(*) FROM audit_logs))
		FROM owner_requirements r WHERE r.id=$1 AND r.owner_id=$2`, requirementID, ownerID).Scan(&snapshot); err != nil {
		t.Fatal(err)
	}
	return snapshot
}

// B18: authenticated HTTP owners can preview, clarify, correct, confirm and
// abandon requirements; stale, duplicate, concurrent and cross-buyer paths
// preserve one exact owner-bound activation and survive a restart.
func TestP1DRequirementClarifyConfirmConcurrentRestartAndIsolation(t *testing.T) {
	ctx := context.Background()
	db := database(t, true)
	base, svc := newP1CProductionServer(t, db)
	if err := svc.Bootstrap(ctx, uuid.New(), "p1dadmin", "P1dAdminPass123!"); err != nil {
		t.Fatal(err)
	}
	admin := newP1CBrowser(t, base)
	admin.login(t, "p1dadmin", "P1dAdminPass123!")
	ownerA := createP1CUser(t, admin, "buyer", "p1d_navida", "P1dBuyerPass123!")
	ownerB := createP1CUser(t, admin, "buyer", "p1d_bahram", "P1dBuyerPass123!")
	buyerA := newP1CBrowser(t, base)
	buyerA.login(t, "p1d_navida", "P1dBuyerPass123!")
	buyerB := newP1CBrowser(t, base)
	buyerB.login(t, "p1d_bahram", "P1dBuyerPass123!")
	productRepo := postgres.NewProductRepo(db)
	rice := &domain.Product{ID: uuid.New(), Name: "برنج طارم ایرانی", NormalizedName: "برنج طارم ایرانی", Category: "Food"}
	phone := &domain.Product{ID: uuid.New(), Name: "آیفون ۱۵ پرو", NormalizedName: "آیفون ۱۵ پرو", Category: "Smartphone"}
	for _, p := range []*domain.Product{rice, phone} {
		if err := productRepo.Create(ctx, p); err != nil {
			t.Fatal(err)
		}
	}
	if err := productRepo.AddAlias(ctx, &domain.ProductAlias{ProductID: rice.ID, Alias: "برنج طارم",
		NormalizedAlias: "برنج طارم", Locale: "fa", AliasType: "alternative_name"}); err != nil {
		t.Fatal(err)
	}
	requestRepo := postgres.NewOwnerRequestRepo(db)

	// Missing quantity is a blocking clarification; the ambiguous draft cannot activate.
	code, first := p1dPreview(t, buyerA, "دنبال برنج طارم ایرانی هستم تا کیلویی ۲۵۰ هزار تومان تهران", nil)
	if code != http.StatusOK || first.Requirement.Status != domain.RequirementStatusDraft || first.Preview.Quantity != nil {
		t.Fatalf("ambiguous preview status=%d payload=%+v", code, first)
	}
	if code, _ := p1dConfirm(t, buyerA, first.Requirement.ID, first.Preview.Version, first.Preview.Digest); code != http.StatusConflict {
		t.Fatalf("ambiguous draft confirmation status=%d", code)
	}
	var active int
	if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM interests WHERE product_id=$1 AND buy_enabled`, rice.ID).Scan(&active); err != nil || active != 0 {
		t.Fatalf("ambiguous draft activated %d interests, err=%v", active, err)
	}

	// The owner corrects the request. The previous version remains historical and
	// its obsolete digest is rejected; the current exact version confirms once.
	code, clarified := p1dPreview(t, buyerA,
		"دنبال ۲۰ کیلو برنج طارم ایرانی هستم، ترجیحاً تولید امسال، تا کیلویی ۲۵۰ هزار تومان، برای تهران تا آخر هفته.",
		&first.Requirement.ID)
	if code != http.StatusOK || clarified.Requirement.CurrentVersion != 2 || clarified.Preview.Digest == first.Preview.Digest {
		t.Fatalf("clarified preview status=%d payload=%+v", code, clarified)
	}
	if clarified.Preview.ProductID == nil || *clarified.Preview.ProductID != rice.ID ||
		clarified.Preview.Quantity == nil || *clarified.Preview.Quantity != 20 ||
		clarified.Preview.Unit != "kg" || clarified.Preview.PriceBasis != "unit" ||
		clarified.Preview.Location != "تهران" || clarified.Preview.Deadline == nil ||
		clarified.Preview.MaxPriceAmount == nil || *clarified.Preview.MaxPriceAmount != 250_000 ||
		clarified.Preview.MaxPriceCurrency != domain.CurrencyToman {
		t.Fatalf("clarified structured preview incomplete: %+v", clarified.Preview)
	}
	beforeStale := p1dRequirementSnapshot(t, ctx, db, ownerA, first.Requirement.ID)
	p1dConfirmConflict(t, buyerA, first.Requirement.ID, first.Preview.Version, first.Preview.Digest,
		"requirement version 1 is not current (current=2)")
	if afterStale := p1dRequirementSnapshot(t, ctx, db, ownerA, first.Requirement.ID); afterStale != beforeStale {
		t.Fatalf("obsolete preview mutation: %s -> %s", beforeStale, afterStale)
	}
	code, confirmed := p1dConfirm(t, buyerA, first.Requirement.ID, clarified.Preview.Version, clarified.Preview.Digest)
	if code != http.StatusOK || confirmed.Status != domain.RequirementStatusConfirmed ||
		confirmed.ConfirmedVersion == nil || *confirmed.ConfirmedVersion != 2 ||
		confirmed.Current == nil || confirmed.Current.PriceBasis != "unit" {
		t.Fatalf("current confirmation status=%d requirement=%+v", code, confirmed)
	}
	var interestVersion int64
	if err := db.Pool.QueryRow(ctx, `SELECT version FROM interests WHERE user_id=$1 AND product_id=$2`, ownerA, rice.ID).Scan(&interestVersion); err != nil {
		t.Fatal(err)
	}
	// Duplicate confirmation is idempotent and does not bump the active version.
	code, duplicate := p1dConfirm(t, buyerA, first.Requirement.ID, 2, clarified.Preview.Digest)
	if code != http.StatusOK || duplicate.CurrentVersion != 2 {
		t.Fatalf("duplicate confirmation status=%d requirement=%+v", code, duplicate)
	}
	var afterDuplicate int64
	if err := db.Pool.QueryRow(ctx, `SELECT version FROM interests WHERE user_id=$1 AND product_id=$2`, ownerA, rice.ID).Scan(&afterDuplicate); err != nil || afterDuplicate != interestVersion {
		t.Fatalf("duplicate confirmation bumped interest %d -> %d err=%v", interestVersion, afterDuplicate, err)
	}

	// A restart between an immutable preview and confirmation preserves the exact
	// identity and accepts the reviewed digest.
	code, restartPreview := p1dPreview(t, buyerA, "خرید ۲ عدد آیفون ۱۵ پرو تهران", nil)
	if code != http.StatusOK || restartPreview.Requirement.Status != domain.RequirementStatusDraft ||
		restartPreview.Preview.ProductID == nil || *restartPreview.Preview.ProductID != phone.ID {
		t.Fatalf("second preview status=%d payload=%+v", code, restartPreview)
	}
	base2, _ := newP1CProductionServer(t, db)
	restarted := newP1CBrowser(t, base2)
	restarted.login(t, "p1d_navida", "P1dBuyerPass123!")
	code, confirmedRestart := p1dConfirm(t, restarted, restartPreview.Requirement.ID,
		restartPreview.Preview.Version, restartPreview.Preview.Digest)
	if code != http.StatusOK || confirmedRestart.ConfirmedVersion == nil || *confirmedRestart.ConfirmedVersion != 1 {
		t.Fatalf("confirmation after restart status=%d requirement=%+v", code, confirmedRestart)
	}

	// Editing an active requirement creates an immutable new draft; concurrent
	// confirmations of the same version activate one confirmed version and one
	// interest mutation.
	code, edit := p1dPreview(t, buyerA, "خرید ۳ عدد آیفون ۱۵ پرو تهران", &restartPreview.Requirement.ID)
	if code != http.StatusOK || edit.Requirement.CurrentVersion != 2 || edit.Requirement.Status != domain.RequirementStatusDraft {
		t.Fatalf("edit preview status=%d payload=%+v", code, edit)
	}
	const racers = 8
	var wg sync.WaitGroup
	codes := make(chan int, racers)
	for i := 0; i < racers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			code, _ := p1dConfirm(t, buyerA, edit.Requirement.ID, edit.Preview.Version, edit.Preview.Digest)
			codes <- code
		}()
	}
	wg.Wait()
	close(codes)
	for code := range codes {
		if code != http.StatusOK {
			t.Fatalf("concurrent confirmation returned %d", code)
		}
	}
	if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM owner_requirement_versions
		WHERE requirement_id=$1 AND status='confirmed'`, edit.Requirement.ID).Scan(&active); err != nil || active != 1 {
		t.Fatalf("concurrent confirmation confirmed=%d err=%v", active, err)
	}
	var phoneInterestVersion int64
	if err := db.Pool.QueryRow(ctx, `SELECT version FROM interests WHERE user_id=$1 AND product_id=$2`, ownerA, phone.ID).Scan(&phoneInterestVersion); err != nil || phoneInterestVersion != 2 {
		t.Fatalf("concurrent confirmation interest version=%d err=%v, want 2", phoneInterestVersion, err)
	}

	// Another buyer cannot preview edits, read, confirm or abandon this owner's requirement.
	otherPreview := "خرید ۲ عدد آیفون ۱۵ پرو تهران"
	if code, _ := p1dPreview(t, buyerB, otherPreview, &edit.Requirement.ID); code != http.StatusNotFound {
		t.Fatalf("cross-buyer edit preview status=%d", code)
	}
	if code, _ := buyerB.do(t, http.MethodGet, "/api/v1/requirements/"+edit.Requirement.ID.String(), nil); code != http.StatusNotFound {
		t.Fatalf("cross-buyer read status=%d", code)
	}
	if code, _ := p1dConfirm(t, buyerB, edit.Requirement.ID, 2, edit.Preview.Digest); code != http.StatusNotFound {
		t.Fatalf("cross-buyer confirmation status=%d", code)
	}
	if code, _ := buyerB.do(t, http.MethodPost, "/api/v1/requirements/"+edit.Requirement.ID.String()+"/abandon", nil); code != http.StatusNotFound {
		t.Fatalf("cross-buyer abandon status=%d", code)
	}

	// Distinct requirements for the same owner/product remain distinguishable,
	// and abandoning an active requirement stops its future use.
	code, distinct := p1dPreview(t, buyerA, "خرید ۴ عدد آیفون ۱۵ پرو تهران", nil)
	if code != http.StatusOK || distinct.Requirement.ID == edit.Requirement.ID {
		t.Fatalf("distinct requirement preview status=%d id=%s", code, distinct.Requirement.ID)
	}
	code, distinctConfirmed := p1dConfirm(t, buyerA, distinct.Requirement.ID, distinct.Preview.Version, distinct.Preview.Digest)
	if code != http.StatusOK || distinctConfirmed.ConfirmedVersion == nil {
		t.Fatalf("distinct requirement confirm status=%d requirement=%+v", code, distinctConfirmed)
	}
	code, listed := buyerA.do(t, http.MethodGet, "/api/v1/requirements", nil)
	if code != http.StatusOK {
		t.Fatalf("list requirements status=%d body=%s", code, listed)
	}
	var all []domain.OwnerRequirement
	decodeP1CData(t, listed, &all)
	seenIDs := map[uuid.UUID]bool{}
	for _, r := range all {
		seenIDs[r.ID] = true
	}
	if !seenIDs[first.Requirement.ID] || !seenIDs[restartPreview.Requirement.ID] || !seenIDs[distinct.Requirement.ID] {
		t.Fatalf("distinct requirements missing from list: %+v", seenIDs)
	}
	if code, body := buyerA.do(t, http.MethodPost, "/api/v1/requirements/"+distinct.Requirement.ID.String()+"/abandon", nil); code != http.StatusOK {
		t.Fatalf("abandon status=%d body=%s", code, body)
	}
	if _, err := requestRepo.Get(ctx, ownerA, distinct.Requirement.ID); err != nil {
		t.Fatalf("abandoned requirement lookup: %v", err)
	}
	if code, _ := buyerA.do(t, http.MethodPost, "/api/v1/requirements/"+distinct.Requirement.ID.String()+"/shortlist", nil); code == http.StatusOK {
		t.Fatal("abandoned requirement still produced an actionable shortlist")
	}
	if ownerA == ownerB {
		t.Fatal("fixture buyers must be distinct")
	}
}
