package worker

import (
	"testing"

	"github.com/google/uuid"
	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/policy"
)

func TestDraftPurposeUsesSameAssessmentAsMatchDecision(t *testing.T) {
	missing := []domain.MissingField{domain.FieldCity}
	for _, tc := range []struct {
		name        string
		assessment  policy.Assessment
		missing     []domain.MissingField
		wantPurpose string
		wantFields  []domain.MissingField
	}{
		{
			name:        "eligible with gaps asks listing questions",
			assessment:  policy.Assessment{Decision: policy.DecisionEligible},
			missing:     missing,
			wantPurpose: domain.PurposeListingIntake,
			wantFields:  missing,
		},
		{
			name:        "unknown amount asks price only",
			assessment:  policy.Assessment{Decision: policy.DecisionUnknown, Reason: "offer price is unknown"},
			missing:     missing,
			wantPurpose: domain.PurposePriceClarification,
			wantFields:  []domain.MissingField{domain.FieldPrice},
		},
		{
			name:       "excluded never drafts even with a missing price",
			assessment: policy.Assessment{Decision: policy.DecisionExcluded, Reason: "required attribute does not match"},
			missing:    missing,
		},
		{
			name:       "unknown for another field is review-only",
			assessment: policy.Assessment{Decision: policy.DecisionUnknown, Reason: "price basis is unknown"},
			missing:    missing,
		},
		{
			name:       "eligible with nothing missing has nothing to ask",
			assessment: policy.Assessment{Decision: policy.DecisionEligible},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gotPurpose, gotFields := draftPurpose(tc.assessment, tc.missing)
			if gotPurpose != tc.wantPurpose {
				t.Fatalf("purpose = %q, want %q", gotPurpose, tc.wantPurpose)
			}
			if len(gotFields) != len(tc.wantFields) {
				t.Fatalf("fields = %v, want %v", gotFields, tc.wantFields)
			}
			for i := range gotFields {
				if gotFields[i] != tc.wantFields[i] {
					t.Fatalf("fields = %v, want %v", gotFields, tc.wantFields)
				}
			}
		})
	}
}

func TestHasUnknownPriceInterestOnlyCountsMissingAmounts(t *testing.T) {
	id := uuid.New()
	base := map[uuid.UUID]policy.Assessment{
		id: {Decision: policy.DecisionExcluded, Reason: "required attribute does not match"},
	}
	if hasUnknownPriceInterest(base) {
		t.Fatal("an excluded interest must not trigger price clarification")
	}
	base[id] = policy.Assessment{Decision: policy.DecisionUnknown, Reason: "offer price is unknown"}
	if !hasUnknownPriceInterest(base) {
		t.Fatal("a missing amount must trigger price clarification")
	}
	base[id] = policy.Assessment{Decision: policy.DecisionUnknown, Reason: "price basis is unknown"}
	if hasUnknownPriceInterest(base) {
		t.Fatal("an ambiguous basis must stay in review, not prompt the seller")
	}
}
