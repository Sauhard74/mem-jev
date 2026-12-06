package credit_test

import (
	"strings"
	"testing"
	"time"

	memjevv1 "github.com/sauhard74/mem-jev/gen/memjev/v1"
	"github.com/sauhard74/mem-jev/internal/credit"
	"github.com/sauhard74/mem-jev/internal/domain"
	"github.com/sauhard74/mem-jev/internal/evidence"
	"github.com/sauhard74/mem-jev/internal/selection"
	"github.com/sauhard74/mem-jev/internal/store/storetest"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestAssignNeverCreditsTaintedOrUntrustedTraces(t *testing.T) {
	created := time.Date(2026, 9, 20, 4, 0, 0, 0, time.UTC)
	selected, err := selection.NewRecord(storetest.SelectionDraft(t, "tenant_a", 'a'), strings.Repeat("d", 64), created, created.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := credit.NewRuleManifest("credit.v1", 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name    string
		trust   domain.Trust
		require bool
		state   domain.OutcomeState
		verdict memjevv1.EvidenceVerdict
		want    credit.Class
		reason  string
	}{
		{name: "clean success", trust: domain.TrustClean, state: domain.OutcomeStateVerifiedSuccess, verdict: memjevv1.EvidenceVerdict_EVIDENCE_VERDICT_SATISFIED, want: credit.CausalSuccess},
		{name: "clean success when trust required", trust: domain.TrustClean, require: true, state: domain.OutcomeStateVerifiedSuccess, verdict: memjevv1.EvidenceVerdict_EVIDENCE_VERDICT_SATISFIED, want: credit.CausalSuccess},
		{name: "untagged success by default", trust: domain.TrustUnknown, state: domain.OutcomeStateVerifiedSuccess, verdict: memjevv1.EvidenceVerdict_EVIDENCE_VERDICT_SATISFIED, want: credit.CausalSuccess},
		{name: "untagged success when trust required", trust: domain.TrustUnknown, require: true, state: domain.OutcomeStateVerifiedSuccess, verdict: memjevv1.EvidenceVerdict_EVIDENCE_VERDICT_SATISFIED, want: credit.Unattributable, reason: "untrusted_trace"},
		{name: "tainted success", trust: domain.TrustTainted, state: domain.OutcomeStateVerifiedSuccess, verdict: memjevv1.EvidenceVerdict_EVIDENCE_VERDICT_SATISFIED, want: credit.Unattributable, reason: "tainted_trace"},
		{name: "tainted failure", trust: domain.TrustTainted, state: domain.OutcomeStateVerifiedFailure, verdict: memjevv1.EvidenceVerdict_EVIDENCE_VERDICT_FAILED, want: credit.Unattributable, reason: "tainted_trace"},
		{name: "tainted success when trust required", trust: domain.TrustTainted, require: true, state: domain.OutcomeStateVerifiedSuccess, verdict: memjevv1.EvidenceVerdict_EVIDENCE_VERDICT_SATISFIED, want: credit.Unattributable, reason: "tainted_trace"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			outcome, canonicalErr := evidence.Canonicalize("tenant_a", &memjevv1.RecordOutcomeRequest{TraceId: "tr_" + strings.Repeat("a", 64), Evidence: []*memjevv1.OutcomeEvidence{{ClientEvidenceId: "ev_1", Class: memjevv1.EvidenceClass_EVIDENCE_CLASS_GOAL_PREDICATE, Verdict: test.verdict, PredicateId: "goal.done", VerifierId: "verifier", ObservedAt: timestamppb.New(created.Add(time.Minute))}}})
			if canonicalErr != nil {
				t.Fatal(canonicalErr)
			}
			record, assignErr := credit.Assign(credit.AssignmentRequest{Manifest: manifest, Selection: selected, Outcome: outcome, Evaluation: evidence.Result{State: test.state}, InjectionID: selected.InjectionID, TaskExecutionID: selection.TaskExecutionID(selected.InjectionID), Now: created.Add(10 * time.Minute), TraceTrust: test.trust, RequireTrust: test.require})
			if assignErr != nil || record.Class != test.want || credit.Validate(record) != nil {
				t.Fatalf("record=%#v error=%v", record, assignErr)
			}
			if test.want == credit.Unattributable && record.ProcedureVersionID != "" {
				t.Fatalf("uncredited outcome still names a procedure: %#v", record)
			}
			if test.reason != "" && !strings.Contains(strings.Join(record.ReasonCodes, ","), test.reason) {
				t.Fatalf("reasons = %v", record.ReasonCodes)
			}
		})
	}
}

func TestTaintedReclassifiesEarnedCreditAsUnattributable(t *testing.T) {
	created := time.Date(2026, 9, 20, 4, 0, 0, 0, time.UTC)
	selected, err := selection.NewRecord(storetest.SelectionDraft(t, "tenant_a", 'a'), strings.Repeat("d", 64), created, created.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := credit.NewRuleManifest("credit.v1", 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	outcome, err := evidence.Canonicalize("tenant_a", &memjevv1.RecordOutcomeRequest{TraceId: "tr_" + strings.Repeat("a", 64), Evidence: []*memjevv1.OutcomeEvidence{{ClientEvidenceId: "ev_1", Class: memjevv1.EvidenceClass_EVIDENCE_CLASS_GOAL_PREDICATE, Verdict: memjevv1.EvidenceVerdict_EVIDENCE_VERDICT_SATISFIED, PredicateId: "goal.done", VerifierId: "verifier", ObservedAt: timestamppb.New(created.Add(time.Minute))}}})
	if err != nil {
		t.Fatal(err)
	}
	earned, err := credit.Assign(credit.AssignmentRequest{Manifest: manifest, Selection: selected, Outcome: outcome, Evaluation: evidence.Result{State: domain.OutcomeStateVerifiedSuccess}, InjectionID: selected.InjectionID, TaskExecutionID: selection.TaskExecutionID(selected.InjectionID), Now: created.Add(10 * time.Minute), TraceTrust: domain.TrustClean})
	if err != nil || earned.Class != credit.CausalSuccess || earned.ProcedureVersionID == "" {
		t.Fatalf("earned = %#v, %v", earned, err)
	}
	revoked, err := credit.Tainted(earned)
	if err != nil || credit.Validate(revoked) != nil {
		t.Fatalf("revoked = %#v, %v", revoked, err)
	}
	if revoked.ID != earned.ID || revoked.Class != credit.Unattributable || revoked.ProcedureVersionID != earned.ProcedureVersionID || !strings.Contains(strings.Join(revoked.ReasonCodes, ","), "tainted_trace") || revoked.ContentHash == earned.ContentHash {
		t.Fatalf("revoked = %#v", revoked)
	}
	again, err := credit.Tainted(revoked)
	if err != nil || again.ContentHash != revoked.ContentHash {
		t.Fatalf("second taint = %#v, %v", again, err)
	}
	tampered := earned
	tampered.Class = credit.AssociatedSuccess
	if _, err := credit.Tainted(tampered); err == nil {
		t.Fatal("tampered credit was accepted")
	}
}
