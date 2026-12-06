package retrieval

import (
	"context"
	"testing"
	"time"

	"github.com/sauhard74/mem-jev/internal/domain"
)

func TestRetrieveReturnsProvenanceAndTrustNeverGatesRecall(t *testing.T) {
	for _, trust := range []domain.Trust{domain.TrustClean, domain.TrustUnknown} {
		document := learnedDocument(t, "pv_a", "active", "low")
		revised, err := ReviseTrust(document, trust)
		if err != nil {
			t.Fatal(err)
		}
		if len(revised.Environment) != 0 || revised.EnvironmentScopeHash != document.EnvironmentScopeHash || revised.ProcedureVersionID != document.ProcedureVersionID {
			t.Fatalf("trust changed the document's identity: %#v", revised)
		}
		steps := &fakeStepReader{steps: map[string][]PlanStep{"pv_a": safeSteps}}
		response, err := defaultServingService(t, []Document{revised}, steps, true).Retrieve(context.Background(), newServiceFixture(t, false).request)
		if err != nil {
			t.Fatal(err)
		}
		if response.Disposition != RunSelected || len(response.Candidates) != 1 || response.Candidates[0].Trust != trust {
			t.Fatalf("trust=%q response = %#v", trust, response)
		}
	}
}

func TestReviseTrustOnlyRecordsCleanOrUnknown(t *testing.T) {
	document := learnedDocument(t, "pv_a", "candidate", "low")
	clean, err := ReviseTrust(document, domain.TrustClean)
	if err != nil || clean.Trust != domain.TrustClean || ValidateDocument(clean) != nil || clean.ID == document.ID {
		t.Fatalf("clean = %#v, %v", clean, err)
	}
	tainted, err := ReviseTrust(clean, domain.TrustTainted)
	if err != nil || tainted.Trust != domain.TrustUnknown || ValidateDocument(tainted) != nil {
		t.Fatalf("tainted revision = %q, %v", tainted.Trust, err)
	}
	if tainted.ContentHash != document.ContentHash {
		t.Fatal("an unknown-trust document must hash like a document written before trust existed")
	}
	again, err := ReviseLifecycle(clean, "trial", 3, 0, validatedAt(t, clean), clean.ValidationPolicyVersion)
	if err != nil || again.Trust != domain.TrustClean {
		t.Fatalf("lifecycle revision dropped provenance: %q, %v", again.Trust, err)
	}
}

func validatedAt(t *testing.T, document Document) time.Time {
	t.Helper()
	at, err := time.Parse(time.RFC3339Nano, document.ValidatedAt)
	if err != nil {
		t.Fatal(err)
	}
	return at.Add(time.Minute)
}
