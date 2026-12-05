package workflow

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/sauhard74/mem-jev/internal/domain"
	"github.com/sauhard74/mem-jev/internal/projection"
	"github.com/sauhard74/mem-jev/internal/retrieval"
)

func runAllStages(t *testing.T, processor *Processor, request StartRequest) []StageResult {
	t.Helper()
	prior := ""
	results := []StageResult{}
	for _, stage := range []Stage{StageLoad, StageEvaluate, StageBuildGraph, StageSynthesize, StagePublish} {
		stageRequest := StageRequest{SchemaVersion: "stage-request.v1", Input: request.Input, Stage: stage, PriorHash: prior}
		var result StageResult
		var err error
		switch stage {
		case StageLoad:
			result, err = processor.Load(context.Background(), stageRequest)
		case StageEvaluate:
			result, err = processor.Evaluate(context.Background(), stageRequest)
		case StageBuildGraph:
			result, err = processor.BuildGraph(context.Background(), stageRequest)
		case StageSynthesize:
			result, err = processor.Synthesize(context.Background(), stageRequest)
		case StagePublish:
			result, err = processor.Publish(context.Background(), stageRequest)
		}
		if err != nil {
			t.Fatalf("%s: %v", stage, err)
		}
		results = append(results, result)
		if result.Status == StageStatusTerminal {
			return results
		}
		prior = result.ArtifactHash
	}
	return results
}

func publishedDocument(t *testing.T, processor *Processor, request StartRequest) retrieval.Document {
	t.Helper()
	artifact, err := processor.artifacts.GetStageArtifact(context.Background(), request.Input.TenantID, request.WorkflowID, StagePublish)
	if err != nil {
		t.Fatal(err)
	}
	var payload struct {
		VersionID string `json:"procedure_version_id"`
	}
	if err := json.Unmarshal(artifact.Payload, &payload); err != nil || payload.VersionID == "" {
		t.Fatalf("publish payload = %s, %v", artifact.Payload, err)
	}
	projections := processor.projections.(interface {
		RetrievalDocument(context.Context, domain.TenantID, string, uint64) (retrieval.Document, error)
	})
	document, err := projections.RetrievalDocument(context.Background(), request.Input.TenantID, payload.VersionID, 1)
	if err != nil {
		t.Fatal(err)
	}
	return document
}

func TestTaintedTracesAreNeverSynthesized(t *testing.T) {
	for _, withOutcome := range []bool{true, false} {
		processor, projections, request := testProcessorWithTrust(t, withOutcome, domain.TrustTainted)
		results := runAllStages(t, processor, request)
		if len(results) != 1 || results[0].Status != StageStatusTerminal || results[0].Code != "tainted_trace" {
			t.Fatalf("withOutcome=%v results = %#v", withOutcome, results)
		}
		counts, err := projections.Counts(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if counts != (projection.Counts{}) {
			t.Fatalf("tainted trace published: %#v", counts)
		}
		artifact, err := processor.artifacts.GetStageArtifact(context.Background(), request.Input.TenantID, request.WorkflowID, StageLoad)
		if err != nil {
			t.Fatal(err)
		}
		if string(artifact.Payload) != `{"trust":"tainted"}` {
			t.Fatalf("tainted load artifact kept the trace: %s", artifact.Payload)
		}
	}
}

func TestTrustIsProvenanceOnlyAndNeverChangesProcedureIdentity(t *testing.T) {
	documents := map[domain.Trust]retrieval.Document{}
	for _, trust := range []domain.Trust{domain.TrustUnknown, domain.TrustClean} {
		processor, _, request := testProcessorWithTrust(t, true, trust)
		results := runAllStages(t, processor, request)
		if last := results[len(results)-1]; len(results) != 5 || last.Status != StageStatusReady {
			t.Fatalf("trust=%q results = %#v", trust, results)
		}
		documents[trust] = publishedDocument(t, processor, request)
	}
	clean, unknown := documents[domain.TrustClean], documents[domain.TrustUnknown]
	if clean.Trust != domain.TrustClean || unknown.Trust != domain.TrustUnknown {
		t.Fatalf("provenance clean=%q unknown=%q", clean.Trust, unknown.Trust)
	}
	if clean.ProcedureVersionID != unknown.ProcedureVersionID || clean.ProcedureID != unknown.ProcedureID || clean.EnvironmentScopeHash != unknown.EnvironmentScopeHash || len(clean.Environment) != len(unknown.Environment) {
		t.Fatalf("trust changed identity: %q/%q", clean.ProcedureVersionID, unknown.ProcedureVersionID)
	}
	for _, fact := range clean.Environment {
		if fact.Name == domain.TrustFieldName {
			t.Fatal("trust became a required environment fact")
		}
	}
}

type taintedAtPublish struct {
	projection.Repository
	calls int
}

func (r *taintedAtPublish) Publish(context.Context, projection.Projection) (projection.PublishReceipt, error) {
	r.calls++
	return projection.PublishReceipt{}, fmt.Errorf("store publish projection: %w", projection.ErrTaintedTrace)
}

func TestATraceTaintedBeforePublishEndsWithoutAProcedure(t *testing.T) {
	processor, projections, request := testProcessorWithTrust(t, true, domain.TrustClean)
	tainted := &taintedAtPublish{Repository: projections}
	processor.projections = tainted
	results := runAllStages(t, processor, request)
	last := results[len(results)-1]
	if len(results) != 5 || last.Status != StageStatusTerminal || last.Code != "tainted_trace" || tainted.calls != 1 {
		t.Fatalf("results = %#v calls=%d", results, tainted.calls)
	}
	counts, err := projections.Counts(context.Background())
	if err != nil || counts != (projection.Counts{}) {
		t.Fatalf("counts = %#v, %v", counts, err)
	}
}
