//go:build integration

package surreal

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/sauhard74/mem-jev/internal/archive"
	"github.com/sauhard74/mem-jev/internal/domain"
	"github.com/sauhard74/mem-jev/internal/projection"
	"github.com/sauhard74/mem-jev/internal/retrieval"
	"github.com/sauhard74/mem-jev/internal/store"
	"github.com/sauhard74/mem-jev/internal/store/storetest"
	surrealdb "github.com/surrealdb/surrealdb.go"
)

func storedVersionTrust(t *testing.T, db *surrealdb.DB, tenantID domain.TenantID, versionID string) string {
	t.Helper()
	rows, err := surrealdb.Query[[]struct {
		Trust *string `json:"trust"`
	}](context.Background(), db, `SELECT trust FROM procedure_version WHERE tenant_id = $tenant_id AND procedure_version_id = $id`, map[string]any{"tenant_id": string(tenantID), "id": versionID})
	if err != nil || rows == nil || len((*rows)[0].Result) != 1 {
		t.Fatalf("version trust rows = %#v, %v", rows, err)
	}
	if value := (*rows)[0].Result[0].Trust; value != nil {
		return *value
	}
	return ""
}

func TestTraceTrustIsStoredAndOnlyEverDowngraded(t *testing.T) {
	ctx := context.Background()
	db := projectionDatabase(t)
	ingest := NewIngestRepository(db)
	outcomes := NewOutcomeRepository(db)
	request := storetest.ValidCommitRequest(t)
	request.Trust = domain.TrustClean
	if _, err := ingest.Commit(ctx, request); err != nil {
		t.Fatal(err)
	}
	traceID := request.Batch.Trace.ID
	if trust, err := outcomes.TraceTrust(ctx, request.TenantID, traceID); err != nil || trust != domain.TrustClean {
		t.Fatalf("clean trace = %q, %v", trust, err)
	}
	tainted := request
	tainted.IdempotencyKeyHash = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
	tainted.Trust = domain.TrustTainted
	if _, err := ingest.Commit(ctx, tainted); err != nil {
		t.Fatal(err)
	}
	if trust, err := outcomes.TraceTrust(ctx, request.TenantID, traceID); err != nil || trust != domain.TrustTainted {
		t.Fatalf("after tainted resend = %q, %v", trust, err)
	}
	cleanAgain := request
	cleanAgain.IdempotencyKeyHash = "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"
	if _, err := ingest.Commit(ctx, cleanAgain); err != nil {
		t.Fatal(err)
	}
	if trust, err := outcomes.TraceTrust(ctx, request.TenantID, traceID); err != nil || trust != domain.TrustTainted {
		t.Fatalf("a clean resend upgraded a tainted trace: %q, %v", trust, err)
	}
	if trust, err := outcomes.TraceTrust(ctx, "tenant_b", traceID); err != nil || trust != domain.TrustUnknown {
		t.Fatalf("other scope = %q, %v", trust, err)
	}
	loader := &WorkflowSourceLoader{db: db}
	row, found, err := findTraceSource(ctx, loader.db, request.TenantID, traceID)
	if err != nil || !found || row.Trust == nil || *row.Trust != "tainted" {
		t.Fatalf("loader trust = %#v found=%v err=%v", row.Trust, found, err)
	}
}

func TestUntaggedTraceHasNoTrust(t *testing.T) {
	ctx := context.Background()
	db := projectionDatabase(t)
	request := storetest.ValidCommitRequest(t)
	if _, err := NewIngestRepository(db).Commit(ctx, request); err != nil {
		t.Fatal(err)
	}
	if trust, err := NewOutcomeRepository(db).TraceTrust(ctx, request.TenantID, request.Batch.Trace.ID); err != nil || trust != domain.TrustUnknown {
		t.Fatalf("untagged = %q, %v", trust, err)
	}
}

func TestProcedureProvenanceKeepsTheLeastTrustedTeacher(t *testing.T) {
	ctx := context.Background()
	db := projectionDatabase(t)
	seedProjectionOutcomes(t, db)
	seedScopeOutcomes(t, db, "tenant_a__alice")
	first := storetest.ValidProjectionForTenant(t, "tenant_a__alice", 1, false)
	cleanDocument, err := retrieval.ReviseTrust(first.RetrievalDocument, domain.TrustClean)
	if err != nil {
		t.Fatal(err)
	}
	first.RetrievalDocument = cleanDocument
	projections := NewProjectionRepository(db)
	if _, err := projections.Publish(ctx, first); err != nil {
		t.Fatal(err)
	}
	versionID := first.Version.ID
	if got := storedVersionTrust(t, db, "tenant_a__alice", versionID); got != "clean" {
		t.Fatalf("version trust = %q", got)
	}
	lifecycleRepository := NewLifecycleRepository(db)
	described, err := lifecycleRepository.DescribeProcedures(ctx, "tenant_a__alice", "local", []string{versionID})
	if err != nil || len(described) != 1 || described[0].Trust != domain.TrustClean {
		t.Fatalf("described = %#v, %v", described, err)
	}
	relearned := storetest.ValidProjectionForTenant(t, "tenant_a__alice", 2, false)
	if relearned.Version.ID != versionID {
		t.Fatalf("fixture did not relearn the same version: %q vs %q", relearned.Version.ID, versionID)
	}
	if _, err := projections.Publish(ctx, relearned); err != nil {
		t.Fatal(err)
	}
	if got := storedVersionTrust(t, db, "tenant_a__alice", versionID); got != "" {
		t.Fatalf("version trust after untagged relearn = %q", got)
	}
	described, err = lifecycleRepository.DescribeProcedures(ctx, "tenant_a__alice", "local", []string{versionID})
	if err != nil || len(described) != 1 || described[0].Trust != domain.TrustUnknown {
		t.Fatalf("described after relearn = %#v, %v", described, err)
	}
	cleanAgain := storetest.ValidProjectionForTenant(t, "tenant_a__alice", 2, false)
	if cleanAgain.RetrievalDocument, err = retrieval.ReviseTrust(cleanAgain.RetrievalDocument, domain.TrustClean); err != nil {
		t.Fatal(err)
	}
	if _, err := projections.Publish(ctx, cleanAgain); err != nil {
		t.Fatal(err)
	}
	described, err = lifecycleRepository.DescribeProcedures(ctx, "tenant_a__alice", "local", []string{versionID})
	if err != nil || len(described) != 1 || described[0].Trust != domain.TrustUnknown {
		t.Fatalf("a clean relearn upgraded provenance: %#v, %v", described, err)
	}
}

func aliceTrace(t *testing.T, traceID domain.TraceID, key string, trust domain.Trust) store.CommitIngestRequest {
	t.Helper()
	request := storetest.ValidCommitRequest(t)
	request.TenantID, request.Batch.TenantID = "tenant_a__alice", "tenant_a__alice"
	archiveKey, err := archive.KeyFor("tenant_a__alice", request.Batch.SchemaVersion, request.Batch.Hash)
	if err != nil {
		t.Fatal(err)
	}
	request.Archive.Key = archiveKey
	request.Batch.Trace.ID = traceID
	request.IdempotencyKeyHash = key
	request.Trust = trust
	return request
}

func TestReplayingAReceivedBatchAsTaintedMarksItTainted(t *testing.T) {
	ctx := context.Background()
	db := projectionDatabase(t)
	request := storetest.ValidCommitRequest(t)
	request.Trust = domain.TrustClean
	ingest := NewIngestRepository(db)
	if _, err := ingest.Commit(ctx, request); err != nil {
		t.Fatal(err)
	}
	replay := request
	replay.Trust = domain.TrustTainted
	receipt, err := ingest.Commit(ctx, replay)
	if err != nil || receipt.TraceID != request.Batch.Trace.ID {
		t.Fatalf("replay = %#v, %v", receipt, err)
	}
	if trust, err := NewOutcomeRepository(db).TraceTrust(ctx, request.TenantID, request.Batch.Trace.ID); err != nil || trust != domain.TrustTainted {
		t.Fatalf("after tainted replay = %q, %v", trust, err)
	}
	cleanReplay := request
	if _, err := ingest.Commit(ctx, cleanReplay); err != nil {
		t.Fatal(err)
	}
	if trust, _ := NewOutcomeRepository(db).TraceTrust(ctx, request.TenantID, request.Batch.Trace.ID); trust != domain.TrustTainted {
		t.Fatalf("a clean replay upgraded the trace: %q", trust)
	}
}

func TestTaintingATraceRevisesTheProceduresItTaught(t *testing.T) {
	ctx := context.Background()
	db := projectionDatabase(t)
	seedProjectionOutcomes(t, db)
	seedScopeOutcomes(t, db, "tenant_a__alice")
	learned := storetest.ValidProjectionForTenant(t, "tenant_a__alice", 1, false)
	ingest := NewIngestRepository(db)
	if _, err := ingest.Commit(ctx, aliceTrace(t, learned.Manifest.TraceID, strings.Repeat("e", 64), domain.TrustClean)); err != nil {
		t.Fatal(err)
	}
	var err error
	if learned.RetrievalDocument, err = retrieval.ReviseTrust(learned.RetrievalDocument, domain.TrustClean); err != nil {
		t.Fatal(err)
	}
	if _, err := NewProjectionRepository(db).Publish(ctx, learned); err != nil {
		t.Fatal(err)
	}
	versionID := learned.Version.ID
	describer := NewLifecycleRepository(db)
	if described, err := describer.DescribeProcedures(ctx, "tenant_a__alice", "local", []string{versionID}); err != nil || len(described) != 1 || described[0].Trust != domain.TrustClean {
		t.Fatalf("before = %#v, %v", described, err)
	}
	if _, err := ingest.Commit(ctx, aliceTrace(t, learned.Manifest.TraceID, strings.Repeat("f", 64), domain.TrustTainted)); err != nil {
		t.Fatal(err)
	}
	if got := storedVersionTrust(t, db, "tenant_a__alice", versionID); got != "" {
		t.Fatalf("version trust after taint = %q", got)
	}
	current, _, err := currentLifecycleDocument(ctx, db, "tenant_a__alice", versionID)
	if err != nil || current.Trust != domain.TrustUnknown || current.Lifecycle != "candidate" {
		t.Fatalf("served document after taint = %q %q, %v", current.Trust, current.Lifecycle, err)
	}
	if described, err := describer.DescribeProcedures(ctx, "tenant_a__alice", "local", []string{versionID}); err != nil || len(described) != 1 || described[0].Trust != domain.TrustUnknown {
		t.Fatalf("after = %#v, %v", described, err)
	}
}

func TestPublishRefusesATraceTaintedAfterLoad(t *testing.T) {
	ctx := context.Background()
	db := projectionDatabase(t)
	seedProjectionOutcomes(t, db)
	seedScopeOutcomes(t, db, "tenant_a__alice")
	learned := storetest.ValidProjectionForTenant(t, "tenant_a__alice", 1, false)
	ingest := NewIngestRepository(db)
	if _, err := ingest.Commit(ctx, aliceTrace(t, learned.Manifest.TraceID, strings.Repeat("e", 64), domain.TrustClean)); err != nil {
		t.Fatal(err)
	}
	if _, err := ingest.Commit(ctx, aliceTrace(t, learned.Manifest.TraceID, strings.Repeat("f", 64), domain.TrustTainted)); err != nil {
		t.Fatal(err)
	}
	if _, err := NewProjectionRepository(db).Publish(ctx, learned); !errors.Is(err, projection.ErrTaintedTrace) {
		t.Fatalf("publish of a tainted trace = %v", err)
	}
	rows, err := surrealdb.Query[[]map[string]any](ctx, db, `SELECT procedure_version_id FROM procedure_version WHERE tenant_id = "tenant_a__alice"`, nil)
	if err != nil || len((*rows)[0].Result) != 0 {
		t.Fatalf("a tainted trace published %#v, %v", rows, err)
	}
}
