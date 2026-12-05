//go:build integration

package surreal

import (
	"context"
	"testing"

	"github.com/sauhard74/mem-jev/internal/domain"
	"github.com/sauhard74/mem-jev/internal/retrieval"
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
	described, err := lifecycleRepository.DescribeProcedures(ctx, "tenant_a__alice", []string{versionID})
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
	described, err = lifecycleRepository.DescribeProcedures(ctx, "tenant_a__alice", []string{versionID})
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
	described, err = lifecycleRepository.DescribeProcedures(ctx, "tenant_a__alice", []string{versionID})
	if err != nil || len(described) != 1 || described[0].Trust != domain.TrustUnknown {
		t.Fatalf("a clean relearn upgraded provenance: %#v, %v", described, err)
	}
}
