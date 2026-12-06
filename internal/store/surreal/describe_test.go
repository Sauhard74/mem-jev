//go:build integration

package surreal

import (
	"context"
	"testing"
	"time"

	"github.com/sauhard74/mem-jev/internal/lifecycle"
	"github.com/sauhard74/mem-jev/internal/store/storetest"
	surrealdb "github.com/surrealdb/surrealdb.go"
)

func tableCounts(t *testing.T, db *surrealdb.DB) map[string]int {
	t.Helper()
	counts := map[string]int{}
	for _, table := range []string{"retrieval_document", "outcome_credit", "procedure_version", "lifecycle_decision", "lifecycle_version_head", "step"} {
		rows, err := surrealdb.Query[[]struct {
			Count int `json:"count"`
		}](context.Background(), db, "SELECT count() AS count FROM "+table+" GROUP ALL", nil)
		if err != nil {
			t.Fatal(err)
		}
		if rows != nil && len(*rows) > 0 && len((*rows)[0].Result) > 0 {
			counts[table] = (*rows)[0].Result[0].Count
		}
	}
	return counts
}

func TestDescribeProceduresIsPerPersonReadOnlyAndMatchesLifecycleEvidence(t *testing.T) {
	ctx := context.Background()
	db := projectionDatabase(t)
	seedProjectionOutcomes(t, db)
	seedScopeOutcomes(t, db, "tenant_a__alice")
	seedScopeOutcomes(t, db, "tenant_a__bob")
	alice := storetest.ValidProjectionForTenant(t, "tenant_a__alice", 1, false)
	bob := storetest.ValidProjectionForTenant(t, "tenant_a__bob", 1, false)
	if _, err := NewProjectionRepository(db).Publish(ctx, alice); err != nil {
		t.Fatal(err)
	}
	if _, err := NewProjectionRepository(db).Publish(ctx, bob); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Second)
	for range 3 {
		seedCausalCredit(t, db, "tenant_a__alice", alice.Version.ID, "causal_success", now.Add(-2*time.Hour))
	}
	seedCausalCredit(t, db, "tenant_a__alice", alice.Version.ID, "causal_success", now.Add(-time.Hour))
	seedCausalCredit(t, db, "tenant_a__alice", alice.Version.ID, "causal_failure", now.Add(-30*time.Minute))
	seedCausalCredit(t, db, "tenant_a__alice", alice.Version.ID, "associated_success", now.Add(-20*time.Minute))
	seedCausalCredit(t, db, "tenant_a__alice", alice.Version.ID, "associated_failure", now.Add(-10*time.Minute))
	seedCausalCredit(t, db, "tenant_a__alice", alice.Version.ID, "unattributable", now.Add(-5*time.Minute))
	seedCausalCredit(t, db, "tenant_a__bob", alice.Version.ID, "causal_failure", now.Add(-time.Minute))
	seedCausalCredit(t, db, "tenant_a__bob", bob.Version.ID, "causal_success", now.Add(-time.Minute))

	repository := NewLifecycleRepository(db)
	before := tableCounts(t, db)
	described, err := repository.DescribeProcedures(ctx, "tenant_a__alice", "local", []string{alice.Version.ID, bob.Version.ID, "pv_missing"})
	if err != nil {
		t.Fatal(err)
	}
	if len(described) != 1 || described[0].ProcedureVersionID != alice.Version.ID || described[0].ProcedureID != alice.Family.ID {
		t.Fatalf("alice saw = %#v", described)
	}
	got := described[0]
	causal, err := repository.causalEvidence(ctx, "tenant_a__alice", alice.Version.ID, now.Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if got.Evidence.CausalSuccessCount != causal.CausalSuccessCount || got.Evidence.CausalFailureCount != causal.CausalFailureCount || got.Evidence.CausalSuccessCount != 4 || got.Evidence.CausalFailureCount != 1 {
		t.Fatalf("causal counts = %#v, lifecycle evidence = %#v", got.Evidence, causal)
	}
	if got.Evidence.AssociatedSuccessCount != 1 || got.Evidence.AssociatedFailureCount != 1 {
		t.Fatalf("associated counts = %#v", got.Evidence)
	}
	manifest, err := lifecycle.DefaultPolicy()
	if err != nil {
		t.Fatal(err)
	}
	if want := lifecycle.WilsonLowerBoundPPM(4, 5, manifest.WilsonZSquaredPPM); got.Evidence.WilsonLowerBoundPPM != want || want == 0 {
		t.Fatalf("wilson = %d want %d", got.Evidence.WilsonLowerBoundPPM, want)
	}
	if !got.Evidence.LatestCausalSuccessAt.Equal(now.Add(-time.Hour)) || !got.Evidence.LatestFailureAt.Equal(now.Add(-10*time.Minute)) {
		t.Fatalf("latest = %v / %v", got.Evidence.LatestCausalSuccessAt, got.Evidence.LatestFailureAt)
	}
	if got.State != lifecycle.Candidate || len(got.Steps) == 0 || got.Steps[0].ToolName == "" {
		t.Fatalf("state/steps = %q %#v", got.State, got.Steps)
	}
	if after := tableCounts(t, db); len(after) != len(before) {
		t.Fatalf("describe wrote: before=%v after=%v", before, after)
	} else {
		for table, count := range before {
			if after[table] != count {
				t.Fatalf("describe wrote to %s: before=%v after=%v", table, before, after)
			}
		}
	}

	bobView, err := repository.DescribeProcedures(ctx, "tenant_a__bob", "local", []string{alice.Version.ID})
	if err != nil || len(bobView) != 0 {
		t.Fatalf("bob saw alice's procedure = %#v, %v", bobView, err)
	}
	missing, err := repository.DescribeProcedures(ctx, "tenant_a__bob", "local", []string{"pv_never_existed"})
	if err != nil || len(missing) != 0 {
		t.Fatalf("missing = %#v, %v", missing, err)
	}
	bobOwn, err := repository.DescribeProcedures(ctx, "tenant_a__bob", "local", []string{bob.Version.ID})
	if err != nil || len(bobOwn) != 1 || bobOwn[0].Evidence.CausalSuccessCount != 1 || bobOwn[0].Evidence.CausalFailureCount != 0 {
		t.Fatalf("bob own = %#v, %v", bobOwn, err)
	}
	if _, err := repository.DescribeProcedures(ctx, "", "local", []string{alice.Version.ID}); err == nil {
		t.Fatal("empty scope accepted")
	}
	eleven := make([]string, 11)
	for index := range eleven {
		eleven[index] = alice.Version.ID + string(rune('a'+index))
	}
	if _, err := repository.DescribeProcedures(ctx, "tenant_a__alice", "local", eleven); err == nil {
		t.Fatal("eleven ids accepted")
	}
}

func TestDescribeProceduresReportsQuarantine(t *testing.T) {
	ctx := context.Background()
	db := projectionDatabase(t)
	seedProjectionOutcomes(t, db)
	seedScopeOutcomes(t, db, "tenant_a__alice")
	alice := storetest.ValidProjectionForTenant(t, "tenant_a__alice", 1, false)
	if _, err := NewProjectionRepository(db).Publish(ctx, alice); err != nil {
		t.Fatal(err)
	}
	if _, err := surrealdb.Query[any](ctx, db, `UPDATE procedure_version SET unsafe_outcome_count = 1 WHERE tenant_id = "tenant_a__alice" AND procedure_version_id = $id`, map[string]any{"id": alice.Version.ID}); err != nil {
		t.Fatal(err)
	}
	repository := NewLifecycleRepository(db)
	if err := repository.QuarantineUnsafe(ctx, "tenant_a__alice", []string{alice.Version.ID}); err != nil {
		t.Fatal(err)
	}
	described, err := repository.DescribeProcedures(ctx, "tenant_a__alice", "local", []string{alice.Version.ID})
	if err != nil || len(described) != 1 || described[0].State != lifecycle.Quarantined || described[0].Evidence.UnsafeOutcomeCount != 1 {
		t.Fatalf("quarantined = %#v, %v", described, err)
	}
}
