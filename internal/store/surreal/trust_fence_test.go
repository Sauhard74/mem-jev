//go:build integration

package surreal

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	memjevv1 "github.com/sauhard74/mem-jev/gen/memjev/v1"
	"github.com/sauhard74/mem-jev/internal/credit"
	"github.com/sauhard74/mem-jev/internal/domain"
	"github.com/sauhard74/mem-jev/internal/evidence"
	"github.com/sauhard74/mem-jev/internal/lifecycle"
	"github.com/sauhard74/mem-jev/internal/projection"
	"github.com/sauhard74/mem-jev/internal/selection"
	"github.com/sauhard74/mem-jev/internal/store"
	"github.com/sauhard74/mem-jev/internal/store/storetest"
	"github.com/sauhard74/mem-jev/internal/testinfra"
	surrealdb "github.com/surrealdb/surrealdb.go"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var fenceEngines = []string{"memory", "surrealkv:/tmp/kv"}

func engineDatabase(t *testing.T, engine string) *surrealdb.DB {
	t.Helper()
	db := testinfra.StartSurrealEngine(t, surrealImage, engine).DB
	if err := NewMigrator(db).Apply(context.Background()); err != nil {
		t.Fatal(err)
	}
	return db
}

func storedProcedureVersions(t *testing.T, db *surrealdb.DB, tenantID domain.TenantID) int {
	t.Helper()
	rows, err := surrealdb.Query[[]map[string]any](context.Background(), db, `SELECT procedure_version_id FROM procedure_version WHERE tenant_id = $tenant_id`, map[string]any{"tenant_id": string(tenantID)})
	if err != nil || rows == nil || len(*rows) == 0 {
		t.Fatalf("procedure versions = %#v, %v", rows, err)
	}
	return len((*rows)[0].Result)
}

func TestHoldCleanSourceConflictsWithConcurrentTaint(t *testing.T) {
	for _, engine := range fenceEngines {
		t.Run(strings.SplitN(engine, ":", 2)[0], func(t *testing.T) {
			ctx := context.Background()
			db := engineDatabase(t, engine)
			seedProjectionOutcomes(t, db)
			seedScopeOutcomes(t, db, "tenant_a__alice")
			learned := storetest.ValidProjectionForTenant(t, "tenant_a__alice", 1, false)
			traceID := learned.Manifest.TraceID
			if _, err := NewIngestRepository(db).Commit(ctx, aliceTrace(t, traceID, strings.Repeat("e", 64), domain.TrustClean)); err != nil {
				t.Fatal(err)
			}

			publishTx, err := db.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if err := holdCleanSource(ctx, publishTx, "tenant_a__alice", traceID); err != nil {
				t.Fatalf("hold: %v", err)
			}
			taintTx, err := db.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			taintErr := markTraceTainted(ctx, taintTx, "tenant_a__alice", traceID, time.Now().UTC())
			if taintErr == nil {
				taintErr = taintTx.Commit(ctx)
			} else {
				_ = taintTx.Cancel(ctx)
			}
			publishErr := publishTx.Commit(ctx)
			if taintErr == nil && publishErr == nil {
				t.Fatal("publish and taint both committed")
			}
			if taintErr == nil && !surrealdb.IsTransactionConflict(publishErr) {
				t.Fatalf("publish commit after taint = %v", publishErr)
			}
			if taintErr != nil {
				if !surrealdb.IsTransactionConflict(taintErr) {
					t.Fatalf("taint after publish hold = %v", taintErr)
				}
				if _, err := NewIngestRepository(db).Commit(ctx, aliceTrace(t, traceID, strings.Repeat("f", 64), domain.TrustTainted)); err != nil {
					t.Fatal(err)
				}
			}
			if trust, err := NewOutcomeRepository(db).TraceTrust(ctx, "tenant_a__alice", traceID); err != nil || trust != domain.TrustTainted {
				t.Fatalf("trust = %q, %v", trust, err)
			}
			if _, err := NewProjectionRepository(db).Publish(ctx, learned); !errors.Is(err, projection.ErrTaintedTrace) {
				t.Fatalf("publish retry = %v", err)
			}
			if count := storedProcedureVersions(t, db, "tenant_a__alice"); count != 0 {
				t.Fatalf("a tainted trace published %d versions", count)
			}
		})
	}
}

func TestTaintCommittedAfterPublishHoldConflictsAndRetries(t *testing.T) {
	for _, engine := range fenceEngines {
		t.Run(strings.SplitN(engine, ":", 2)[0], func(t *testing.T) {
			ctx := context.Background()
			db := engineDatabase(t, engine)
			seedProjectionOutcomes(t, db)
			seedScopeOutcomes(t, db, "tenant_a__alice")
			learned := storetest.ValidProjectionForTenant(t, "tenant_a__alice", 1, false)
			traceID := learned.Manifest.TraceID
			if _, err := NewIngestRepository(db).Commit(ctx, aliceTrace(t, traceID, strings.Repeat("e", 64), domain.TrustClean)); err != nil {
				t.Fatal(err)
			}
			publishTx, err := db.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if err := holdCleanSource(ctx, publishTx, "tenant_a__alice", traceID); err != nil {
				t.Fatal(err)
			}
			taintTx, err := db.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			taintErr := markTraceTainted(ctx, taintTx, "tenant_a__alice", traceID, time.Now().UTC())
			if err := publishTx.Commit(ctx); err != nil {
				t.Fatalf("publish hold commit = %v", err)
			}
			if taintErr == nil {
				taintErr = taintTx.Commit(ctx)
			} else {
				_ = taintTx.Cancel(ctx)
			}
			if !surrealdb.IsTransactionConflict(taintErr) {
				t.Fatalf("taint commit after publish = %v", taintErr)
			}
			if _, err := NewIngestRepository(db).Commit(ctx, aliceTrace(t, traceID, strings.Repeat("f", 64), domain.TrustTainted)); err != nil {
				t.Fatal(err)
			}
			if trust, err := NewOutcomeRepository(db).TraceTrust(ctx, "tenant_a__alice", traceID); err != nil || trust != domain.TrustTainted {
				t.Fatalf("trust = %q, %v", trust, err)
			}
		})
	}
}

type creditedRun struct {
	db        *surrealdb.DB
	versionID string
	traceID   domain.TraceID
	request   store.CommitOutcomeRequest
	outcomes  *OutcomeRepository
}

func newCreditedRun(t *testing.T) creditedRun {
	t.Helper()
	ctx := context.Background()
	db := projectionDatabase(t)
	seedProjectionOutcomes(t, db)
	published := storetest.ValidProjectionForTenant(t, "tenant_a", 1, false)
	if _, err := NewProjectionRepository(db).Publish(ctx, published); err != nil {
		t.Fatal(err)
	}
	run := storetest.ValidCommitRequest(t)
	run.Trust = domain.TrustClean
	if _, err := NewIngestRepository(db).Commit(ctx, run); err != nil {
		t.Fatal(err)
	}
	created := time.Now().UTC().Truncate(time.Second).Add(-10 * time.Minute)
	selections, err := NewSelectionRepository(db, selection.RetentionPolicy{TTL: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	selections.now = func() time.Time { return created }
	draft := storetest.SelectionDraftForVersion(t, "tenant_a", 'a', "goal.done", published.Version.ID)
	receipt, err := selections.Commit(ctx, selection.CommitRequest{TenantID: "tenant_a", IdempotencyIdentityHash: strings.Repeat("d", 64), Draft: draft})
	if err != nil {
		t.Fatal(err)
	}
	rules, _ := credit.NewRuleManifest("credit.v1", 0)
	outcomeValue, err := evidence.Canonicalize("tenant_a", &memjevv1.RecordOutcomeRequest{TraceId: string(run.Batch.Trace.ID), InjectionId: receipt.Record.InjectionID, TaskExecutionId: selection.TaskExecutionID(receipt.Record.InjectionID), Evidence: []*memjevv1.OutcomeEvidence{{ClientEvidenceId: "credit-a", Class: memjevv1.EvidenceClass_EVIDENCE_CLASS_GOAL_PREDICATE, Verdict: memjevv1.EvidenceVerdict_EVIDENCE_VERDICT_SATISFIED, PredicateId: "goal.done", VerifierId: "ci", ObservedAt: timestamppb.New(created.Add(time.Minute))}}})
	if err != nil {
		t.Fatal(err)
	}
	result := evidence.Result{State: domain.OutcomeStateVerifiedSuccess, PromotionEligible: true, PolicyVersion: "outcome-policy.v1"}
	assigned, err := credit.Assign(credit.AssignmentRequest{Manifest: rules, Selection: receipt.Record, Outcome: outcomeValue, Evaluation: result, InjectionID: outcomeValue.InjectionID, TaskExecutionID: outcomeValue.TaskExecutionID, Now: created.Add(2 * time.Minute), TraceTrust: domain.TrustClean})
	if err != nil || assigned.Class != credit.CausalSuccess || assigned.ProcedureVersionID != published.Version.ID {
		t.Fatalf("assigned = %#v, %v", assigned, err)
	}
	outcomes := NewOutcomeRepository(db)
	outcomes.now = func() time.Time { return created.Add(2 * time.Minute) }
	return creditedRun{db: db, versionID: published.Version.ID, traceID: run.Batch.Trace.ID, outcomes: outcomes,
		request: store.CommitOutcomeRequest{TenantID: "tenant_a", IdempotencyKeyHash: strings.Repeat("c", 64), Outcome: outcomeValue, Evaluation: result, Credit: &assigned}}
}

func storedCredit(t *testing.T, db *surrealdb.DB, outcomeID domain.OutcomeID) (string, []string, *string) {
	t.Helper()
	rows, err := surrealdb.Query[[]struct {
		Class     string   `json:"credit_class"`
		Reasons   []string `json:"reason_codes"`
		VersionID *string  `json:"procedure_version_id"`
	}](context.Background(), db, `SELECT credit_class, reason_codes, procedure_version_id FROM outcome_credit WHERE tenant_id = "tenant_a" AND outcome_id = $outcome_id`, map[string]any{"outcome_id": string(outcomeID)})
	if err != nil || rows == nil || len((*rows)[0].Result) != 1 {
		t.Fatalf("credit rows = %#v, %v", rows, err)
	}
	row := (*rows)[0].Result[0]
	return row.Class, row.Reasons, row.VersionID
}

func TestTaintRevokesCreditEarnedBeforeIt(t *testing.T) {
	ctx := context.Background()
	run := newCreditedRun(t)
	db := run.db
	now := time.Now().UTC().Truncate(time.Second)
	for range 2 {
		seedCausalCredit(t, db, "tenant_a", run.versionID, "causal_success", now.Add(-time.Hour))
	}
	accepted, err := run.outcomes.CommitOutcome(ctx, run.request)
	if err != nil || accepted.CreditClass != credit.CausalSuccess {
		t.Fatalf("outcome = %#v, %v", accepted, err)
	}
	repository := NewLifecycleRepository(db)
	before, err := repository.DescribeProcedures(ctx, "tenant_a", "local", []string{run.versionID})
	if err != nil || len(before) != 1 || before[0].Evidence.CausalSuccessCount != 3 || before[0].Evidence.WilsonLowerBoundPPM != lifecycle.DescribedWilsonLowerBoundPPM(3, 0) {
		t.Fatalf("before taint = %#v, %v", before, err)
	}
	if evidence, err := repository.causalEvidence(ctx, "tenant_a", run.versionID, now.Add(time.Minute)); err != nil || evidence.CausalSuccessCount != 3 {
		t.Fatalf("lifecycle evidence before taint = %#v, %v", evidence, err)
	}
	manifest, err := lifecycle.DefaultPolicy()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repository.EvaluateScope(ctx, "tenant_a", manifest, now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if state := documentLifecycle(t, db, "tenant_a", run.versionID); state != "trial" {
		t.Fatalf("lifecycle before taint = %q", state)
	}

	tainted := storetest.ValidCommitRequest(t)
	tainted.IdempotencyKeyHash = strings.Repeat("9", 64)
	tainted.Trust = domain.TrustTainted
	if _, err := NewIngestRepository(db).Commit(ctx, tainted); err != nil {
		t.Fatal(err)
	}
	class, reasons, versionID := storedCredit(t, db, run.request.Outcome.ID)
	if class != string(credit.Unattributable) || versionID != nil || !strings.Contains(strings.Join(reasons, ","), "tainted_trace") {
		t.Fatalf("credit after taint = %q %v %v", class, reasons, versionID)
	}
	audits, err := surrealdb.Query[[]map[string]any](ctx, db, `SELECT reason_code FROM audit_event WHERE tenant_id = "tenant_a" AND event_type = "outcome_credit_revoked" AND subject_id = $outcome_id`, map[string]any{"outcome_id": string(run.request.Outcome.ID)})
	if err != nil || len((*audits)[0].Result) != 1 {
		t.Fatalf("revocation audit = %#v, %v", audits, err)
	}
	after, err := repository.DescribeProcedures(ctx, "tenant_a", "local", []string{run.versionID})
	if err != nil || len(after) != 1 || after[0].Evidence.CausalSuccessCount != 2 || after[0].Evidence.WilsonLowerBoundPPM != lifecycle.DescribedWilsonLowerBoundPPM(2, 0) {
		t.Fatalf("after taint = %#v, %v", after, err)
	}
	decisions, err := repository.EvaluateScope(ctx, "tenant_a", manifest, now.Add(2*time.Minute))
	if err != nil || len(decisions) != 1 || decisions[0].PriorState != lifecycle.Trial || decisions[0].NextState != lifecycle.Candidate || decisions[0].CausalSuccessCount != 2 {
		t.Fatalf("decision after taint = %#v, %v", decisions, err)
	}
	if state := documentLifecycle(t, db, "tenant_a", run.versionID); state != "candidate" {
		t.Fatalf("lifecycle after taint = %q", state)
	}
	duplicate := tainted
	duplicate.IdempotencyKeyHash = strings.Repeat("8", 64)
	if _, err := NewIngestRepository(db).Commit(ctx, duplicate); err != nil {
		t.Fatalf("second tainted resend = %v", err)
	}
}

func TestOutcomeOnATaintedTraceEarnsNoCreditInsideTheCommit(t *testing.T) {
	ctx := context.Background()
	run := newCreditedRun(t)
	tainted := storetest.ValidCommitRequest(t)
	tainted.IdempotencyKeyHash = strings.Repeat("9", 64)
	tainted.Trust = domain.TrustTainted
	if _, err := NewIngestRepository(run.db).Commit(ctx, tainted); err != nil {
		t.Fatal(err)
	}
	receipt, err := run.outcomes.CommitOutcome(ctx, run.request)
	if err != nil || receipt.CreditClass != credit.Unattributable {
		t.Fatalf("outcome on a tainted trace = %#v, %v", receipt, err)
	}
	class, reasons, versionID := storedCredit(t, run.db, run.request.Outcome.ID)
	if class != string(credit.Unattributable) || versionID != nil || !strings.Contains(strings.Join(reasons, ","), "tainted_trace") {
		t.Fatalf("stored credit = %q %v %v", class, reasons, versionID)
	}
}

func TestDescribeOmitsProceduresFromOtherRegions(t *testing.T) {
	ctx := context.Background()
	db := projectionDatabase(t)
	seedProjectionOutcomes(t, db)
	published := storetest.ValidProjectionForTenant(t, "tenant_a", 1, false)
	if _, err := NewProjectionRepository(db).Publish(ctx, published); err != nil {
		t.Fatal(err)
	}
	repository := NewLifecycleRepository(db)
	if local, err := repository.DescribeProcedures(ctx, "tenant_a", "local", []string{published.Version.ID}); err != nil || len(local) != 1 {
		t.Fatalf("local = %#v, %v", local, err)
	}
	for _, region := range []string{"other", ""} {
		if described, err := repository.DescribeProcedures(ctx, "tenant_a", region, []string{published.Version.ID}); err != nil || len(described) != 0 {
			t.Fatalf("region %q = %#v, %v", region, described, err)
		}
	}
}

func TestTaintKeepsATombstoneForCreditItCannotParse(t *testing.T) {
	ctx := context.Background()
	db := projectionDatabase(t)
	run := storetest.ValidCommitRequest(t)
	if _, err := NewIngestRepository(db).Commit(ctx, run); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Second)
	seedCausalCredit(t, db, "tenant_a", "pv_unparsed", "causal_success", now.Add(-time.Hour))
	outcomeID := fmt.Sprintf("out_credit_%d", creditSequence)
	if _, err := surrealdb.Query[any](ctx, db, `CREATE ONLY outcome_evidence CONTENT $record`, map[string]any{"record": map[string]any{
		"tenant_id": "tenant_a", "outcome_id": outcomeID, "trace_id": string(run.Batch.Trace.ID), "state": "verified_success",
		"promotion_eligible": true, "policy_version": "policy.v1", "evidence_count": 1, "created_at": now.Add(-time.Hour),
		"schema_version": "outcome.v1", "content_hash": strings.Repeat("5", 64),
	}}); err != nil {
		t.Fatal(err)
	}
	tainted := run
	tainted.IdempotencyKeyHash = strings.Repeat("9", 64)
	tainted.Trust = domain.TrustTainted
	if _, err := NewIngestRepository(db).Commit(ctx, tainted); err != nil {
		t.Fatal(err)
	}
	class, reasons, versionID := storedCredit(t, db, domain.OutcomeID(outcomeID))
	if class != string(credit.Unattributable) || versionID != nil || strings.Join(reasons, ",") != "tainted_trace" {
		t.Fatalf("tombstone = %q %v %v", class, reasons, versionID)
	}
	if evidence, err := NewLifecycleRepository(db).causalEvidence(ctx, "tenant_a", "pv_unparsed", now); err != nil || evidence.CausalSuccessCount != 0 {
		t.Fatalf("tombstone still counts = %#v, %v", evidence, err)
	}
}
