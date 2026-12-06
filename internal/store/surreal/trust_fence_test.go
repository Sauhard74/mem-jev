//go:build integration

package surreal

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	dbmigrations "github.com/sauhard74/mem-jev/db/migrations"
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
	if _, err := repository.EvaluateScope(ctx, "tenant_a", manifest, now); err != nil {
		t.Fatal(err)
	}
	if state := documentLifecycle(t, db, "tenant_a", run.versionID); state != "trial" {
		t.Fatalf("lifecycle before taint = %q", state)
	}

	taintRun(t, db, "9", now.Add(10*time.Second))
	class, reasons, versionID := storedCredit(t, db, run.request.Outcome.ID)
	if class != string(credit.Unattributable) || versionID == nil || *versionID != run.versionID || !strings.Contains(strings.Join(reasons, ","), "tainted_trace") {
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
	decisions, err := repository.EvaluateScope(ctx, "tenant_a", manifest, now.Add(20*time.Second))
	if err != nil || len(decisions) != 1 || decisions[0].PriorState != lifecycle.Trial || decisions[0].NextState != lifecycle.Candidate || decisions[0].CausalSuccessCount != 2 {
		t.Fatalf("decision after taint = %#v, %v", decisions, err)
	}
	if state := documentLifecycle(t, db, "tenant_a", run.versionID); state != "candidate" {
		t.Fatalf("lifecycle after taint = %q", state)
	}
	taintRun(t, db, "8", now.Add(30*time.Second))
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
	if class != string(credit.Unattributable) || versionID == nil || *versionID != run.versionID || !strings.Contains(strings.Join(reasons, ","), "tainted_trace") {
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
	if class != string(credit.Unattributable) || versionID == nil || *versionID != "pv_unparsed" || strings.Join(reasons, ",") != "tainted_trace" {
		t.Fatalf("tombstone = %q %v %v", class, reasons, versionID)
	}
	if evidence, err := NewLifecycleRepository(db).causalEvidence(ctx, "tenant_a", "pv_unparsed", now); err != nil || evidence.CausalSuccessCount != 0 {
		t.Fatalf("tombstone still counts = %#v, %v", evidence, err)
	}
}

func trialWithCredit(t *testing.T, decidedAt time.Time) (creditedRun, *LifecycleRepository, lifecycle.PolicyManifest) {
	t.Helper()
	ctx := context.Background()
	run := newCreditedRun(t)
	for range 2 {
		seedCausalCredit(t, run.db, "tenant_a", run.versionID, "causal_success", time.Now().UTC().Add(-time.Hour))
	}
	if _, err := run.outcomes.CommitOutcome(ctx, run.request); err != nil {
		t.Fatal(err)
	}
	repository := NewLifecycleRepository(run.db)
	manifest, err := lifecycle.DefaultPolicy()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repository.EvaluateScope(ctx, "tenant_a", manifest, decidedAt); err != nil {
		t.Fatal(err)
	}
	if state := documentLifecycle(t, run.db, "tenant_a", run.versionID); state != "trial" {
		t.Fatalf("lifecycle = %q", state)
	}
	return run, repository, manifest
}

func expireSeededCredit(t *testing.T, db *surrealdb.DB, versionID string) {
	t.Helper()
	if _, err := surrealdb.Query[any](context.Background(), db, `DELETE outcome_credit WHERE tenant_id = "tenant_a" AND procedure_version_id = $version_id AND canonical_credit = "{}"`, map[string]any{"version_id": versionID}); err != nil {
		t.Fatal(err)
	}
}

func taintRun(t *testing.T, db *surrealdb.DB, key string, at time.Time) {
	t.Helper()
	tainted := storetest.ValidCommitRequest(t)
	tainted.IdempotencyKeyHash = strings.Repeat(key, 64)
	tainted.Trust = domain.TrustTainted
	ingest := NewIngestRepository(db)
	ingest.now = func() time.Time { return at }
	if _, err := ingest.Commit(context.Background(), tainted); err != nil {
		t.Fatal(err)
	}
}

func TestTrialWhoseCreditOnlyExpiresStaysTrial(t *testing.T) {
	ctx := context.Background()
	base := time.Now().UTC().Truncate(time.Second)
	run, repository, manifest := trialWithCredit(t, base)
	expireSeededCredit(t, run.db, run.versionID)
	if _, err := repository.EvaluateScope(ctx, "tenant_a", manifest, base.Add(20*time.Second)); err != nil {
		t.Fatal(err)
	}
	if state := documentLifecycle(t, run.db, "tenant_a", run.versionID); state != "trial" {
		t.Fatalf("expired credit demoted the trial: %q", state)
	}
}

func TestTrialWithRevokedAndExpiredCreditReturnsToCandidate(t *testing.T) {
	ctx := context.Background()
	base := time.Now().UTC().Truncate(time.Second)
	run, repository, manifest := trialWithCredit(t, base)
	expireSeededCredit(t, run.db, run.versionID)
	taintRun(t, run.db, "9", base.Add(-time.Hour))
	if _, err := repository.EvaluateScope(ctx, "tenant_a", manifest, base.Add(20*time.Second)); err != nil {
		t.Fatal(err)
	}
	if state := documentLifecycle(t, run.db, "tenant_a", run.versionID); state != "candidate" {
		t.Fatalf("revoked credit kept the trial: %q", state)
	}
}

func expireOneSeededCredit(t *testing.T, db *surrealdb.DB, versionID string) {
	t.Helper()
	if _, err := surrealdb.Query[any](context.Background(), db, `DELETE (SELECT id FROM outcome_credit WHERE tenant_id = "tenant_a" AND procedure_version_id = $version_id AND canonical_credit = "{}" LIMIT 1)`, map[string]any{"version_id": versionID}); err != nil {
		t.Fatal(err)
	}
}

func TestTrialEnteredOnRevokedCreditDemotesAfterLaterDecisions(t *testing.T) {
	ctx := context.Background()
	base := time.Now().UTC().Truncate(time.Second)
	run, repository, manifest := trialWithCredit(t, base)
	expireOneSeededCredit(t, run.db, run.versionID)
	decisions, err := repository.EvaluateScope(ctx, "tenant_a", manifest, base.Add(10*time.Second))
	if err != nil || len(decisions) != 1 || decisions[0].NextState != lifecycle.Trial || decisions[0].CausalSuccessCount != 2 {
		t.Fatalf("later decision = %#v, %v", decisions, err)
	}
	taintRun(t, run.db, "9", base.Add(-time.Hour))
	if _, err := repository.EvaluateScope(ctx, "tenant_a", manifest, base.Add(20*time.Second)); err != nil {
		t.Fatal(err)
	}
	if state := documentLifecycle(t, run.db, "tenant_a", run.versionID); state != "candidate" {
		t.Fatalf("trial entered on revoked credit stayed: %q", state)
	}
}

func TestRevocationBeforeTrialEntryDoesNotDemoteOnLaterExpiry(t *testing.T) {
	ctx := context.Background()
	base := time.Now().UTC().Truncate(time.Second)
	run := newCreditedRun(t)
	for range 3 {
		seedCausalCredit(t, run.db, "tenant_a", run.versionID, "causal_success", time.Now().UTC().Add(-time.Hour))
	}
	if _, err := run.outcomes.CommitOutcome(ctx, run.request); err != nil {
		t.Fatal(err)
	}
	taintRun(t, run.db, "9", base.Add(time.Hour))
	repository := NewLifecycleRepository(run.db)
	manifest, err := lifecycle.DefaultPolicy()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repository.EvaluateScope(ctx, "tenant_a", manifest, base.Add(10*time.Second)); err != nil {
		t.Fatal(err)
	}
	if state := documentLifecycle(t, run.db, "tenant_a", run.versionID); state != "trial" {
		t.Fatalf("lifecycle = %q", state)
	}
	expireSeededCredit(t, run.db, run.versionID)
	if _, err := repository.EvaluateScope(ctx, "tenant_a", manifest, base.Add(20*time.Second)); err != nil {
		t.Fatal(err)
	}
	if state := documentLifecycle(t, run.db, "tenant_a", run.versionID); state != "trial" {
		t.Fatalf("an earlier revocation demoted the trial on expiry: %q", state)
	}
}

func clearRevokedCreditCounts(t *testing.T, db *surrealdb.DB) {
	t.Helper()
	if _, err := surrealdb.Query[any](context.Background(), db, `UPDATE procedure_version SET revoked_credit_count = NONE`, nil); err != nil {
		t.Fatal(err)
	}
}

func applyRevokedCreditBackfill(t *testing.T, db *surrealdb.DB) {
	t.Helper()
	statements, err := dbmigrations.Files.ReadFile("0019_revoked_credit_backfill.surql")
	if err != nil {
		t.Fatal(err)
	}
	results, err := surrealdb.Query[any](context.Background(), db, string(statements), nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, result := range *results {
		if result.Error != nil {
			t.Fatalf("backfill: %v", result.Error)
		}
	}
}

func storedRevokedCreditCount(t *testing.T, db *surrealdb.DB, versionID string) *uint64 {
	t.Helper()
	count, counted, err := NewLifecycleRepository(db).revokedCreditCount(context.Background(), "tenant_a", versionID)
	if err != nil {
		t.Fatal(err)
	}
	if !counted {
		return nil
	}
	return &count
}

func TestBackfilledRevocationsDemoteATrial(t *testing.T) {
	ctx := context.Background()
	base := time.Now().UTC().Truncate(time.Second)
	run, repository, manifest := trialWithCredit(t, base)
	expireSeededCredit(t, run.db, run.versionID)
	taintRun(t, run.db, "9", base.Add(10*time.Second))
	clearRevokedCreditCounts(t, run.db)
	applyRevokedCreditBackfill(t, run.db)
	if count := storedRevokedCreditCount(t, run.db, run.versionID); count == nil || *count != 1 {
		t.Fatalf("backfilled count = %v", count)
	}
	if _, err := repository.EvaluateScope(ctx, "tenant_a", manifest, base.Add(20*time.Second)); err != nil {
		t.Fatal(err)
	}
	if state := documentLifecycle(t, run.db, "tenant_a", run.versionID); state != "candidate" {
		t.Fatalf("backfilled revocation kept the trial: %q", state)
	}
}

func TestUncountedRevocationsFallBackToTheAuditTrail(t *testing.T) {
	ctx := context.Background()
	base := time.Now().UTC().Truncate(time.Second)
	run, repository, manifest := trialWithCredit(t, base)
	expireSeededCredit(t, run.db, run.versionID)
	taintRun(t, run.db, "9", base.Add(10*time.Second))
	clearRevokedCreditCounts(t, run.db)
	if _, err := repository.EvaluateScope(ctx, "tenant_a", manifest, base.Add(20*time.Second)); err != nil {
		t.Fatal(err)
	}
	if state := documentLifecycle(t, run.db, "tenant_a", run.versionID); state != "candidate" {
		t.Fatalf("uncounted revocation kept the trial: %q", state)
	}
}

func TestBackfillLeavesAnExpiredOnlyTrialInPlace(t *testing.T) {
	ctx := context.Background()
	base := time.Now().UTC().Truncate(time.Second)
	run, repository, manifest := trialWithCredit(t, base)
	expireSeededCredit(t, run.db, run.versionID)
	clearRevokedCreditCounts(t, run.db)
	applyRevokedCreditBackfill(t, run.db)
	if count := storedRevokedCreditCount(t, run.db, run.versionID); count != nil {
		t.Fatalf("backfill counted a version with no revocations: %d", *count)
	}
	if _, err := repository.EvaluateScope(ctx, "tenant_a", manifest, base.Add(20*time.Second)); err != nil {
		t.Fatal(err)
	}
	if state := documentLifecycle(t, run.db, "tenant_a", run.versionID); state != "trial" {
		t.Fatalf("expired credit demoted the trial after backfill: %q", state)
	}
}

func linkSeededCreditToTrace(t *testing.T, db *surrealdb.DB, traceID domain.TraceID, at time.Time) {
	t.Helper()
	if _, err := surrealdb.Query[any](context.Background(), db, `CREATE ONLY outcome_evidence CONTENT $record`, map[string]any{"record": map[string]any{
		"tenant_id": "tenant_a", "outcome_id": fmt.Sprintf("out_credit_%d", creditSequence), "trace_id": string(traceID), "state": "verified_success",
		"promotion_eligible": true, "policy_version": "policy.v1", "evidence_count": 1, "created_at": at,
		"schema_version": "outcome.v1", "content_hash": fmt.Sprintf("%064x", 5000+creditSequence),
	}}); err != nil {
		t.Fatal(err)
	}
}

func TestRevokedAssociatedCreditLeavesAnExpiredTrialInPlace(t *testing.T) {
	ctx := context.Background()
	base := time.Now().UTC().Truncate(time.Second)
	run := newCreditedRun(t)
	for range 3 {
		seedCausalCredit(t, run.db, "tenant_a", run.versionID, "causal_success", base.Add(-time.Hour))
	}
	repository := NewLifecycleRepository(run.db)
	manifest, err := lifecycle.DefaultPolicy()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repository.EvaluateScope(ctx, "tenant_a", manifest, base); err != nil {
		t.Fatal(err)
	}
	if state := documentLifecycle(t, run.db, "tenant_a", run.versionID); state != "trial" {
		t.Fatalf("lifecycle = %q", state)
	}
	seedCausalCredit(t, run.db, "tenant_a", run.versionID, "associated_success", base.Add(-time.Hour))
	linkSeededCreditToTrace(t, run.db, run.traceID, base.Add(-time.Hour))
	taintRun(t, run.db, "9", base.Add(10*time.Second))
	audits, err := surrealdb.Query[[]map[string]any](ctx, run.db, `SELECT details.prior_credit_class AS class FROM audit_event WHERE tenant_id = "tenant_a" AND event_type = "outcome_credit_revoked"`, nil)
	if err != nil || len((*audits)[0].Result) != 1 || (*audits)[0].Result[0]["class"] != "associated_success" {
		t.Fatalf("revocation audit = %#v, %v", audits, err)
	}
	if count := storedRevokedCreditCount(t, run.db, run.versionID); count != nil {
		t.Fatalf("associated revocation was counted: %d", *count)
	}
	applyRevokedCreditBackfill(t, run.db)
	if count := storedRevokedCreditCount(t, run.db, run.versionID); count != nil {
		t.Fatalf("backfill counted an associated revocation: %d", *count)
	}
	expireSeededCredit(t, run.db, run.versionID)
	if _, err := repository.EvaluateScope(ctx, "tenant_a", manifest, base.Add(20*time.Second)); err != nil {
		t.Fatal(err)
	}
	if state := documentLifecycle(t, run.db, "tenant_a", run.versionID); state != "trial" {
		t.Fatalf("associated revocation demoted the trial: %q", state)
	}
}

func TestBackfillSkipsATenantUnderErasure(t *testing.T) {
	ctx := context.Background()
	base := time.Now().UTC().Truncate(time.Second)
	run := newCreditedRun(t)
	seedCausalCredit(t, run.db, "tenant_a", run.versionID, "causal_success", base.Add(-time.Hour))
	linkSeededCreditToTrace(t, run.db, run.traceID, base.Add(-time.Hour))
	taintRun(t, run.db, "9", base.Add(10*time.Second))
	if count := storedRevokedCreditCount(t, run.db, run.versionID); count == nil || *count != 1 {
		t.Fatalf("revoked count = %v", count)
	}
	clearRevokedCreditCounts(t, run.db)
	if _, err := surrealdb.Query[any](ctx, run.db, `CREATE ONLY tenant_erasure_fence CONTENT $record`, map[string]any{"record": map[string]any{
		"tenant_id": "tenant_a", "request_id": "erase_tenant_a", "state": "erasing", "created_at": base, "updated_at": base,
	}}); err != nil {
		t.Fatal(err)
	}
	applyRevokedCreditBackfill(t, run.db)
	if count := storedRevokedCreditCount(t, run.db, run.versionID); count != nil {
		t.Fatalf("backfill counted a tenant under erasure: %d", *count)
	}
}
