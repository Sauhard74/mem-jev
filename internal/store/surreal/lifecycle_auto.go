package surreal

import (
	"context"
	"errors"
	"time"

	"github.com/sauhard74/mem-jev/internal/domain"
	"github.com/sauhard74/mem-jev/internal/lifecycle"
	"github.com/sauhard74/mem-jev/internal/store"
	surrealdb "github.com/surrealdb/surrealdb.go"
	"github.com/surrealdb/surrealdb.go/pkg/models"
)

// LifecycleScopes lists every tenant scope (including per-person scopes)
// that has published procedures.
func (r *LifecycleRepository) LifecycleScopes(ctx context.Context) ([]domain.TenantID, error) {
	if r == nil || r.db == nil {
		return nil, lifecycle.ErrLifecycleNotFound
	}
	rows, err := surrealdb.Query[[]struct {
		TenantID string `json:"tenant_id"`
	}](ctx, r.db, `SELECT tenant_id FROM retrieval_document GROUP BY tenant_id`, nil)
	if err != nil {
		return nil, databaseFailure("list lifecycle scopes", err)
	}
	result := []domain.TenantID{}
	if rows != nil && len(*rows) > 0 {
		for _, row := range (*rows)[0].Result {
			result = append(result, domain.TenantID(row.TenantID))
		}
	}
	return result, nil
}

// EvaluateScope evaluates the lifecycle of every candidate, trial, and active
// procedure in one tenant scope under manifest, using only that scope's
// causal outcome credit, and commits a decision when the state changes or
// the evidence changed since the last decision. Procedures that were never
// tried (no causal outcomes, no earlier decision) are skipped. It returns the
// committed decisions.
func (r *LifecycleRepository) EvaluateScope(ctx context.Context, tenantID domain.TenantID, manifest lifecycle.PolicyManifest, now time.Time) ([]lifecycle.Decision, error) {
	if r == nil || r.db == nil || tenantID == "" || lifecycle.ValidatePolicyManifest(manifest) != nil {
		return nil, lifecycle.ErrInvalidLifecycle
	}
	cutoff := now.UTC().Truncate(time.Second)
	rows, err := surrealdb.Query[[]struct {
		VersionID string `json:"procedure_version_id"`
	}](ctx, r.db, `SELECT procedure_version_id FROM retrieval_document WHERE tenant_id = $tenant_id GROUP BY procedure_version_id`, map[string]any{"tenant_id": string(tenantID)})
	if err != nil {
		return nil, databaseFailure("list lifecycle versions", err)
	}
	decisions := []lifecycle.Decision{}
	if rows == nil || len(*rows) == 0 {
		return decisions, nil
	}
	for _, row := range (*rows)[0].Result {
		decision, committed, err := r.evaluateVersion(ctx, tenantID, row.VersionID, manifest, cutoff)
		if err != nil {
			return decisions, err
		}
		if committed {
			decisions = append(decisions, decision)
		}
	}
	return decisions, nil
}

func (r *LifecycleRepository) evaluateVersion(ctx context.Context, tenantID domain.TenantID, versionID string, manifest lifecycle.PolicyManifest, cutoff time.Time) (lifecycle.Decision, bool, error) {
	document, epoch, err := currentLifecycleDocument(ctx, r.db, tenantID, versionID)
	if err != nil {
		return lifecycle.Decision{}, false, databaseFailure("read lifecycle document", err)
	}
	prior := lifecycle.State(document.Lifecycle)
	if prior != lifecycle.Candidate && prior != lifecycle.Trial && prior != lifecycle.Active {
		return lifecycle.Decision{}, false, nil
	}
	revokedCredit, revokedCounted, err := r.revokedCreditCount(ctx, tenantID, versionID)
	if err != nil {
		return lifecycle.Decision{}, false, err
	}
	evidence, err := r.causalEvidence(ctx, tenantID, versionID, cutoff)
	if err != nil {
		return lifecycle.Decision{}, false, err
	}
	// Unsafe outcomes always count: the policy quarantines at the first one.
	// Outcomes raise procedure_version's count; the document carries it too
	// once a decision or relearn republishes it.
	recorded, err := r.recordedUnsafeCount(ctx, tenantID, versionID)
	if err != nil {
		return lifecycle.Decision{}, false, err
	}
	evidence.UnsafeOutcomeCount = max(document.UnsafeOutcomeCount, recorded)
	head, headFound, err := findVersionHead(ctx, r.db, tenantID, versionID, manifest.ID)
	if err != nil {
		return lifecycle.Decision{}, false, databaseFailure("read lifecycle version head", err)
	}
	samples := evidence.CausalSuccessCount + evidence.CausalFailureCount
	if !headFound && samples == 0 && evidence.UnsafeOutcomeCount == 0 {
		return lifecycle.Decision{}, false, nil
	}
	if prior == lifecycle.Trial {
		if evidence.TrialStartedAt, err = r.trialStartedAt(ctx, tenantID, versionID, manifest.ID, cutoff); err != nil {
			return lifecycle.Decision{}, false, err
		}
	}
	var last [2]uint64
	if headFound {
		if last, err = r.decisionCounts(ctx, tenantID, head.DecisionID); err != nil {
			return lifecycle.Decision{}, false, err
		}
	}
	entrySamples, revoked := uint64(0), false
	if prior == lifecycle.Trial && samples < manifest.TrialMinimumCausalSamples {
		entry, found, entryErr := r.trialEntry(ctx, tenantID, versionID, manifest.ID)
		if entryErr != nil {
			return lifecycle.Decision{}, false, entryErr
		}
		if found {
			entrySamples, revoked = entry.Successes+entry.Failures, revokedCredit > entry.RevokedCredit
			if !revokedCounted || !entry.Counted {
				if revoked, err = r.revokedSinceEntry(ctx, tenantID, versionID, entry.DecidedAt); err != nil {
					return lifecycle.Decision{}, false, err
				}
			}
		}
	}
	decision, err := lifecycle.Evaluate(lifecycle.EvaluationRequest{
		TenantID: tenantID, ProcedureID: document.ProcedureID, ProcedureVersionID: versionID, PriorState: prior,
		Manifest: manifest, Evidence: evidence, EvidenceCutoffAt: cutoff, EvaluatedAt: cutoff, PriorCausalSamples: entrySamples, CreditRevoked: revoked,
	})
	if err != nil {
		return lifecycle.Decision{}, false, err
	}
	if headFound && decision.NextState == prior && last == [2]uint64{evidence.CausalSuccessCount, evidence.CausalFailureCount} {
		return lifecycle.Decision{}, false, nil
	}
	_, err = r.Commit(ctx, lifecycle.Publication{Manifest: manifest, Decision: decision, SourceDocument: document, SourceEpoch: epoch, RevokedCredit: revokedCredit})
	if errors.Is(err, lifecycle.ErrLifecycleConflict) || errors.Is(err, lifecycle.ErrChampionConflict) {
		// Another evaluation or publish moved the procedure; the next pass
		// re-reads it.
		return lifecycle.Decision{}, false, nil
	}
	if err != nil {
		return lifecycle.Decision{}, false, err
	}
	return decision, true, nil
}

// causalEvidence counts the scope's causal outcome credit for one version up
// to cutoff. Only verified outcomes of runs that followed the plan are
// causal; provisional or unattributed outcomes are never counted.
func (r *LifecycleRepository) causalEvidence(ctx context.Context, tenantID domain.TenantID, versionID string, cutoff time.Time) (lifecycle.Evidence, error) {
	rows, err := surrealdb.Query[[]struct {
		Class     string                `json:"credit_class"`
		CreatedAt models.CustomDateTime `json:"created_at"`
	}](ctx, r.db, `SELECT credit_class, created_at FROM outcome_credit WHERE tenant_id = $tenant_id AND procedure_version_id = $version_id AND credit_class IN ["causal_success", "causal_failure"] AND created_at <= $cutoff`,
		map[string]any{"tenant_id": string(tenantID), "version_id": versionID, "cutoff": models.CustomDateTime{Time: cutoff}})
	if err != nil {
		return lifecycle.Evidence{}, databaseFailure("read causal outcome credit", err)
	}
	evidence := lifecycle.Evidence{}
	if rows == nil || len(*rows) == 0 {
		return evidence, nil
	}
	for _, row := range (*rows)[0].Result {
		if row.Class == "causal_success" {
			evidence.CausalSuccessCount++
		} else {
			evidence.CausalFailureCount++
		}
		if created := row.CreatedAt.UTC(); created.After(evidence.LatestCausalAt) {
			evidence.LatestCausalAt = created
		}
	}
	return evidence, nil
}

func (r *LifecycleRepository) trialStartedAt(ctx context.Context, tenantID domain.TenantID, versionID, manifestID string, cutoff time.Time) (time.Time, error) {
	rows, err := surrealdb.Query[[]struct {
		CreatedAt models.CustomDateTime `json:"created_at"`
	}](ctx, r.db, `SELECT created_at FROM lifecycle_decision WHERE tenant_id = $tenant_id AND procedure_version_id = $version_id AND lifecycle_policy_manifest_id = $manifest_id AND next_state = "trial" AND prior_state != "trial" ORDER BY created_at DESC LIMIT 1`,
		map[string]any{"tenant_id": string(tenantID), "version_id": versionID, "manifest_id": manifestID})
	if err != nil {
		return time.Time{}, databaseFailure("read trial start", err)
	}
	if rows == nil || len(*rows) == 0 || len((*rows)[0].Result) == 0 {
		return time.Time{}, nil
	}
	started := (*rows)[0].Result[0].CreatedAt.UTC()
	if started.After(cutoff) {
		started = cutoff
	}
	return started, nil
}

func (r *LifecycleRepository) revokedSinceEntry(ctx context.Context, tenantID domain.TenantID, versionID string, decidedAt models.CustomDateTime) (bool, error) {
	rows, err := surrealdb.Query[[]struct {
		Count int `json:"count"`
	}](ctx, r.db, `SELECT count() AS count FROM audit_event WHERE tenant_id = $tenant_id AND event_type = "outcome_credit_revoked" AND details.procedure_version_id = $version_id AND created_at >= $since GROUP ALL`,
		map[string]any{"tenant_id": string(tenantID), "version_id": versionID, "since": decidedAt})
	if err != nil {
		return false, databaseFailure("read outcome credit revocations", err)
	}
	return rows != nil && len(*rows) > 0 && len((*rows)[0].Result) > 0 && (*rows)[0].Result[0].Count > 0, nil
}

func (r *LifecycleRepository) revokedCreditCount(ctx context.Context, tenantID domain.TenantID, versionID string) (uint64, bool, error) {
	rows, err := surrealdb.Query[[]struct {
		Revoked *uint64 `json:"revoked_credit_count"`
	}](ctx, r.db, `SELECT revoked_credit_count FROM procedure_version WHERE tenant_id = $tenant_id AND procedure_version_id = $version_id LIMIT 1`,
		map[string]any{"tenant_id": string(tenantID), "version_id": versionID})
	if err != nil {
		return 0, false, databaseFailure("read revoked credit count", err)
	}
	if rows == nil || len(*rows) == 0 || len((*rows)[0].Result) == 0 || (*rows)[0].Result[0].Revoked == nil {
		return 0, false, nil
	}
	return *(*rows)[0].Result[0].Revoked, true, nil
}

type trialEntryDecision struct {
	Successes, Failures, RevokedCredit uint64
	Counted                            bool
	DecidedAt                          models.CustomDateTime
}

func (r *LifecycleRepository) trialEntry(ctx context.Context, tenantID domain.TenantID, versionID, manifestID string) (trialEntryDecision, bool, error) {
	rows, err := surrealdb.Query[[]struct {
		Successes     uint64                `json:"causal_success_count"`
		Failures      uint64                `json:"causal_failure_count"`
		RevokedCredit *uint64               `json:"revoked_credit_count"`
		Epoch         *uint64               `json:"projection_epoch"`
		DecidedAt     models.CustomDateTime `json:"created_at"`
	}](ctx, r.db, `SELECT causal_success_count, causal_failure_count, revoked_credit_count, projection_epoch, created_at FROM lifecycle_decision WHERE tenant_id = $tenant_id AND procedure_version_id = $version_id AND lifecycle_policy_manifest_id = $manifest_id AND next_state = "trial" AND prior_state != "trial" ORDER BY projection_epoch DESC LIMIT 1`,
		map[string]any{"tenant_id": string(tenantID), "version_id": versionID, "manifest_id": manifestID})
	if err != nil {
		return trialEntryDecision{}, false, databaseFailure("read trial entry decision", err)
	}
	if rows == nil || len(*rows) == 0 || len((*rows)[0].Result) == 0 {
		return trialEntryDecision{}, false, nil
	}
	row := (*rows)[0].Result[0]
	entry := trialEntryDecision{Successes: row.Successes, Failures: row.Failures, DecidedAt: row.DecidedAt}
	if row.RevokedCredit != nil {
		entry.RevokedCredit, entry.Counted = *row.RevokedCredit, true
	}
	return entry, true, nil
}

func (r *LifecycleRepository) decisionCounts(ctx context.Context, tenantID domain.TenantID, decisionID string) ([2]uint64, error) {
	rows, err := surrealdb.Query[[]struct {
		Successes uint64 `json:"causal_success_count"`
		Failures  uint64 `json:"causal_failure_count"`
	}](ctx, r.db, `SELECT causal_success_count, causal_failure_count FROM lifecycle_decision WHERE tenant_id = $tenant_id AND lifecycle_decision_id = $decision_id LIMIT 1`,
		map[string]any{"tenant_id": string(tenantID), "decision_id": decisionID})
	if err != nil {
		return [2]uint64{}, databaseFailure("read lifecycle decision", err)
	}
	if rows == nil || len(*rows) == 0 || len((*rows)[0].Result) == 0 {
		return [2]uint64{^uint64(0), ^uint64(0)}, nil
	}
	return [2]uint64{(*rows)[0].Result[0].Successes, (*rows)[0].Result[0].Failures}, nil
}

func (r *LifecycleRepository) recordedUnsafeCount(ctx context.Context, tenantID domain.TenantID, versionID string) (uint64, error) {
	rows, err := surrealdb.Query[[]struct {
		Unsafe uint64 `json:"unsafe_outcome_count"`
	}](ctx, r.db, `SELECT unsafe_outcome_count FROM procedure_version WHERE tenant_id = $tenant_id AND procedure_version_id = $version_id LIMIT 1`,
		map[string]any{"tenant_id": string(tenantID), "version_id": versionID})
	if err != nil {
		return 0, databaseFailure("read unsafe outcome count", err)
	}
	if rows == nil || len(*rows) == 0 || len((*rows)[0].Result) == 0 {
		return 0, nil
	}
	return (*rows)[0].Result[0].Unsafe, nil
}

// QuarantineUnsafe applies recorded unsafe outcomes to the lifecycle of the
// given procedure versions right away, under the default lifecycle policy, so
// retrieval stops serving them without waiting for the worker. It runs whether
// or not automatic promotion is on: quarantine only ever removes a routine.
func (r *LifecycleRepository) QuarantineUnsafe(ctx context.Context, tenantID domain.TenantID, versionIDs []string) error {
	manifest, err := lifecycle.DefaultPolicy()
	if err != nil {
		return err
	}
	for _, versionID := range versionIDs {
		const attempts = 5
		for attempt := 0; ; attempt++ {
			document, _, err := currentLifecycleDocument(ctx, r.db, tenantID, versionID)
			if errors.Is(err, lifecycle.ErrLifecycleConflict) {
				break // nothing published for this version: nothing to serve
			}
			if err != nil {
				return databaseFailure("read unsafe procedure document", err)
			}
			if state := lifecycle.State(document.Lifecycle); state == lifecycle.Quarantined || state == lifecycle.Retired {
				break
			}
			recorded, err := r.recordedUnsafeCount(ctx, tenantID, versionID)
			if err != nil {
				return err
			}
			if max(recorded, document.UnsafeOutcomeCount) == 0 {
				break // no unsafe outcome recorded: nothing to quarantine
			}
			if attempt == attempts {
				return &store.OpError{Operation: "quarantine unsafe procedure", Retryable: true, Err: lifecycle.ErrLifecycleConflict}
			}
			if attempt > 0 {
				if err := waitForRetry(ctx, attempt-1); err != nil {
					return err
				}
			}
			if _, _, err := r.evaluateVersion(ctx, tenantID, versionID, manifest, time.Now().UTC().Truncate(time.Second)); err != nil {
				return err
			}
		}
	}
	return nil
}
