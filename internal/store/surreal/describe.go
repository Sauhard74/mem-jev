package surreal

import (
	"context"
	"encoding/json"
	"time"

	"github.com/sauhard74/mem-jev/internal/domain"
	"github.com/sauhard74/mem-jev/internal/lifecycle"
	"github.com/sauhard74/mem-jev/internal/retrieval"
	surrealdb "github.com/surrealdb/surrealdb.go"
	"github.com/surrealdb/surrealdb.go/pkg/models"
)

func (r *LifecycleRepository) DescribeProcedures(ctx context.Context, tenantID domain.TenantID, versionIDs []string) ([]lifecycle.Description, error) {
	if r == nil || r.db == nil {
		return nil, lifecycle.ErrLifecycleNotFound
	}
	if err := lifecycle.ValidateDescribeRequest(tenantID, versionIDs); err != nil {
		return nil, err
	}
	parameters := map[string]any{"tenant_id": string(tenantID), "version_ids": versionIDs}
	documents, err := r.describedDocuments(ctx, parameters)
	if err != nil {
		return nil, err
	}
	result := make([]lifecycle.Description, 0, len(documents))
	if len(documents) == 0 {
		return result, nil
	}
	found := make([]string, 0, len(documents))
	for _, id := range versionIDs {
		if _, ok := documents[id]; ok {
			found = append(found, id)
		}
	}
	parameters["version_ids"] = found
	evidence, err := r.describedEvidence(ctx, parameters)
	if err != nil {
		return nil, err
	}
	unsafe, err := r.describedUnsafeCounts(ctx, parameters)
	if err != nil {
		return nil, err
	}
	steps, err := NewStepRepository(r.db).ProcedureSteps(ctx, string(tenantID), found)
	if err != nil {
		return nil, err
	}
	for _, id := range found {
		document := documents[id]
		item := evidence[id]
		item.UnsafeOutcomeCount = max(document.UnsafeOutcomeCount, unsafe[id])
		item.WilsonLowerBoundPPM = lifecycle.DescribedWilsonLowerBoundPPM(item.CausalSuccessCount, item.CausalFailureCount)
		planSteps := steps[id]
		if planSteps == nil {
			planSteps = []retrieval.PlanStep{}
		}
		result = append(result, lifecycle.Description{
			ProcedureVersionID: id, ProcedureID: document.ProcedureID, State: lifecycle.State(document.Lifecycle),
			ObservedEndToEnd: document.ObservedEndToEnd, Trust: document.Trust, Steps: planSteps, Evidence: item,
		})
	}
	return result, nil
}

func (r *LifecycleRepository) describedDocuments(ctx context.Context, parameters map[string]any) (map[string]retrieval.Document, error) {
	type row struct {
		VersionID string `json:"procedure_version_id"`
		ID        string `json:"retrieval_document_id"`
		Hash      string `json:"content_hash"`
		Canonical string `json:"canonical_document"`
		Epoch     uint64 `json:"projection_epoch"`
	}
	rows, err := surrealdb.Query[[]row](ctx, r.db, `SELECT procedure_version_id, retrieval_document_id, content_hash, canonical_document, projection_epoch FROM retrieval_document WHERE tenant_id = $tenant_id AND procedure_version_id IN $version_ids ORDER BY projection_epoch DESC`, parameters)
	if err != nil {
		return nil, databaseFailure("read described procedures", err)
	}
	result := make(map[string]retrieval.Document)
	if rows == nil || len(*rows) == 0 {
		return result, nil
	}
	tenantID, _ := parameters["tenant_id"].(string)
	for _, stored := range (*rows)[0].Result {
		if _, seen := result[stored.VersionID]; seen {
			continue
		}
		var document retrieval.Document
		if err := json.Unmarshal([]byte(stored.Canonical), &document); err != nil {
			continue
		}
		document.ID, document.ContentHash, document.CanonicalJSON = stored.ID, stored.Hash, []byte(stored.Canonical)
		if retrieval.ValidateDocument(document) != nil || string(document.TenantID) != tenantID || document.ProcedureVersionID != stored.VersionID {
			continue
		}
		result[stored.VersionID] = document
	}
	return result, nil
}

func (r *LifecycleRepository) describedEvidence(ctx context.Context, parameters map[string]any) (map[string]lifecycle.DescribedEvidence, error) {
	type row struct {
		VersionID string                 `json:"procedure_version_id"`
		Class     string                 `json:"credit_class"`
		Count     uint64                 `json:"count"`
		Latest    *models.CustomDateTime `json:"latest"`
	}
	rows, err := surrealdb.Query[[]row](ctx, r.db, `SELECT procedure_version_id, credit_class, count() AS count, time::max(created_at) AS latest FROM outcome_credit WHERE tenant_id = $tenant_id AND procedure_version_id IN $version_ids AND credit_class IN ["causal_success", "causal_failure", "associated_success", "associated_failure"] GROUP BY procedure_version_id, credit_class`, parameters)
	if err != nil {
		return nil, databaseFailure("read described outcome credit", err)
	}
	result := make(map[string]lifecycle.DescribedEvidence)
	if rows == nil || len(*rows) == 0 {
		return result, nil
	}
	for _, stored := range (*rows)[0].Result {
		item := result[stored.VersionID]
		var latest models.CustomDateTime
		if stored.Latest != nil {
			latest = *stored.Latest
		}
		at := latest.UTC()
		switch stored.Class {
		case "causal_success":
			item.CausalSuccessCount = stored.Count
			item.LatestCausalSuccessAt = later(item.LatestCausalSuccessAt, at)
		case "causal_failure":
			item.CausalFailureCount = stored.Count
			item.LatestFailureAt = later(item.LatestFailureAt, at)
		case "associated_success":
			item.AssociatedSuccessCount = stored.Count
		case "associated_failure":
			item.AssociatedFailureCount = stored.Count
			item.LatestFailureAt = later(item.LatestFailureAt, at)
		}
		result[stored.VersionID] = item
	}
	return result, nil
}

func (r *LifecycleRepository) describedUnsafeCounts(ctx context.Context, parameters map[string]any) (map[string]uint64, error) {
	type row struct {
		VersionID string `json:"procedure_version_id"`
		Unsafe    uint64 `json:"unsafe_outcome_count"`
	}
	rows, err := surrealdb.Query[[]row](ctx, r.db, `SELECT procedure_version_id, unsafe_outcome_count FROM procedure_version WHERE tenant_id = $tenant_id AND procedure_version_id IN $version_ids`, parameters)
	if err != nil {
		return nil, databaseFailure("read described unsafe counts", err)
	}
	result := make(map[string]uint64)
	if rows == nil || len(*rows) == 0 {
		return result, nil
	}
	for _, stored := range (*rows)[0].Result {
		result[stored.VersionID] = max(result[stored.VersionID], stored.Unsafe)
	}
	return result, nil
}

func later(current, candidate time.Time) time.Time {
	if candidate.After(current) {
		return candidate
	}
	return current
}
