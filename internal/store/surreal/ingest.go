package surreal

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"time"

	"github.com/sauhard74/mem-jev/internal/archive"
	"github.com/sauhard74/mem-jev/internal/credit"
	"github.com/sauhard74/mem-jev/internal/domain"
	"github.com/sauhard74/mem-jev/internal/lifecycle"
	"github.com/sauhard74/mem-jev/internal/observability"
	"github.com/sauhard74/mem-jev/internal/projection"
	"github.com/sauhard74/mem-jev/internal/retrieval"
	"github.com/sauhard74/mem-jev/internal/store"
	surrealdb "github.com/surrealdb/surrealdb.go"
	"github.com/surrealdb/surrealdb.go/pkg/models"
)

var errInjectedFailure = errors.New("injected commit failure")

type failurePoint uint8

const (
	failureNone failurePoint = iota
	failureAfterEvents
	failureAfterRetrievalChildren
)

type IngestRepository struct {
	db      *surrealdb.DB
	failure failurePoint
	now     func() time.Time
}

func NewIngestRepository(db *surrealdb.DB) *IngestRepository {
	return newIngestRepository(db, failureNone)
}

func newIngestRepository(db *surrealdb.DB, failure failurePoint) *IngestRepository {
	return &IngestRepository{db: db, failure: failure, now: time.Now}
}

func (r *IngestRepository) Commit(ctx context.Context, request store.CommitIngestRequest) (store.IngestReceipt, error) {
	if err := ctx.Err(); err != nil {
		return store.IngestReceipt{}, err
	}
	if r.db == nil {
		return store.IngestReceipt{}, errors.New("SurrealDB ingest repository is not configured")
	}
	if err := store.ValidateCommitRequest(request); err != nil {
		return store.IngestReceipt{}, err
	}

	const maxAttempts = 8
	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		receipt, err := r.commitOnce(ctx, request)
		if err == nil {
			return receipt, nil
		}
		lastErr = err
		resolved, found, lookupErr := r.findReceipt(ctx, request.TenantID, request.IdempotencyKeyHash)
		if lookupErr != nil {
			return store.IngestReceipt{}, databaseFailure("resolve failed ingest commit", lookupErr)
		}
		if found {
			return resolveExisting(resolved, request.Batch.Hash)
		}
		if !surrealdb.IsTransactionConflict(err) {
			return store.IngestReceipt{}, databaseFailure("commit ingest ledger", err)
		}
		observability.RecordTransactionRetry(ctx)
		if err := waitForRetry(ctx, attempt); err != nil {
			return store.IngestReceipt{}, err
		}
	}
	return store.IngestReceipt{}, &store.OpError{Operation: "commit ingest ledger after conflict retries", Retryable: true, Err: lastErr}
}

func databaseFailure(operation string, err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, store.ErrIdempotencyConflict) || errors.Is(err, store.ErrTraceConflict) || errors.Is(err, store.ErrInvalidCommit) {
		return err
	}
	retryable := !surrealdb.IsParseError(err) && !surrealdb.IsDeserialization(err) &&
		!surrealdb.IsNotAllowed(err) && !surrealdb.IsInvalidAuth(err)
	return &store.OpError{Operation: operation, Retryable: retryable, Err: err}
}

func (r *IngestRepository) commitOnce(ctx context.Context, request store.CommitIngestRequest) (_ store.IngestReceipt, err error) {
	tx, err := r.db.Begin(ctx)
	if err != nil {
		return store.IngestReceipt{}, fmt.Errorf("begin ingest commit: %w", err)
	}
	defer func() {
		if !tx.IsClosed() {
			_ = tx.Cancel(context.Background())
		}
	}()

	existing, found, err := findReceipt(ctx, tx, request.TenantID, request.IdempotencyKeyHash)
	if err != nil {
		return store.IngestReceipt{}, fmt.Errorf("find ingest receipt: %w", err)
	}
	if found {
		resolved, resolveErr := resolveExisting(existing, request.Batch.Hash)
		if resolveErr != nil || request.Trust != domain.TrustTainted {
			if cancelErr := tx.Cancel(ctx); cancelErr != nil {
				return store.IngestReceipt{}, fmt.Errorf("cancel duplicate ingest transaction: %w", cancelErr)
			}
			return resolved, resolveErr
		}
		if err := markTraceTainted(ctx, tx, request.TenantID, existing.TraceID, r.now().UTC()); err != nil {
			return store.IngestReceipt{}, err
		}
		if err := tx.Commit(ctx); err != nil {
			return store.IngestReceipt{}, fmt.Errorf("commit tainted replay: %w", err)
		}
		return resolved, nil
	}
	existingArchiveKey, traceFound, err := findTraceArchiveKey(ctx, tx, request.TenantID, request.Batch.Trace.ID)
	if err != nil {
		return store.IngestReceipt{}, fmt.Errorf("find trace run: %w", err)
	}
	if traceFound && existingArchiveKey != request.Archive.Key {
		if cancelErr := tx.Cancel(ctx); cancelErr != nil {
			return store.IngestReceipt{}, fmt.Errorf("cancel conflicting trace transaction: %w", cancelErr)
		}
		return store.IngestReceipt{}, store.ErrTraceConflict
	}

	createdAt := r.now().UTC()
	receipt := store.IngestReceipt{
		ID:          store.ReceiptID(request.TenantID, request.IdempotencyKeyHash),
		TenantID:    request.TenantID,
		TraceID:     request.Batch.Trace.ID,
		ContentHash: request.Batch.Hash,
		WorkflowID:  store.WorkflowID(request.TenantID, request.Batch.Trace.ID),
		Disposition: store.DispositionAccepted,
		CreatedAt:   createdAt,
	}
	if err := createReceipt(ctx, tx, request, receipt); err != nil {
		return store.IngestReceipt{}, err
	}
	if traceFound {
		if request.Trust == domain.TrustTainted {
			if err := markTraceTainted(ctx, tx, request.TenantID, request.Batch.Trace.ID, createdAt); err != nil {
				return store.IngestReceipt{}, err
			}
		}
		if err := tx.Commit(ctx); err != nil {
			return store.IngestReceipt{}, fmt.Errorf("commit aggregate reuse receipt: %w", err)
		}
		return receipt, nil
	}
	if err := createTrace(ctx, tx, request, createdAt); err != nil {
		return store.IngestReceipt{}, err
	}
	if err := createArchive(ctx, tx, request, createdAt); err != nil {
		return store.IngestReceipt{}, err
	}
	for _, event := range request.Batch.Events {
		if err := createEvent(ctx, tx, request, event, createdAt); err != nil {
			return store.IngestReceipt{}, err
		}
	}
	if r.failure == failureAfterEvents {
		return store.IngestReceipt{}, errInjectedFailure
	}
	if err := createOutbox(ctx, tx, request, receipt, createdAt); err != nil {
		return store.IngestReceipt{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return store.IngestReceipt{}, fmt.Errorf("commit ingest transaction: %w", err)
	}
	observability.RecordOutboxCreated(ctx)
	return receipt, nil
}

type traceArchiveRow struct {
	ArchiveKey string `json:"archive_key"`
}

func findTraceArchiveKey[S interface {
	*surrealdb.DB | *surrealdb.Transaction
}](ctx context.Context, sender S, tenantID domain.TenantID, traceID domain.TraceID) (archive.Key, bool, error) {
	results, err := surrealdb.Query[[]traceArchiveRow](ctx, sender, `
		SELECT archive_key
		FROM trace_run
		WHERE tenant_id = $tenant_id AND trace_id = $trace_id
		LIMIT 1`, map[string]any{
		"tenant_id": string(tenantID),
		"trace_id":  string(traceID),
	})
	if err != nil {
		return "", false, err
	}
	if results == nil || len(*results) == 0 || len((*results)[0].Result) == 0 {
		return "", false, nil
	}
	return archive.Key((*results)[0].Result[0].ArchiveKey), true, nil
}

type receiptRow struct {
	ReceiptID   string    `json:"receipt_id"`
	TenantID    string    `json:"tenant_id"`
	TraceID     string    `json:"trace_id"`
	ContentHash string    `json:"content_hash"`
	CreatedAt   time.Time `json:"created_at"`
}

func (r *IngestRepository) findReceipt(ctx context.Context, tenantID domain.TenantID, keyHash string) (store.IngestReceipt, bool, error) {
	return findReceipt(ctx, r.db, tenantID, keyHash)
}

func findReceipt[S interface {
	*surrealdb.DB | *surrealdb.Transaction
}](ctx context.Context, sender S, tenantID domain.TenantID, keyHash string) (store.IngestReceipt, bool, error) {
	results, err := surrealdb.Query[[]receiptRow](ctx, sender, `
		SELECT receipt_id, tenant_id, trace_id, content_hash, created_at
		FROM ingest_receipt
		WHERE tenant_id = $tenant_id AND idempotency_key_hash = $key_hash
		LIMIT 1`, map[string]any{
		"tenant_id": string(tenantID),
		"key_hash":  keyHash,
	})
	if err != nil {
		return store.IngestReceipt{}, false, err
	}
	if results == nil || len(*results) == 0 || len((*results)[0].Result) == 0 {
		return store.IngestReceipt{}, false, nil
	}
	row := (*results)[0].Result[0]
	receipt := store.IngestReceipt{
		ID:          domain.ReceiptID(row.ReceiptID),
		TenantID:    domain.TenantID(row.TenantID),
		TraceID:     domain.TraceID(row.TraceID),
		ContentHash: row.ContentHash,
		WorkflowID:  store.WorkflowID(domain.TenantID(row.TenantID), domain.TraceID(row.TraceID)),
		Disposition: store.DispositionAccepted,
		CreatedAt:   row.CreatedAt,
	}
	return receipt, true, nil
}

func resolveExisting(receipt store.IngestReceipt, contentHash string) (store.IngestReceipt, error) {
	if receipt.ContentHash != contentHash {
		return store.IngestReceipt{}, store.ErrIdempotencyConflict
	}
	receipt.Disposition = store.DispositionDuplicate
	return receipt, nil
}

func createReceipt(ctx context.Context, tx *surrealdb.Transaction, request store.CommitIngestRequest, receipt store.IngestReceipt) error {
	return execute(ctx, tx, "create ingest receipt", "CREATE ONLY ingest_receipt CONTENT $record", map[string]any{"record": map[string]any{
		"tenant_id":            string(request.TenantID),
		"receipt_id":           string(receipt.ID),
		"trace_id":             string(receipt.TraceID),
		"idempotency_key_hash": request.IdempotencyKeyHash,
		"disposition":          string(store.DispositionAccepted),
		"created_at":           receipt.CreatedAt,
		"schema_version":       request.Batch.SchemaVersion,
		"content_hash":         request.Batch.Hash,
	}})
}

func createTrace(ctx context.Context, tx *surrealdb.Transaction, request store.CommitIngestRequest, createdAt time.Time) error {
	record := map[string]any{
		"tenant_id":      string(request.TenantID),
		"trace_id":       string(request.Batch.Trace.ID),
		"event_count":    len(request.Batch.Events),
		"archive_key":    string(request.Archive.Key),
		"created_at":     createdAt,
		"schema_version": request.Batch.SchemaVersion,
		"content_hash":   store.TraceContentHash(request.Batch.Trace.ID),
	}
	if request.Trust != domain.TrustUnknown {
		record["trust"] = string(request.Trust)
	}
	return execute(ctx, tx, "create trace run", "CREATE ONLY trace_run CONTENT $record", map[string]any{"record": record})
}

func createArchive(ctx context.Context, tx *surrealdb.Transaction, request store.CommitIngestRequest, createdAt time.Time) error {
	return execute(ctx, tx, "create archive reference", "CREATE ONLY archive_object CONTENT $record", map[string]any{"record": map[string]any{
		"tenant_id":      string(request.TenantID),
		"archive_key":    string(request.Archive.Key),
		"byte_size":      request.Archive.Size,
		"created_at":     createdAt,
		"schema_version": request.Batch.SchemaVersion,
		"content_hash":   request.Archive.Hash,
	}})
}

func createEvent(ctx context.Context, tx *surrealdb.Transaction, request store.CommitIngestRequest, event domain.CanonicalEvent, createdAt time.Time) error {
	payload := map[string]any{
		"client_event_id": event.ClientEventID,
		"occurred_at":     event.OccurredAt,
		"tool_version":    event.ToolVersion,
		"fields":          event.Fields,
		"result":          event.Result,
	}
	record := map[string]any{
		"tenant_id":      string(request.TenantID),
		"trace_id":       string(request.Batch.Trace.ID),
		"event_id":       string(event.ID),
		"sequence":       event.Position,
		"kind":           event.Kind,
		"payload":        payload,
		"created_at":     createdAt,
		"schema_version": request.Batch.SchemaVersion,
		"content_hash":   store.EventContentHash(event.ID),
	}
	if event.ToolName != "" {
		record["tool_name"] = event.ToolName
	}
	if event.Result != nil && event.Result.ExitCode != nil {
		record["exit_code"] = int(*event.Result.ExitCode)
	}
	return execute(ctx, tx, "create canonical event", "CREATE ONLY canonical_event CONTENT $record", map[string]any{"record": record})
}

func createOutbox(ctx context.Context, tx *surrealdb.Transaction, request store.CommitIngestRequest, receipt store.IngestReceipt, createdAt time.Time) error {
	return execute(ctx, tx, "create outbox job", "CREATE ONLY outbox_job CONTENT $record", map[string]any{"record": map[string]any{
		"tenant_id":        string(request.TenantID),
		"workflow_id":      receipt.WorkflowID,
		"trace_id":         string(request.Batch.Trace.ID),
		"job_type":         "synthesize_trace",
		"state":            "pending",
		"attempt_count":    0,
		"lease_generation": 0,
		"available_at":     createdAt,
		"created_at":       createdAt,
		"schema_version":   request.Batch.SchemaVersion,
		"content_hash":     request.Batch.Hash,
	}})
}

func execute(ctx context.Context, tx *surrealdb.Transaction, operation, statement string, variables map[string]any) error {
	if _, err := surrealdb.Query[any](ctx, tx, statement, variables); err != nil {
		return fmt.Errorf("%s: %w", operation, err)
	}
	return nil
}

func waitForRetry(ctx context.Context, attempt int) error {
	base := min(10*time.Millisecond<<attempt, 250*time.Millisecond)
	jitter := time.Duration(rand.Int63n(max(1, int64(base/2))))
	timer := time.NewTimer(base + jitter)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (r *IngestRepository) Counts(ctx context.Context) (store.AggregateCounts, error) {
	if r.db == nil {
		return store.AggregateCounts{}, errors.New("SurrealDB ingest repository is not configured")
	}
	tables := []string{"ingest_receipt", "trace_run", "canonical_event", "archive_object", "outbox_job"}
	counts := make([]int, len(tables))
	for index, table := range tables {
		value, err := tableCount(ctx, r.db, table)
		if err != nil {
			return store.AggregateCounts{}, err
		}
		counts[index] = value
	}
	return store.AggregateCounts{Receipts: counts[0], Traces: counts[1], Events: counts[2], Archives: counts[3], OutboxJobs: counts[4]}, nil
}

func tableCount(ctx context.Context, db *surrealdb.DB, table string) (int, error) {
	type countRow struct {
		Count int `json:"count"`
	}
	statement := "SELECT count() AS count FROM " + table + " GROUP ALL"
	results, err := surrealdb.Query[[]countRow](ctx, db, statement, nil)
	if err != nil {
		return 0, fmt.Errorf("count %s: %w", table, err)
	}
	if results == nil || len(*results) == 0 || len((*results)[0].Result) == 0 {
		return 0, nil
	}
	return (*results)[0].Result[0].Count, nil
}

// isUniqueIndexViolation reports whether err is SurrealDB rejecting a write
// because a unique index already holds the value. That is a conflict with
// stored data, not an outage, so it must not be reported as retryable.
func isUniqueIndexViolation(err error) bool {
	var serverErr *surrealdb.ServerError
	if errors.As(err, &serverErr) && serverErr.Kind == surrealdb.KindAlreadyExists {
		return true
	}
	return err != nil && strings.Contains(err.Error(), "already contains")
}

func markTraceTainted(ctx context.Context, tx *surrealdb.Transaction, tenantID domain.TenantID, traceID domain.TraceID, at time.Time) error {
	scope := map[string]any{"tenant_id": string(tenantID), "trace_id": string(traceID)}
	if err := execute(ctx, tx, "mark trace tainted", `UPDATE trace_run SET trust = "tainted", trust_fence = (trust_fence ?? 0) + 1 WHERE tenant_id = $tenant_id AND trace_id = $trace_id`, scope); err != nil {
		return err
	}
	if err := revokeTaintedTraceCredit(ctx, tx, tenantID, traceID, at); err != nil {
		return err
	}
	rows, err := surrealdb.Query[[]struct {
		VersionID string `json:"procedure_version_id"`
	}](ctx, tx, `SELECT procedure_version_id FROM synthesis_manifest WHERE tenant_id = $tenant_id AND trace_id = $trace_id AND procedure_version_id != NONE`, scope)
	if err != nil {
		return fmt.Errorf("find procedures taught by a tainted trace: %w", err)
	}
	if rows == nil || len(*rows) == 0 {
		return nil
	}
	seen := map[string]bool{}
	for _, row := range (*rows)[0].Result {
		if row.VersionID == "" || seen[row.VersionID] {
			continue
		}
		seen[row.VersionID] = true
		if err := execute(ctx, tx, "clear procedure trust", `UPDATE procedure_version SET trust = NONE WHERE tenant_id = $tenant_id AND procedure_version_id = $version_id`, map[string]any{"tenant_id": string(tenantID), "version_id": row.VersionID}); err != nil {
			return err
		}
		document, _, err := currentLifecycleDocument(ctx, tx, tenantID, row.VersionID)
		if errors.Is(err, lifecycle.ErrLifecycleConflict) {
			continue
		}
		if err != nil {
			return fmt.Errorf("read procedure taught by a tainted trace: %w", err)
		}
		if document.Trust != domain.TrustClean {
			continue
		}
		revised, err := retrieval.ReviseTrust(document, domain.TrustUnknown)
		if err != nil {
			return err
		}
		if _, err := publishRetrievalDocument(ctx, tx, projection.Projection{TenantID: tenantID, Version: projection.Version{ID: row.VersionID}, CreatedAt: at}, revised); err != nil {
			return fmt.Errorf("republish procedure taught by a tainted trace: %w", err)
		}
	}
	return nil
}

func revokeTaintedTraceCredit(ctx context.Context, tx *surrealdb.Transaction, tenantID domain.TenantID, traceID domain.TraceID, at time.Time) error {
	rows, err := surrealdb.Query[[]struct {
		ID        string                `json:"outcome_credit_id"`
		OutcomeID string                `json:"outcome_id"`
		Canonical string                `json:"canonical_credit"`
		Hash      string                `json:"content_hash"`
		VersionID string                `json:"procedure_version_id"`
		Class     string                `json:"credit_class"`
		Injection string                `json:"injection_id"`
		Execution string                `json:"task_execution_id"`
		Manifest  string                `json:"rule_manifest_id"`
		Selection string                `json:"selection_hash"`
		Reasons   []string              `json:"reason_codes"`
		CreatedAt models.CustomDateTime `json:"created_at"`
		ExpiresAt models.CustomDateTime `json:"expires_at"`
		Schema    string                `json:"schema_version"`
	}](ctx, tx, `SELECT outcome_credit_id, outcome_id, canonical_credit, content_hash, procedure_version_id, credit_class, injection_id, task_execution_id, rule_manifest_id, selection_hash, reason_codes, created_at, expires_at, schema_version FROM outcome_credit WHERE tenant_id = $tenant_id AND credit_class != "unattributable" AND outcome_id IN (SELECT VALUE outcome_id FROM outcome_evidence WHERE tenant_id = $tenant_id AND trace_id = $trace_id)`,
		map[string]any{"tenant_id": string(tenantID), "trace_id": string(traceID)})
	if err != nil {
		return fmt.Errorf("find credit earned by a tainted trace: %w", err)
	}
	if rows == nil || len(*rows) == 0 {
		return nil
	}
	for _, row := range (*rows)[0].Result {
		if err := execute(ctx, tx, "revoke credit earned by a tainted trace", `DELETE outcome_credit WHERE tenant_id = $tenant_id AND outcome_credit_id = $credit_id`, map[string]any{"tenant_id": string(tenantID), "credit_id": row.ID}); err != nil {
			return err
		}
		var stored credit.Record
		replaced := false
		if json.Unmarshal([]byte(row.Canonical), &stored) == nil {
			stored.ID, stored.ContentHash, stored.CanonicalJSON = row.ID, row.Hash, []byte(row.Canonical)
			if revoked, taintErr := credit.Tainted(stored); taintErr == nil {
				if err := createOutcomeCredit(ctx, tx, revoked); err != nil {
					return err
				}
				replaced = true
			}
		}
		if !replaced {
			reasons := append([]string{"tainted_trace"}, row.Reasons...)
			slices.Sort(reasons)
			sum := sha256.Sum256([]byte(row.Canonical + "\x00tainted_trace"))
			tombstone := map[string]any{
				"tenant_id": string(tenantID), "outcome_credit_id": row.ID, "outcome_id": row.OutcomeID, "injection_id": row.Injection,
				"task_execution_id": row.Execution, "credit_class": string(credit.Unattributable), "rule_manifest_id": row.Manifest,
				"selection_hash": row.Selection, "reason_codes": slices.Compact(reasons), "canonical_credit": row.Canonical,
				"created_at": row.CreatedAt, "expires_at": row.ExpiresAt, "schema_version": row.Schema, "content_hash": hex.EncodeToString(sum[:]),
			}
			if row.VersionID != "" {
				tombstone["procedure_version_id"] = row.VersionID
			}
			if err := execute(ctx, tx, "create tainted credit tombstone", "CREATE ONLY outcome_credit CONTENT $record", map[string]any{"record": tombstone}); err != nil {
				return err
			}
		}
		if row.VersionID != "" && (row.Class == string(credit.CausalSuccess) || row.Class == string(credit.CausalFailure)) {
			if err := execute(ctx, tx, "count revoked credit", `UPDATE procedure_version SET revoked_credit_count = (revoked_credit_count ?? 0) + 1 WHERE tenant_id = $tenant_id AND procedure_version_id = $version_id`, map[string]any{"tenant_id": string(tenantID), "version_id": row.VersionID}); err != nil {
				return err
			}
		}
		id := store.CreditTaintedAuditEventID(tenantID, domain.OutcomeID(row.OutcomeID))
		if err := execute(ctx, tx, "create tainted credit audit", "CREATE ONLY audit_event CONTENT $record", map[string]any{"record": map[string]any{
			"tenant_id": string(tenantID), "audit_event_id": id, "event_type": "outcome_credit_revoked",
			"subject_id": row.OutcomeID, "reason_code": "tainted_trace",
			"details":    map[string]any{"trace_id": string(traceID), "outcome_credit_id": row.ID, "prior_credit_class": row.Class, "procedure_version_id": row.VersionID, "reclassified": replaced},
			"created_at": at, "schema_version": "audit.v1", "content_hash": id[6:],
		}}); err != nil {
			return err
		}
	}
	return nil
}
