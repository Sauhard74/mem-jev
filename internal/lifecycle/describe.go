package lifecycle

import (
	"context"
	"errors"
	"time"

	"github.com/sauhard74/mem-jev/internal/domain"
	"github.com/sauhard74/mem-jev/internal/retrieval"
)

const MaximumDescribedProcedures = 10

var ErrInvalidDescribe = errors.New("invalid procedure describe request")

type DescribedEvidence struct {
	CausalSuccessCount     uint64
	CausalFailureCount     uint64
	AssociatedSuccessCount uint64
	AssociatedFailureCount uint64
	UnsafeOutcomeCount     uint64
	WilsonLowerBoundPPM    uint32
	LatestCausalSuccessAt  time.Time
	LatestFailureAt        time.Time
}

type Description struct {
	ProcedureVersionID string
	ProcedureID        string
	State              State
	ObservedEndToEnd   bool
	Trust              domain.Trust
	Steps              []retrieval.PlanStep
	Evidence           DescribedEvidence
}

type Describer interface {
	DescribeProcedures(ctx context.Context, tenantID domain.TenantID, region string, versionIDs []string) ([]Description, error)
}

func ValidateDescribeRequest(tenantID domain.TenantID, versionIDs []string) error {
	if tenantID == "" || len(versionIDs) == 0 || len(versionIDs) > MaximumDescribedProcedures {
		return ErrInvalidDescribe
	}
	seen := make(map[string]struct{}, len(versionIDs))
	for _, id := range versionIDs {
		if id == "" || len(id) > 128 {
			return ErrInvalidDescribe
		}
		if _, duplicate := seen[id]; duplicate {
			return ErrInvalidDescribe
		}
		seen[id] = struct{}{}
	}
	return nil
}

func DescribedWilsonLowerBoundPPM(successes, failures uint64) uint32 {
	manifest, err := DefaultPolicy()
	if err != nil {
		return 0
	}
	return WilsonLowerBoundPPM(successes, successes+failures, manifest.WilsonZSquaredPPM)
}
