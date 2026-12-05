package api

import (
	"context"
	"errors"

	"buf.build/go/protovalidate"
	"connectrpc.com/connect"
	memjevv1 "github.com/sauhard74/mem-jev/gen/memjev/v1"
	procedurelifecycle "github.com/sauhard74/mem-jev/internal/lifecycle"
	"github.com/sauhard74/mem-jev/internal/policy"
	"github.com/sauhard74/mem-jev/internal/security"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type procedureHandler struct {
	describer procedurelifecycle.Describer
}

func (h *procedureHandler) DescribeProcedures(ctx context.Context, request *connect.Request[memjevv1.DescribeProceduresRequest]) (*connect.Response[memjevv1.DescribeProceduresResponse], error) {
	principal, ok := security.PrincipalFromContext(ctx)
	if !ok {
		return nil, safeConnectError(ctx, connect.CodeUnauthenticated, "authentication_required", false)
	}
	if principal.Consent != policy.RecallOnly && principal.Consent != policy.LearnAndRecall {
		return nil, safeConnectError(ctx, connect.CodePermissionDenied, "recall_not_permitted", false)
	}
	if protovalidate.Validate(request.Msg) != nil || procedurelifecycle.ValidateDescribeRequest(principal.TenantID, request.Msg.GetProcedureVersionIds()) != nil {
		return nil, safeConnectError(ctx, connect.CodeInvalidArgument, "invalid_describe_request", false)
	}
	if h.describer == nil {
		return nil, safeConnectError(ctx, connect.CodeUnavailable, "describe_unavailable", true)
	}
	result, err := h.describer.DescribeProcedures(ctx, principal.TenantID, request.Msg.GetProcedureVersionIds())
	if errors.Is(err, procedurelifecycle.ErrInvalidDescribe) {
		return nil, safeConnectError(ctx, connect.CodeInvalidArgument, "invalid_describe_request", false)
	}
	if err != nil {
		return nil, mapDomainError(ctx, err)
	}
	return connect.NewResponse(describeResponse(result)), nil
}

func describeResponse(result []procedurelifecycle.Description) *memjevv1.DescribeProceduresResponse {
	procedures := make([]*memjevv1.ProcedureDescription, len(result))
	for index, item := range result {
		steps := make([]*memjevv1.ProcedurePlanStep, len(item.Steps))
		for stepIndex, step := range item.Steps {
			steps[stepIndex] = &memjevv1.ProcedurePlanStep{Ordinal: step.Ordinal, ToolName: step.ToolName, ToolVersion: step.ToolVersion, ContractVersionId: step.ContractVersionID}
		}
		evidence := &memjevv1.ProcedureEvidence{
			CausalSuccessCount: item.Evidence.CausalSuccessCount, CausalFailureCount: item.Evidence.CausalFailureCount,
			AssociatedSuccessCount: item.Evidence.AssociatedSuccessCount, AssociatedFailureCount: item.Evidence.AssociatedFailureCount,
			UnsafeOutcomeCount: item.Evidence.UnsafeOutcomeCount, WilsonLowerBoundPpm: item.Evidence.WilsonLowerBoundPPM,
		}
		if !item.Evidence.LatestCausalSuccessAt.IsZero() {
			evidence.LatestCausalSuccessAt = timestamppb.New(item.Evidence.LatestCausalSuccessAt)
		}
		if !item.Evidence.LatestFailureAt.IsZero() {
			evidence.LatestFailureAt = timestamppb.New(item.Evidence.LatestFailureAt)
		}
		procedures[index] = &memjevv1.ProcedureDescription{
			ProcedureVersionId: item.ProcedureVersionID, ProcedureId: item.ProcedureID, Lifecycle: lifecycle(string(item.State)),
			Quarantined: item.State == procedurelifecycle.Quarantined, Retired: item.State == procedurelifecycle.Retired,
			ObservedEndToEnd: item.ObservedEndToEnd, Steps: steps, Evidence: evidence, Trust: procedureTrust(item.Trust),
		}
	}
	return &memjevv1.DescribeProceduresResponse{Procedures: procedures}
}
