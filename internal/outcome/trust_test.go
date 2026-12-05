package outcome_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/sauhard74/mem-jev/internal/credit"
	"github.com/sauhard74/mem-jev/internal/domain"
	"github.com/sauhard74/mem-jev/internal/outcome"
	"github.com/sauhard74/mem-jev/internal/selection"
	"github.com/sauhard74/mem-jev/internal/store/storetest"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type fixedTrust struct {
	trust  domain.Trust
	err    error
	tenant domain.TenantID
	trace  domain.TraceID
	calls  int
}

func (f *fixedTrust) TraceTrust(_ context.Context, tenantID domain.TenantID, traceID domain.TraceID) (domain.Trust, error) {
	f.calls++
	f.tenant, f.trace = tenantID, traceID
	return f.trust, f.err
}

func attributedCommand(t *testing.T, trust outcome.TraceTrustReader, require bool) (*outcome.Service, *recordingRepository, outcome.Command) {
	t.Helper()
	now := time.Now().UTC()
	selected, err := selection.NewRecord(storetest.SelectionDraft(t, "tenant_a", 'a'), strings.Repeat("d", 64), now.Add(-time.Minute), now.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	rules, err := credit.NewRuleManifest("credit.v1", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	repository := &recordingRepository{}
	service := outcome.NewService(repository, outcome.DefaultPolicy(), outcome.Attribution{Selections: fixedSelectionRepository{record: selected}, Rules: rules, Trust: trust, RequireTrust: require})
	command := validCommand()
	command.Request.InjectionId = selected.InjectionID
	command.Request.TaskExecutionId = selection.TaskExecutionID(selected.InjectionID)
	command.Request.Evidence[0].PredicateId = "goal.done"
	command.Request.Evidence[0].ObservedAt = timestamppb.New(now)
	return service, repository, command
}

func TestServiceReadsTheOutcomeTracesTrustBeforeCrediting(t *testing.T) {
	cases := []struct {
		name    string
		trust   domain.Trust
		require bool
		want    credit.Class
	}{
		{"tainted", domain.TrustTainted, false, credit.Unattributable},
		{"tainted when required", domain.TrustTainted, true, credit.Unattributable},
		{"clean", domain.TrustClean, true, credit.CausalSuccess},
		{"untagged by default", domain.TrustUnknown, false, credit.CausalSuccess},
		{"untagged when required", domain.TrustUnknown, true, credit.Unattributable},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			reader := &fixedTrust{trust: tc.trust}
			service, repository, command := attributedCommand(t, reader, tc.require)
			result, err := service.Record(context.Background(), command)
			if err != nil {
				t.Fatal(err)
			}
			if reader.calls != 1 || reader.tenant != "tenant_a" || string(reader.trace) != command.Request.GetTraceId() {
				t.Fatalf("trust lookup = %#v", reader)
			}
			if repository.request.Credit == nil || repository.request.Credit.Class != tc.want || result.CreditClass != tc.want {
				t.Fatalf("credit = %#v", repository.request.Credit)
			}
		})
	}
}

func TestServiceFailsClosedWhenTrustCannotBeRead(t *testing.T) {
	service, repository, command := attributedCommand(t, &fixedTrust{err: errors.New("database down")}, false)
	if _, err := service.Record(context.Background(), command); err == nil || repository.called {
		t.Fatalf("recorded without trust: err=%v called=%v", err, repository.called)
	}
}
