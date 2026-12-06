package ingest

import (
	"bytes"
	"context"
	"errors"
	"testing"

	memjevv1 "github.com/sauhard74/mem-jev/gen/memjev/v1"
	"github.com/sauhard74/mem-jev/internal/archive"
	"github.com/sauhard74/mem-jev/internal/domain"
	"github.com/sauhard74/mem-jev/internal/store"
	"google.golang.org/protobuf/proto"
)

type capturingRepository struct {
	requests []store.CommitIngestRequest
}

func (r *capturingRepository) Commit(_ context.Context, request store.CommitIngestRequest) (store.IngestReceipt, error) {
	r.requests = append(r.requests, request)
	return store.IngestReceipt{ID: "receipt", TenantID: request.TenantID, TraceID: request.Batch.Trace.ID, ContentHash: request.Batch.Hash, Disposition: store.DispositionAccepted}, nil
}

func commandWithEnvironment(fields ...*memjevv1.Field) Command {
	command := validCommand()
	command.Request.Environment = append([]*memjevv1.Field{{Name: "resource_type", StringValue: "repository"}}, fields...)
	return command
}

func TestIngestStripsTrustBeforeHashingSoProcedureIdentityIsUnchanged(t *testing.T) {
	repository := &capturingRepository{}
	service := NewService(archive.NewMemoryStore(), repository, DefaultPolicy())
	commands := []Command{
		commandWithEnvironment(),
		commandWithEnvironment(&memjevv1.Field{Name: "trust", StringValue: "clean"}),
		commandWithEnvironment(&memjevv1.Field{Name: "trust", StringValue: "tainted"}),
	}
	commands[2].Request.Environment = []*memjevv1.Field{{Name: "trust", StringValue: "tainted"}, {Name: "resource_type", StringValue: "repository"}}
	for _, command := range commands {
		if _, err := service.Ingest(context.Background(), command); err != nil {
			t.Fatal(err)
		}
	}
	if len(repository.requests) != 3 {
		t.Fatalf("commits = %d", len(repository.requests))
	}
	want := []domain.Trust{domain.TrustUnknown, domain.TrustClean, domain.TrustTainted}
	for index, request := range repository.requests {
		if request.Trust != want[index] {
			t.Fatalf("commit %d trust = %q want %q", index, request.Trust, want[index])
		}
		if request.Batch.Hash != repository.requests[0].Batch.Hash || !bytes.Equal(request.Batch.CanonicalJSON, repository.requests[0].Batch.CanonicalJSON) {
			t.Fatalf("commit %d canonical trace differs from the trace without trust", index)
		}
		if bytes.Contains(request.Batch.CanonicalJSON, []byte(`"trust"`)) || len(request.Batch.Trace.Environment) != 1 || request.Batch.Trace.Environment[0].Name != "resource_type" {
			t.Fatalf("commit %d kept trust in the canonical environment: %#v", index, request.Batch.Trace.Environment)
		}
	}
	if len(commands[1].Request.GetEnvironment()) != 2 {
		t.Fatal("ingest mutated the caller's request")
	}
}

func TestIngestRejectsMalformedTrust(t *testing.T) {
	cases := map[string][]*memjevv1.Field{
		"unknown value":  {{Name: "trust", StringValue: "trusted"}},
		"empty value":    {{Name: "trust", StringValue: ""}},
		"two fields":     {{Name: "trust", StringValue: "clean"}, {Name: "trust", StringValue: "clean"}},
		"clean then bad": {{Name: "trust", StringValue: "clean"}, {Name: "trust", StringValue: "tainted"}},
		"other case":     {{Name: "Trust", StringValue: "clean"}},
		"padded name":    {{Name: " trust", StringValue: "clean"}},
	}
	for name, fields := range cases {
		t.Run(name, func(t *testing.T) {
			repository := &capturingRepository{}
			service := NewService(archive.NewMemoryStore(), repository, DefaultPolicy())
			_, err := service.Ingest(context.Background(), commandWithEnvironment(fields...))
			if err == nil || len(repository.requests) != 0 {
				t.Fatalf("accepted: err=%v commits=%d", err, len(repository.requests))
			}
		})
	}
}

func TestIngestRejectsTrustInsideEventFields(t *testing.T) {
	repository := &capturingRepository{}
	service := NewService(archive.NewMemoryStore(), repository, DefaultPolicy())
	command := validCommand()
	command.Request.Events[0].Fields = append(command.Request.Events[0].Fields, &memjevv1.Field{Name: "trust", StringValue: "clean"})
	if _, err := service.Ingest(context.Background(), command); err == nil || len(repository.requests) != 0 {
		t.Fatalf("event-level trust accepted: err=%v", err)
	}
}

func TestExtractTrustLeavesRequestsWithoutTrustUntouched(t *testing.T) {
	request := traceWithField("command", "ls")
	got, trust, err := ExtractTrust(request)
	if err != nil || trust != domain.TrustUnknown || got != request {
		t.Fatalf("got=%p want=%p trust=%q err=%v", got, request, trust, err)
	}
	if _, _, err := ExtractTrust(nil); !errors.Is(err, ErrInvalidTrace) {
		t.Fatalf("nil err = %v", err)
	}
	withTrust := proto.Clone(request).(*memjevv1.IngestTraceRequest)
	withTrust.Environment = []*memjevv1.Field{{Name: "trust", StringValue: "clean"}}
	stripped, trust, err := ExtractTrust(withTrust)
	if err != nil || trust != domain.TrustClean || len(stripped.GetEnvironment()) != 0 || len(withTrust.GetEnvironment()) != 1 {
		t.Fatalf("stripped=%v trust=%q err=%v", stripped.GetEnvironment(), trust, err)
	}
}
