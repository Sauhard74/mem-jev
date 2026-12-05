package ingest

import (
	memjevv1 "github.com/sauhard74/mem-jev/gen/memjev/v1"
	"github.com/sauhard74/mem-jev/internal/domain"
	"google.golang.org/protobuf/proto"
)

func ExtractTrust(request *memjevv1.IngestTraceRequest) (*memjevv1.IngestTraceRequest, domain.Trust, error) {
	if request == nil {
		return nil, domain.TrustUnknown, ErrInvalidTrace
	}
	stripped, ok := proto.Clone(request).(*memjevv1.IngestTraceRequest)
	if !ok {
		return nil, domain.TrustUnknown, ErrInvalidTrace
	}
	found := false
	trust := domain.TrustUnknown
	kept := make([]*memjevv1.Field, 0, len(stripped.GetEnvironment()))
	for _, field := range stripped.GetEnvironment() {
		if field == nil || field.GetName() != domain.TrustFieldName {
			kept = append(kept, field)
			continue
		}
		parsed, valid := domain.ParseTrust(field.GetStringValue())
		if found || !valid {
			return nil, domain.TrustUnknown, ErrInvalidTrace
		}
		found, trust = true, parsed
	}
	if !found {
		return request, domain.TrustUnknown, nil
	}
	stripped.Environment = kept
	return stripped, trust, nil
}
