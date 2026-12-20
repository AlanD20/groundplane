package serviceobservation

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func RequestTimeout(request *agentpb.ObserveServices) time.Duration {
	if request.GetPostgresRecoveryCatalog() != nil || request.GetManagedPostgresRestorePredecessor() != nil {
		return 30 * time.Second
	}
	return Timeout
}

func ResultEnvelopeLimit(request *agentpb.ObserveServices) int {
	if request.GetPostgresRecoveryCatalog() != nil {
		return executionplan.MaximumPostgresRecoveryCatalogResultBytes
	}
	return MaximumEnvelopeBytes
}

func RequestEnvelopeLimit(request *agentpb.ObserveServices) int {
	if request.GetPostgresRecoveryCatalog() != nil {
		return executionplan.MaximumPostgresRecoveryCatalogRequestBytes
	}
	return MaximumEnvelopeBytes
}
