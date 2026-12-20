package agentchannel

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// ObservePostgresRecoveryCatalog asks the selected authenticated Agent process
// for a bounded read of the previously approved serving runtime.
func (r *Registry) ObservePostgresRecoveryCatalog(
	ctx context.Context, executor workexecution.Identity, process [16]byte, volumeRoot string,
	query *agentpb.ObservePostgresRecoveryCatalog,
) (executionplan.PostgresRecoveryCatalogObservation, error) {
	var zero executionplan.PostgresRecoveryCatalogObservation
	if executor.Validate() != nil || executor.Executor != workexecution.Agent || process == [16]byte{} ||
		len(query.GetProtectedArtifact()) != 0 || query.GetManagedAdoptionConsumerSubnet() != "" {
		return zero, errs.New(
			errs.KindValidationFailed,
			"PostgreSQL recovery catalog requires the captured Agent process",
		)
	}
	if _, err := executionplan.OpenPostgresRecoveryCatalogRequest(query, executor.HostID, volumeRoot); err != nil {
		return zero, err
	}
	query = proto.CloneOf(query)
	result, err := r.observeServiceRequest(
		ctx,
		executor.AgentID,
		executor.HostID,
		volumeRoot,
		executor.Generation,
		process,
		&agentpb.ObserveServices{PostgresRecoveryCatalog: query},
	)
	if err != nil {
		return zero, err
	}
	return executionplan.OpenPostgresRecoveryCatalogResult(
		result.GetRequestId(),
		query,
		result.GetPostgresRecoveryCatalog(),
	)
}
