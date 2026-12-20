package agentchannel

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func (r *Registry) ObserveManagedPostgresAdoption(
	ctx context.Context,
	executor workexecution.Identity,
	process [16]byte,
	volumeRoot string,
	query *agentpb.ObservePostgresRecoveryCatalog,
) (executionplan.ManagedPostgresAdoptionPreflight, error) {
	var zero executionplan.ManagedPostgresAdoptionPreflight
	if executor.Validate() != nil || executor.Executor != workexecution.Agent || process == [16]byte{} ||
		query.GetManagedAdoptionConsumerSubnet() == "" || len(query.GetProtectedArtifact()) != 0 {
		return zero, errs.New(
			errs.KindValidationFailed,
			"PostgreSQL adoption observation requires the captured Agent process and consumer subnet",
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
	return executionplan.OpenManagedPostgresAdoptionResult(
		result.GetRequestId(),
		query,
		result.GetPostgresRecoveryCatalog(),
		executor,
	)
}
