package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (observer postgresCatalogObserver) observeManagedPostgresAdoption(ctx context.Context, volumeRoot string,
	request *agentpb.ObserveServices, approved executionplan.PostgresRecoveryCatalogRequest, artifact []byte,
) (*agentpb.ServiceObservationResult, error) {
	query := request.GetPostgresRecoveryCatalog()
	result, err := composehelper.ObserveManagedPostgresAdoptionPreflight(
		ctx,
		observer.runner,
		composehelper.ManagedPostgresAdoptionPreflightInput{
			Actor: observer.executor, VolumeRoot: volumeRoot, AppliedArtifact: artifact,
			PriorReference: approved.Target.PriorReference, PriorRuntime: query.GetPredecessor(),
			ConsumerSubnet: approved.ManagedAdoptionConsumerSubnet,
		},
	)
	if err != nil {
		return nil, err
	}
	evidence, err := executionplan.EncodeManagedPostgresAdoptionResult(request.GetRequestId(), query, result)
	if err != nil {
		return nil, err
	}
	return &agentpb.ServiceObservationResult{RequestId: request.GetRequestId(), PostgresRecoveryCatalog: evidence}, nil
}
