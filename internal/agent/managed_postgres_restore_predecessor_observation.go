package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func observeManagedPostgresRestorePredecessor(ctx context.Context, commands runner.Runner, hostID, volumeRoot string,
	request *agentpb.ObserveServices,
) (*agentpb.ServiceObservationResult, error) {
	query := request.GetManagedPostgresRestorePredecessor()
	scope, err := executionplan.OpenManagedPostgresRestorePredecessorRequest(query, hostID, volumeRoot)
	if err != nil {
		return nil, err
	}
	present, absent, err := backingfence.ObserveManagedRestorePredecessor(ctx, volumeRoot, commands, scope)
	if err != nil {
		return nil, err
	}
	result, err := executionplan.EncodeManagedPostgresRestorePredecessorResult(
		request.GetRequestId(),
		query,
		present,
		absent,
	)
	if err != nil {
		return nil, err
	}
	return &agentpb.ServiceObservationResult{
		RequestId:                         request.GetRequestId(),
		ManagedPostgresRestorePredecessor: result,
	}, nil
}
