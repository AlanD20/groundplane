package agentchannel

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// ObserveManagedPostgresRestorePredecessor keeps review on the authenticated
// Agent process selected for the durably captured Managed endpoint.
func (r *Registry) ObserveManagedPostgresRestorePredecessor(
	ctx context.Context,
	executor workexecution.Identity,
	process [16]byte,
	volumeRoot string,
	scope backingchange.ManagedPostgresPredecessorAbsence,
) (bool, *backingchange.ManagedPostgresAbsenceObservation, error) {
	if executor.Validate() != nil || executor.Executor != workexecution.Agent || process == [16]byte{} ||
		executor.HostID != scope.Topology.HostID {
		return false, nil, errs.New(
			errs.KindValidationFailed,
			"Managed PostgreSQL predecessor observation requires the captured Agent process",
		)
	}
	query, err := executionplan.EncodeManagedPostgresRestorePredecessorRequest(scope, volumeRoot)
	if err != nil {
		return false, nil, err
	}
	result, err := r.observeServiceRequest(
		ctx,
		executor.AgentID,
		executor.HostID,
		volumeRoot,
		executor.Generation,
		process,
		&agentpb.ObserveServices{ManagedPostgresRestorePredecessor: query},
	)
	if err != nil {
		return false, nil, err
	}
	return executionplan.OpenManagedPostgresRestorePredecessorResult(
		result.GetRequestId(),
		query,
		result.GetManagedPostgresRestorePredecessor(),
	)
}
