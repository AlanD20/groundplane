package backupruntime

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func recoverManagedPostgresLogicalCandidate(ctx context.Context, bound executionplan.BoundBackingChange,
	assignment *agentpb.BackingChangeAssignment, started workexecution.Attempt, effect backingchange.Effect,
	revision int64, volumeRoot string, dependencies PostgresInstanceCandidateDependencies,
) (ManagedPostgresCandidateRecovery, error) {
	var zero ManagedPostgresCandidateRecovery
	request, imported, err := PreparePostgresLogicalCandidate(
		ctx,
		bound,
		assignment,
		started,
		effect,
		revision,
		volumeRoot,
		dependencies,
	)
	if err != nil {
		return zero, err
	}
	if err := VerifyAndStopPostgresLogicalCandidate(ctx, request, imported, dependencies); err != nil {
		return zero, err
	}
	recovered, err := logicalPostgresRecoveryObservation(imported)
	if err != nil {
		return zero, err
	}
	wire, err := dependencies.LookupShutdown(ctx)
	if err != nil {
		return zero, err
	}
	stopped, err := executionplan.DecodePostgresShutdownObservation(wire)
	if err != nil {
		return zero, err
	}
	if err := executionplan.ValidatePostgresShutdownObservation(stopped, recovered, started.Deadline, time.Now()); err != nil {
		return zero, err
	}
	return ManagedPostgresCandidateRecovery{Effect: effect, GrantRevision: revision, Recovery: recovered,
		Shutdown: stopped, logical: &request}, nil
}

// RetireManagedPostgresLogicalCandidateStage clears only the stopped private
// import after the caller proves both durable and physical dormant custody.
func RetireManagedPostgresLogicalCandidateStage(ctx context.Context, bound executionplan.BoundBackingChange,
	recovered ManagedPostgresCandidateRecovery, volumeRoot string, dependencies PostgresInstanceCandidateDependencies,
	requireDormant func(context.Context, pginstancebackup.RestoreCandidateTransfer) error,
) error {
	if bound.Plan.Mode != backingchange.Managed || bound.Plan.Operation != backingchange.ReplaceWithDatabase ||
		recovered.logical == nil {
		return invalidPostgresInstanceCandidate()
	}
	return RetirePostgresLogicalCandidateStage(ctx, bound, *recovered.logical, volumeRoot, dependencies, requireDormant)
}
