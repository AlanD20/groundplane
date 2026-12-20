package backupruntime

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func verifyDirectPostgresLogicalCandidate(ctx context.Context, assignment *agentpb.BackingChangeAssignment,
	bound executionplan.BoundBackingChange, started workexecution.Attempt, effect backingchange.Effect,
	revision int64, volumeRoot string, dependencies PostgresCandidateVerification,
) (backingchange.Receipt, int64, error) {
	var zero backingchange.Receipt
	ctx, cancel := context.WithDeadline(ctx, started.Deadline)
	defer cancel()
	existing, err := dependencies.LookupDormant(ctx)
	if err != nil {
		return zero, 0, err
	}
	request, imported, err := PreparePostgresLogicalCandidate(
		ctx,
		bound,
		assignment,
		started,
		effect,
		revision,
		volumeRoot,
		dependencies.Engine,
	)
	if err != nil {
		return zero, 0, err
	}
	if err := VerifyAndStopPostgresLogicalCandidate(ctx, request, imported, dependencies.Engine); err != nil {
		return zero, 0, err
	}

	var dormant executionplan.DormantBackingCandidate
	if existing != nil {
		dormant, err = observeRetainedDormantPostgresCandidate(
			ctx,
			assignment,
			bound,
			existing,
			dependencies.DormantRuntime,
		)
	} else {
		var transfer pginstancebackup.RestoreCandidateTransfer
		transfer, err = TransferPostgresLogicalCandidateStorage(ctx, bound, request, volumeRoot, dependencies.Engine)
		if err == nil {
			dormant, err = dependencies.DormantRuntime(ctx, assignment, transfer, "")
		}
	}
	if err != nil {
		return zero, 0, err
	}
	recovered, err := logicalPostgresRecoveryObservation(imported)
	if err != nil || !matchesDormantPostgresInput(dormant, bound) {
		return zero, 0, invalidPostgresInstanceCandidate()
	}
	generation, err := executionplan.ValidateDormantPostgresCandidate(dormant, bound.Plan, bound.Runtime, recovered)
	if err != nil {
		return zero, 0, err
	}
	wire := executionplan.EncodeDormantBackingCandidate(dormant)
	if existing == nil {
		if err := dependencies.RecordDormant(ctx, wire); err != nil {
			return zero, 0, err
		}
	}
	if err := RetirePostgresLogicalCandidateStage(ctx, bound, request, volumeRoot, dependencies.Engine,
		func(ctx context.Context, expected pginstancebackup.RestoreCandidateTransfer) error {
			recorded, err := dependencies.LookupDormant(ctx)
			if err != nil {
				return err
			}
			actual, err := observeRetainedDormantPostgresCandidate(ctx, assignment, bound, recorded, dependencies.DormantRuntime)
			if err != nil {
				return err
			}
			if actual != dormant || actual.DataVolumeID != expected.VolumeID || actual.DataDockerName != expected.DockerVolume ||
				actual.DataDevice != expected.DataDevice || actual.DataInode != expected.DataInode {
				return invalidPostgresInstanceCandidate()
			}
			return nil
		}); err != nil {
		return zero, 0, err
	}
	committed, err := dependencies.ConfirmVerified(ctx, wire)
	if err != nil {
		return zero, 0, err
	}
	if committed <= revision {
		return zero, 0, invalidPostgresInstanceCandidate()
	}
	return backingchange.Receipt{Effect: effect, Observed: generation, Proof: generation.Runtime}, committed, nil
}
