package agent

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type DirectPostgresRollbackVerified struct {
	Attempt         workexecution.Attempt
	Progress        backingchange.RollbackCutover
	VerifyRevision  int64
	Observation     executionplan.PostgresRollbackOriginalReport
	FenceRecordedAt time.Time
}

// runDirectPostgresRollbackToVerifiedOriginal runs the candidate fence and
// the retained original's read-only verification under the started worker.
func (exchange *nativeExchange) runDirectPostgresRollbackToVerifiedOriginal(
	ctx context.Context,
	attempt workexecution.Attempt,
	saved executionplan.PostgresRollbackAssignment,
	volumeRoot string,
	taskRunner runner.Runner,
) (DirectPostgresRollbackVerified, error) {
	var zero DirectPostgresRollbackVerified
	if ctx == nil || taskRunner == nil || attempt.StartedAt == nil || attempt.Executor != exchange.identity ||
		attempt.Input != saved.Progress.Plan {
		return zero, invalidNativePostgresRollback()
	}
	if saved.Stages.VerifiedOriginal != nil {
		return directPostgresRollbackVerified(attempt, saved), nil
	}
	if saved.Stages.Fence == nil {
		var err error
		saved, err = exchange.runDirectPostgresRollbackFence(ctx, attempt, saved, volumeRoot, taskRunner)
		if err != nil {
			return zero, err
		}
	}
	return exchange.verifyDirectPostgresRollbackOriginal(ctx, attempt, saved, volumeRoot, taskRunner)
}

func startDirectPostgresRollback(ack *agentpb.WorkStartAck, attempt workexecution.Attempt,
	saved executionplan.PostgresRollbackAssignment,
) (time.Time, error) {
	started, reconcile, err := workexecution.DecodeAgentStartAck(ack, attempt)
	if err != nil {
		return time.Time{}, err
	}
	sequence := uint64(0)
	switch {
	case saved.Stages.Serving != nil:
		sequence = 6
	case saved.Stages.Started != nil:
		sequence = 5
	case saved.Stages.EnableOriginal != nil:
		sequence = 4
	case saved.Stages.VerifiedOriginal != nil:
		sequence = 3
	case saved.Stages.Fence != nil:
		sequence = 2
	case saved.Stages.Preflight != nil:
		sequence = 1
	}
	if sequence != ack.GetCheckpointSequence() ||
		sequence != 0 &&
			(!reconcile || saved.Stages.Preflight == nil || saved.Stages.Preflight.ObservedAt.Before(started)) {
		return time.Time{}, invalidNativePostgresRollback()
	}
	return started, nil
}

func directPostgresRollbackVerified(
	attempt workexecution.Attempt,
	saved executionplan.PostgresRollbackAssignment,
) DirectPostgresRollbackVerified {
	return DirectPostgresRollbackVerified{
		Attempt:         attempt,
		Progress:        saved.Progress,
		VerifyRevision:  saved.Stages.VerifyRevision,
		Observation:     *saved.Stages.VerifiedOriginal,
		FenceRecordedAt: saved.Stages.FenceRecordedAt,
	}
}

func acceptDirectPostgresRollbackProof(progress backingchange.RollbackCutover, plan backingchange.RollbackPlan,
	step backingchange.RollbackStep, proof workexecution.Input,
) (backingchange.RollbackCutover, error) {
	if progress.Pending == nil {
		var err error
		progress, err = progress.Begin(plan)
		if err != nil {
			return backingchange.RollbackCutover{}, err
		}
	}
	if progress.Pending.Step != step || proof.ID != progress.Plan.ID {
		return backingchange.RollbackCutover{}, invalidNativePostgresRollback()
	}
	return progress.Acknowledge(plan, backingchange.RollbackReceipt{
		Effect: *progress.Pending, Observed: progress.Pending.Target, Proof: proof,
	})
}

func directPostgresRollbackInspectionInput(saved executionplan.PostgresRollbackAssignment, volumeRoot string,
	material PostgresRollbackInspectionMaterial,
) composehelper.PostgresRollbackInspectionInput {
	prepared, original := saved.Serving.Candidate.Prepared, saved.OriginalFence
	var replicationPredecessor *backingchange.DirectPredecessor
	if saved.ForwardPlan.Operation == backingchange.ChangeRuntime {
		replicationPredecessor = &saved.OriginalRuntime
	}
	return composehelper.PostgresRollbackInspectionInput{
		Restore: composehelper.DormantPostgresRestoreInput{
			Plan: saved.ForwardPlan, RuntimeInput: material.CandidateRuntime, VolumeRoot: volumeRoot,
			Adopted: pginstancebackup.RestoreCandidateTransfer{
				VolumeID: prepared.DataVolumeID, DockerVolume: prepared.DataDockerName, DataDevice: prepared.DataDevice, DataInode: prepared.DataInode,
			},
		},
		HostID: saved.OriginalRuntime.HostID, PriorInput: material.PriorRuntime, Rollback: saved.Plan, CompletedForward: saved.ForwardProgress,
		OriginalRuntime: replicationPredecessor, OriginalReplication: saved.OriginalReplication,
		OriginalReplicationFence: saved.OriginalReplicationFence,
		Original: composehelper.PostgresRollbackOriginal{
			Receipt:     saved.ForwardProgress.Receipts[1],
			ContainerID: original.ContainerID,
			StoppedAt:   original.FinishedAt,
			Data: composehelper.PostgresDataIdentity{
				Device: original.Storage.Device,
				Inode:  original.Storage.Inode,
			},
		},
		Serving: composehelper.PostgresRollbackServing{
			Receipt:     saved.ForwardProgress.Receipts[5],
			Observation: saved.Serving,
		},
	}
}
