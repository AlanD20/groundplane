package workdispatch

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func loadPostgresRollbackAssignment(
	ctx context.Context,
	repository *backingchange.Repository,
	ref backingchange.AttemptRef,
	revision int64,
) (*agentpb.BackingChangeAssignment, error) {
	loaded, err := repository.ReadDirectPostgresRollbackAssignment(ctx, ref, revision)
	if err != nil {
		return nil, err
	}
	saved := loaded.Stages
	stages := executionplan.PostgresRollbackAssignmentStages{
		FenceGrantRevision: saved.FenceGrantRevision, DisableRestartRevision: saved.DisableRestartRevision, ShutdownRevision: saved.ShutdownRevision,
		FenceRevision: saved.FenceRevision, FenceRecordedAt: saved.FenceRecordedAt, VerifyRevision: saved.VerifyRevision,
		EnableRevision: saved.EnableRevision, EnableRecordedAt: saved.EnableRecordedAt,
		StartedRevision: saved.StartedRevision, StartedRecordedAt: saved.StartedRecordedAt,
		ServingRevision: saved.ServingRevision, ServingRecordedAt: saved.ServingRecordedAt,
		RestartPolicyActionRevision: saved.RestartPolicyActionRevision, RestartPolicyReceiptRevision: saved.RestartPolicyReceiptRevision,
	}
	if saved.Preflight != nil {
		stages.Preflight = &executionplan.PostgresRollbackPreflight{
			Original:   assignmentFencedRuntime(saved.Preflight.Original),
			Serving:    saved.Preflight.Serving,
			ObservedAt: saved.Preflight.ObservedAt,
		}
	}
	if saved.Fence != nil {
		stages.Fence = &executionplan.PostgresRollbackFenceReport{GrantRevision: saved.Fence.GrantRevision,
			Original: assignmentFencedRuntime(
				saved.Fence.Original,
			), Candidate: assignmentFencedRuntime(saved.Fence.Candidate), ObservedAt: saved.Fence.ObservedAt}
	}
	if saved.VerifiedOriginal != nil {
		observed := assignmentOriginalObservation(*saved.VerifiedOriginal)
		stages.VerifiedOriginal = &observed
	}
	if saved.EnableOriginal != nil {
		stages.EnableOriginal = &executionplan.PostgresRollbackAssignmentEnableOriginal{
			VerifyRevision: saved.EnableOriginal.VerifyRevision,
			Observation:    assignmentOriginalObservation(saved.EnableOriginal.Observation),
		}
	}
	if saved.Started != nil {
		stages.Started = &executionplan.PostgresRollbackStartedReport{GrantRevision: saved.Started.GrantRevision,
			Original: assignmentStartedRuntime(
				saved.Started.Original,
			), Candidate: assignmentFencedRuntime(saved.Started.Candidate), ObservedAt: saved.Started.ObservedAt}
	}
	if saved.Serving != nil {
		stages.Serving = &executionplan.PostgresRollbackServingReport{StartedRevision: saved.Serving.StartedRevision,
			Original: assignmentStartedRuntime(
				saved.Serving.Original,
			), Candidate: assignmentFencedRuntime(saved.Serving.Candidate),
			StableAlias: saved.Serving.StableAlias, NetworkName: saved.Serving.NetworkName, ServerVersion: saved.Serving.ServerVersion,
			PostmasterStartedAt: saved.Serving.PostmasterStartedAt, Primary: saved.Serving.Primary,
			CheckedAt: saved.Serving.CheckedAt, ObservedAt: saved.Serving.ObservedAt}
	}
	return executionplan.EncodePostgresRollbackAssignment(loaded.Attempt, executionplan.PostgresRollbackAssignment{
		ReadRevision: loaded.ReadRevision, StateRevision: loaded.StateRevision, CheckpointRevision: loaded.CheckpointRevision,
		ForwardPlan: loaded.ForwardPlan, ForwardProgress: loaded.ForwardProgress, Plan: loaded.Plan, Progress: loaded.Progress,
		OriginalRuntime: loaded.OriginalRuntime, OriginalReplication: loaded.OriginalReplication,
		OriginalReplicationFence:   loaded.OriginalReplicationFence,
		OriginalReplicationCleanup: loaded.OriginalReplicationCleanup,
		OriginalFence: assignmentFencedRuntime(
			loaded.OriginalFence,
		), Serving: loaded.Serving, Stages: stages,
	})
}

func validatePostgresRollbackAssignment(assignment *agentpb.BackingChangeAssignment, view workqueue.ResumeView) error {
	wanted := view.Attempt.Attempt
	attempt, saved, err := executionplan.OpenPostgresRollbackAssignment(assignment, wanted.Executor)
	if err != nil || !workexecution.SameAssignment(attempt, wanted) ||
		saved.ForwardPlan.Service != view.Work.Item.Item.TargetID ||
		saved.ReadRevision != view.Work.ReadRevision ||
		saved.CheckpointRevision != view.Checkpoint.Revision ||
		(wanted.StartedAt == nil && (saved.Progress.Pending != nil || len(saved.Progress.Receipts) != 0)) {
		return errs.New(
			errs.KindStateConflict,
			"PostgreSQL rollback delivery differs from its saved attempt and checkpoint",
		)
	}
	return nil
}

func assignmentFencedRuntime(observed backingchange.PostgresFencePresent) executionplan.PostgresRollbackFencedRuntime {
	return executionplan.PostgresRollbackFencedRuntime{ContainerID: observed.ContainerID, StartedAt: observed.StartedAt,
		FinishedAt: observed.FinishedAt, Storage: observed.Storage}
}

func assignmentStartedRuntime(
	original backingchange.PostgresRollbackStartedRuntime,
) executionplan.PostgresRollbackStartedRuntime {
	return executionplan.PostgresRollbackStartedRuntime{
		ContainerID:    original.ContainerID,
		LocalImageID:   original.LocalImageID,
		ArtifactSHA256: original.ArtifactSHA256,
		NetworkID:      original.NetworkID,
		EndpointID:     original.EndpointID,
		Address:        original.Address,
		StartedAt:      original.StartedAt,
		Storage:        original.Storage,
	}
}

func assignmentOriginalObservation(
	request backingchange.PostgresRollbackOriginalRequest,
) executionplan.PostgresRollbackOriginalReport {
	return executionplan.PostgresRollbackOriginalReport{
		FenceRevision:          request.FenceRevision,
		Original:               assignmentFencedRuntime(request.Original),
		Candidate:              assignmentFencedRuntime(request.Candidate),
		OriginalImageID:        request.OriginalImageID,
		OriginalArtifactSHA256: request.OriginalArtifactSHA256,
		ObservedAt:             request.ObservedAt,
	}
}
