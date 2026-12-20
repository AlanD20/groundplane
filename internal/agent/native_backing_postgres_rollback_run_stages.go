package agent

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/agent/backupruntime"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
)

func (exchange *nativeExchange) runDirectPostgresRollbackFence(ctx context.Context, attempt workexecution.Attempt,
	saved executionplan.PostgresRollbackAssignment, volumeRoot string, taskRunner runner.Runner,
) (executionplan.PostgresRollbackAssignment, error) {
	var zero executionplan.PostgresRollbackAssignment
	material, err := exchange.RequestPostgresRollbackInspectionMaterial(
		ctx,
		attempt,
		saved.ForwardPlan,
		saved.OriginalRuntime,
		0,
		false,
		saved.OriginalReplication,
	)
	if err != nil {
		return zero, err
	}
	defer material.Clear()
	input := directPostgresRollbackInspectionInput(saved, volumeRoot, material)
	preflight, err := observeDirectPostgresRollbackPreflight(ctx, saved, input, taskRunner)
	if err != nil {
		return zero, err
	}
	grant, err := exchange.RequestPostgresRollbackFenceGrant(ctx, attempt, saved.Plan, saved.Progress, preflight)
	if err != nil {
		return zero, err
	}
	if saved.Stages.FenceGrantRevision != 0 &&
		(!grant.ReplayOnly || grant.GrantRevision != saved.Stages.FenceGrantRevision) ||
		saved.Stages.FenceGrantRevision == 0 && (grant.ReplayOnly || grant.GrantRevision <= saved.ReadRevision) {
		return zero, invalidNativePostgresRollback()
	}
	observed, err := backupruntime.FenceDirectPostgresRollback(
		ctx,
		input,
		grant,
		exchange.AdmitPostgresRollbackFenceAction,
	)
	material.Clear()
	if err != nil {
		return zero, err
	}
	fence, err := nativePostgresRollbackFenceReport(observed)
	if err != nil || fence.Original != saved.OriginalFence {
		return zero, invalidNativePostgresRollback()
	}
	proof, revision, recordedAt, err := exchange.ReportPostgresRollbackFence(ctx, attempt, observed)
	if err != nil {
		return zero, err
	}
	saved.Progress, err = acceptDirectPostgresRollbackProof(
		grant.Cutover,
		saved.Plan,
		backingchange.FenceCurrent,
		proof,
	)
	if err != nil {
		return zero, err
	}
	saved.Stages.Fence, saved.Stages.FenceRevision, saved.Stages.FenceRecordedAt = &fence, revision, recordedAt
	return saved, nil
}

func observeDirectPostgresRollbackPreflight(ctx context.Context, saved executionplan.PostgresRollbackAssignment,
	input composehelper.PostgresRollbackInspectionInput, taskRunner runner.Runner,
) (executionplan.PostgresRollbackPreflight, error) {
	if saved.Stages.Preflight != nil {
		return *saved.Stages.Preflight, nil
	}
	observed, err := composehelper.InspectDirectPostgresRollback(ctx, taskRunner, input)
	if err != nil {
		return executionplan.PostgresRollbackPreflight{}, err
	}
	original, err := nativePostgresRollbackFenced(
		observed.Original,
		backingchange.PostgresStorageIdentity(observed.OriginalData),
	)
	if err != nil || original != saved.OriginalFence || observed.Serving != saved.Serving.Candidate {
		return executionplan.PostgresRollbackPreflight{}, invalidNativePostgresRollback()
	}
	return executionplan.PostgresRollbackPreflight{
		Original:   original,
		Serving:    observed.Serving,
		ObservedAt: time.Now().UTC(),
	}, nil
}

func (exchange *nativeExchange) verifyDirectPostgresRollbackOriginal(ctx context.Context, attempt workexecution.Attempt,
	saved executionplan.PostgresRollbackAssignment, volumeRoot string, taskRunner runner.Runner,
) (DirectPostgresRollbackVerified, error) {
	var zero DirectPostgresRollbackVerified
	fence, fenceRevision := saved.Stages.Fence, saved.Stages.FenceRevision
	material, err := exchange.RequestPostgresRollbackInspectionMaterial(
		ctx,
		attempt,
		saved.ForwardPlan,
		saved.OriginalRuntime,
		fenceRevision,
		false,
		saved.OriginalReplication,
	)
	if err != nil {
		return zero, err
	}
	defer material.Clear()
	original, err := exchange.RequestPostgresRollbackInspectionMaterial(
		ctx,
		attempt,
		saved.ForwardPlan,
		saved.OriginalRuntime,
		fenceRevision,
		true,
		saved.OriginalReplication,
	)
	if err != nil {
		return zero, err
	}
	defer original.Clear()
	observation, err := backupruntime.VerifyDirectPostgresRollbackOriginal(
		ctx,
		taskRunner,
		directPostgresRollbackInspectionInput(saved, volumeRoot, material),
		original.OriginalArtifact,
		backupruntime.PostgresRollbackOriginalAuthority{
			Attempt:          attempt,
			Cutover:          saved.Progress,
			FenceRevision:    fenceRevision,
			FenceCommittedAt: saved.Stages.FenceRecordedAt,
			Fenced: composehelper.PostgresRollbackFencedPair{
				Original:      nativeRollbackExited(fence.Original),
				OriginalData:  fence.Original.Storage,
				Candidate:     nativeRollbackExited(fence.Candidate),
				CandidateData: fence.Candidate.Storage,
			},
		},
	)
	original.Clear()
	material.Clear()
	if err != nil {
		return zero, err
	}
	report := executionplan.PostgresRollbackOriginalReport{FenceRevision: observation.FenceRevision,
		Original: fence.Original, Candidate: fence.Candidate, ObservedAt: observation.ObservedAt,
		OriginalImageID: observation.OriginalImageID, OriginalArtifactSHA256: observation.OriginalArtifactSHA256}
	proof, revision, err := exchange.ReportPostgresRollbackOriginal(ctx, attempt, report)
	if err != nil {
		return zero, err
	}
	saved.Progress, err = acceptDirectPostgresRollbackProof(
		saved.Progress,
		saved.Plan,
		backingchange.VerifyOriginal,
		proof,
	)
	if err != nil {
		return zero, err
	}
	saved.Stages.VerifiedOriginal, saved.Stages.VerifyRevision = &report, revision
	return directPostgresRollbackVerified(attempt, saved), nil
}

func nativeRollbackExited(accepted executionplan.PostgresRollbackFencedRuntime) backingfence.Observation {
	return backingfence.Observation{ContainerID: accepted.ContainerID, StartedAt: accepted.StartedAt,
		FinishedAt: accepted.FinishedAt, Status: backingfence.Exited, RestartDisabled: true}
}
