package agent

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
)

type DirectPostgresRollbackStarted struct {
	Progress        backingchange.RollbackCutover
	ReceiptRevision int64
	Observation     executionplan.PostgresRollbackStartedReport
	Admission       composehelper.PostgresRollbackEnableGrant
}

// RunDirectPostgresRollbackToStartedOriginal advances the verified original
// using the authenticated assignment and its exact original artifact. The
// caller keeps the local execution claim and uses the same snapshot opened for
// the previous phase. A completed receipt on reconnect requires no new host
// effect or report.
func (exchange *nativeExchange) RunDirectPostgresRollbackToStartedOriginal(
	ctx context.Context,
	saved executionplan.PostgresRollbackAssignment,
	verified DirectPostgresRollbackVerified,
	volumeRoot string,
	taskRunner runner.Runner,
) (DirectPostgresRollbackStarted, error) {
	var zero DirectPostgresRollbackStarted
	attempt, progress, observation := verified.Attempt, verified.Progress, verified.Observation
	if ctx == nil || taskRunner == nil || attempt.Validate() != nil || attempt.Direction != workexecution.Forward ||
		attempt.Executor != exchange.identity || attempt.Executor.HostID != saved.OriginalRuntime.HostID || attempt.Input != progress.Plan ||
		!validNativeRollbackObservationTime(
			attempt,
			observation.ObservedAt,
		) || verified.VerifyRevision <= observation.FenceRevision ||
		observation.FenceRevision <= 0 || observation.Original != saved.OriginalFence ||
		observation.OriginalImageID != saved.OriginalRuntime.Target.ImageID ||
		observation.OriginalArtifactSHA256 != saved.OriginalRuntime.AppliedArtifactSHA256 ||
		!observation.Original.Storage.Valid() || !observation.Candidate.Storage.Valid() || progress.Validate(saved.Plan) != nil ||
		saved.Plan.ValidateForward(
			saved.ForwardPlan,
			saved.ForwardProgress,
		) != nil || len(saved.ForwardProgress.Receipts) != 6 {
		return zero, invalidNativePostgresRollback()
	}
	stages := saved.Stages
	if stages.Started != nil && len(progress.Receipts) == 3 && progress.Pending == nil &&
		progress.Receipts[2].Effect.Step == backingchange.EnableOriginal && stages.StartedRevision > stages.EnableRevision &&
		stages.Started.GrantRevision == stages.EnableRevision && stages.EnableRecordedAt.Before(stages.Started.Original.StartedAt) {
		return DirectPostgresRollbackStarted{
			Progress:        progress,
			ReceiptRevision: stages.StartedRevision,
			Observation:     *stages.Started,
			Admission: composehelper.PostgresRollbackEnableGrant{
				Effect:     progress.Receipts[2].Effect,
				Revision:   stages.EnableRevision,
				AdmittedAt: stages.EnableRecordedAt,
				Replay:     true,
			},
		}, nil
	}
	if stages.Started != nil || len(progress.Receipts) != 2 {
		return zero, invalidNativePostgresRollback()
	}
	ctx, cancel := context.WithDeadline(ctx, attempt.Deadline)
	defer cancel()
	material, err := exchange.RequestPostgresRollbackInspectionMaterial(
		ctx,
		attempt,
		saved.ForwardPlan,
		saved.OriginalRuntime,
		observation.FenceRevision,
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
		observation.FenceRevision,
		true,
		saved.OriginalReplication,
	)
	if err != nil {
		return zero, err
	}
	defer original.Clear()
	return exchange.enableDirectPostgresRollbackOriginal(
		ctx,
		taskRunner,
		directPostgresRollbackInspectionInput(saved, volumeRoot, material),
		original.OriginalArtifact,
		verified,
		stages,
	)
}

func (exchange *nativeExchange) enableDirectPostgresRollbackOriginal(
	ctx context.Context,
	taskRunner runner.Runner,
	inspection composehelper.PostgresRollbackInspectionInput,
	originalApplied []byte,
	stage DirectPostgresRollbackVerified,
	stages executionplan.PostgresRollbackAssignmentStages,
) (DirectPostgresRollbackStarted, error) {
	var zero DirectPostgresRollbackStarted
	attempt, progress, verifyRevision, verified := stage.Attempt, stage.Progress, stage.VerifyRevision, stage.Observation
	pending := progress
	if progress.Pending == nil {
		var err error
		pending, err = progress.Begin(inspection.Rollback)
		if err != nil {
			return zero, err
		}
	}
	input := composehelper.PostgresRollbackEnableInput{
		Inspection: inspection, AgentID: attempt.Executor.AgentID, OriginalApplied: originalApplied,
		Pending: pending, Verified: postgresRollbackDockerVerified(verified),
	}
	request := func(ctx context.Context, observed executionplan.PostgresRollbackOriginalReport) (composehelper.PostgresRollbackEnableGrant, error) {
		return exchange.RequestPostgresRollbackEnableOriginal(ctx, attempt, *pending.Pending,
			executionplan.PostgresRollbackEnableRequest{VerifyRevision: verifyRevision, Observation: observed})
	}
	var proof composehelper.PostgresRollbackOriginalStart
	var admission composehelper.PostgresRollbackEnableGrant
	var err error
	if progress.Pending != nil {
		observed, validationErr := postgresRollbackResumeEnableObservation(stages, verifyRevision, verified)
		if validationErr != nil {
			return zero, validationErr
		}
		admission, err = request(ctx, observed)
		if err != nil {
			return zero, err
		}
		if !admission.Replay || admission.Revision != stages.EnableRevision ||
			!admission.AdmittedAt.Equal(stages.EnableRecordedAt) {
			return zero, invalidNativePostgresRollback()
		}
		proof, err = composehelper.ReconcileDirectPostgresRollbackOriginal(ctx, taskRunner, input, admission)
	} else {
		proof, err = composehelper.EnableDirectPostgresRollbackOriginal(ctx, taskRunner, input,
			func(ctx context.Context, _ composehelper.PostgresRollbackOriginalReadback) (composehelper.PostgresRollbackEnableGrant, error) {
				observed := verified
				observed.ObservedAt = time.Now().UTC()
				admission, err = request(ctx, observed)
				return admission, err
			})
	}
	if err != nil {
		return zero, err
	}
	report, err := postgresRollbackStartedReport(proof, verified, admission, inspection)
	if err != nil {
		return zero, err
	}
	receipt, revision, err := exchange.ReportPostgresRollbackOriginalStarted(ctx, attempt, report)
	if err != nil {
		return zero, err
	}
	progress, err = acceptDirectPostgresRollbackProof(
		pending,
		inspection.Rollback,
		backingchange.EnableOriginal,
		receipt,
	)
	if err != nil {
		return zero, err
	}
	return DirectPostgresRollbackStarted{
		Progress:        progress,
		ReceiptRevision: revision,
		Observation:     report,
		Admission:       admission,
	}, nil
}

func postgresRollbackResumeEnableObservation(
	stages executionplan.PostgresRollbackAssignmentStages,
	verifyRevision int64,
	verified executionplan.PostgresRollbackOriginalReport,
) (executionplan.PostgresRollbackOriginalReport, error) {
	enable := stages.EnableOriginal
	if enable == nil || stages.VerifyRevision != verifyRevision || enable.VerifyRevision != verifyRevision ||
		stages.EnableRevision <= verifyRevision || stages.VerifiedOriginal == nil || *stages.VerifiedOriginal != verified ||
		enable.Observation.ObservedAt.Before(verified.ObservedAt) ||
		stages.EnableRecordedAt.Before(enable.Observation.ObservedAt) {
		return executionplan.PostgresRollbackOriginalReport{}, invalidNativePostgresRollback()
	}
	verified.ObservedAt = enable.Observation.ObservedAt
	if verified != enable.Observation {
		return executionplan.PostgresRollbackOriginalReport{}, invalidNativePostgresRollback()
	}
	return enable.Observation, nil
}

func postgresRollbackDockerVerified(
	verified executionplan.PostgresRollbackOriginalReport,
) composehelper.PostgresRollbackOriginalReadback {
	return composehelper.PostgresRollbackOriginalReadback{
		PostgresRollbackFencedPair: composehelper.PostgresRollbackFencedPair{
			Original: nativeRollbackExited(verified.Original), OriginalData: verified.Original.Storage,
			Candidate: nativeRollbackExited(verified.Candidate), CandidateData: verified.Candidate.Storage,
		},
		OriginalImageID:        verified.OriginalImageID,
		OriginalArtifactSHA256: verified.OriginalArtifactSHA256,
	}
}

func postgresRollbackStartedReport(
	proof composehelper.PostgresRollbackOriginalStart,
	verified executionplan.PostgresRollbackOriginalReport,
	admission composehelper.PostgresRollbackEnableGrant,
	inspection composehelper.PostgresRollbackInspectionInput,
) (executionplan.PostgresRollbackStartedReport, error) {
	candidate, err := nativePostgresRollbackFenced(proof.Candidate, proof.CandidateData)
	serving := inspection.Serving.Observation.Candidate
	if err != nil || candidate != verified.Candidate || proof.Original != proof.Runtime.Observation ||
		proof.Original.ContainerID != verified.Original.ContainerID || proof.OriginalData != verified.Original.Storage ||
		proof.OriginalImageID != verified.OriginalImageID || proof.OriginalArtifactSHA256 != verified.OriginalArtifactSHA256 ||
		proof.Original.Status != backingfence.Running || !proof.Original.RestartDisabled ||
		proof.GrantRevision != admission.Revision || !proof.Original.StartedAt.After(admission.AdmittedAt) ||
		proof.ObservedAt.Before(proof.Original.StartedAt) || proof.Runtime.NetworkID != serving.NetworkID ||
		proof.Runtime.EndpointID == serving.EndpointID || !proof.Runtime.Address.Is4() {
		return executionplan.PostgresRollbackStartedReport{}, invalidNativePostgresRollback()
	}
	return executionplan.PostgresRollbackStartedReport{
		GrantRevision: proof.GrantRevision,
		Candidate:     candidate,
		ObservedAt:    proof.ObservedAt,
		Original: executionplan.PostgresRollbackStartedRuntime{ContainerID: proof.Original.ContainerID,
			LocalImageID: proof.OriginalImageID, ArtifactSHA256: proof.OriginalArtifactSHA256, Storage: proof.OriginalData,
			NetworkID: proof.Runtime.NetworkID, EndpointID: proof.Runtime.EndpointID, Address: proof.Runtime.Address.String(),
			StartedAt: proof.Original.StartedAt},
	}, nil
}
