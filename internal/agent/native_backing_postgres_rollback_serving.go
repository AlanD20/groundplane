package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/agent/backupruntime"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const postgresRollbackServingKind = "backing_change_postgres_rollback_serving"

type DirectPostgresRollbackServing struct {
	Progress    backingchange.RollbackCutover
	Observation executionplan.PostgresRollbackServingReport
	Receipt     executionplan.PostgresRollbackServingReceipt
}

func (exchange *nativeExchange) ReportPostgresRollbackOriginalServing(
	ctx context.Context,
	attempt workexecution.Attempt,
	observation executionplan.PostgresRollbackServingReport,
) (executionplan.PostgresRollbackServingReceipt, error) {
	var zero executionplan.PostgresRollbackServingReceipt
	if !validNativeRollbackObservationTime(attempt, observation.CheckedAt) ||
		!validNativeRollbackObservationTime(attempt, observation.ObservedAt) {
		return zero, invalidNativePostgresRollback()
	}
	request, err := executionplan.EncodePostgresRollbackServingReport(attempt, observation)
	if err != nil {
		return zero, err
	}
	response, err := exchange.requestPostgresRollback(ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangePostgresRollbackServingReport{
			BackingChangePostgresRollbackServingReport: request,
		}},
		request.GetAttempt(), postgresRollbackServingKind, observation.StartedRevision, request)
	if err != nil {
		return zero, err
	}
	return executionplan.OpenPostgresRollbackServingAck(response.GetBackingChangePostgresRollbackServingAck(), request)
}

// RunDirectPostgresRollbackToServingOriginal verifies the committed restarted
// original and retires the assignment's exact temporary replication artifacts
// before publishing the endpoint and serving receipts together.
func (exchange *nativeExchange) RunDirectPostgresRollbackToServingOriginal(
	ctx context.Context,
	saved executionplan.PostgresRollbackAssignment,
	verified DirectPostgresRollbackVerified,
	started DirectPostgresRollbackStarted,
	volumeRoot string,
	taskRunner runner.Runner,
) (DirectPostgresRollbackServing, error) {
	var zero DirectPostgresRollbackServing
	attempt, progress, observed := verified.Attempt, started.Progress, started.Observation
	admission := started.Admission
	if ctx == nil || taskRunner == nil || attempt.Validate() != nil || attempt.Direction != workexecution.Forward ||
		attempt.Executor != exchange.identity || attempt.Executor.HostID != saved.OriginalRuntime.HostID || attempt.Input != progress.Plan ||
		saved.Plan.Mode != backingchange.Direct || progress.Validate(saved.Plan) != nil || progress.Pending != nil || len(progress.Receipts) != 3 ||
		progress.Receipts[2].Effect.Step != backingchange.EnableOriginal || admission.Effect != progress.Receipts[2].Effect ||
		verified.VerifyRevision <= verified.Observation.FenceRevision || admission.Revision <= verified.VerifyRevision ||
		started.ReceiptRevision <= admission.Revision || observed.GrantRevision != admission.Revision ||
		!validNativeRollbackObservationTime(attempt, observed.ObservedAt) ||
		observed.Candidate != verified.Observation.Candidate || observed.Original.LocalImageID != verified.Observation.OriginalImageID ||
		observed.Original.ArtifactSHA256 != verified.Observation.OriginalArtifactSHA256 ||
		observed.Original.Storage != verified.Observation.Original.Storage || observed.Original.ContainerID != verified.Observation.Original.ContainerID {
		return zero, invalidNativePostgresRollback()
	}
	ctx, cancel := context.WithDeadline(ctx, attempt.Deadline)
	defer cancel()
	material, err := exchange.RequestPostgresRollbackInspectionMaterial(
		ctx,
		attempt,
		saved.ForwardPlan,
		saved.OriginalRuntime,
		verified.Observation.FenceRevision,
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
		verified.Observation.FenceRevision,
		true,
		saved.OriginalReplication,
	)
	if err != nil {
		return zero, err
	}
	defer original.Clear()
	input := composehelper.PostgresRollbackEnableInput{
		Inspection: directPostgresRollbackInspectionInput(
			saved,
			volumeRoot,
			material,
		), OriginalApplied: original.OriginalArtifact,
		Verified: postgresRollbackDockerVerified(verified.Observation),
	}
	proof, err := backupruntime.VerifyDirectPostgresRollbackOriginalServing(
		ctx,
		taskRunner,
		input,
		backupruntime.PostgresRollbackServingAuthority{
			Attempt: attempt, Progress: progress, Started: observed, StartedRevision: started.ReceiptRevision,
			EnableAdmittedAt: admission.AdmittedAt, ReplicationCleanup: saved.OriginalReplicationCleanup,
		},
	)
	if err != nil {
		return zero, err
	}
	report := executionplan.PostgresRollbackServingReport{
		StartedRevision: proof.StartedRevision, Original: proof.Original, Candidate: proof.Candidate,
		StableAlias: proof.StableAlias, NetworkName: proof.NetworkName, ServerVersion: proof.ServerVersion,
		PostmasterStartedAt: proof.PostmasterStartedAt, Primary: proof.Primary, CheckedAt: proof.CheckedAt, ObservedAt: proof.ObservedAt,
	}
	receipt, err := exchange.ReportPostgresRollbackOriginalServing(ctx, attempt, report)
	if err != nil {
		return zero, err
	}
	progress, err = acceptDirectPostgresRollbackProof(
		progress,
		saved.Plan,
		backingchange.SwitchToOriginal,
		receipt.EndpointProof,
	)
	if err != nil {
		return zero, err
	}
	progress, err = acceptDirectPostgresRollbackProof(
		progress,
		saved.Plan,
		backingchange.VerifyOriginalServing,
		receipt.ServingProof,
	)
	if err != nil {
		return zero, err
	}
	return DirectPostgresRollbackServing{Progress: progress, Receipt: receipt, Observation: report}, nil
}
