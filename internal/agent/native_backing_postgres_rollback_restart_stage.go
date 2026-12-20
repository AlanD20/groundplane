package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
)

func needsDirectPostgresRollbackRestartPolicy(saved executionplan.PostgresRollbackAssignment) bool {
	policy := saved.OriginalRuntime.Target.RestartPolicy
	return policy.Name != "" && policy.Name != "no" && saved.Stages.RestartPolicyReceiptRevision == 0
}

func (exchange *nativeExchange) finishDirectPostgresRollbackHost(
	ctx context.Context,
	attempt workexecution.Attempt,
	saved executionplan.PostgresRollbackAssignment,
	verified executionplan.PostgresRollbackOriginalReport,
	started DirectPostgresRollbackStarted,
	serving DirectPostgresRollbackServing,
	volumeRoot string,
	taskRunner runner.Runner,
) error {
	progress, receipt := serving.Progress, serving.Receipt
	if ctx == nil || taskRunner == nil || attempt.Validate() != nil || attempt.Executor != exchange.identity ||
		attempt.Executor.HostID != saved.OriginalRuntime.HostID || attempt.Input != progress.Plan ||
		progress.Pending != nil || len(progress.Receipts) != 5 || progress.Validate(saved.Plan) != nil ||
		receipt.EndpointProof != progress.Receipts[3].Proof || receipt.ServingProof != progress.Receipts[4].Proof ||
		receipt.Revision <= started.ReceiptRevision || started.ReceiptRevision != serving.Observation.StartedRevision ||
		serving.Observation.Original != started.Observation.Original || serving.Observation.Candidate != started.Observation.Candidate ||
		!validNativeRollbackObservationTime(attempt, receipt.RecordedAt) {
		return invalidNativePostgresRollback()
	}
	pending := backingchange.RollbackCutover{
		Plan:     progress.Plan,
		Receipts: progress.Receipts[:2],
		Pending:  &progress.Receipts[2].Effect,
	}
	ctx, cancel := context.WithDeadline(ctx, attempt.Deadline)
	defer cancel()
	material, err := exchange.RequestPostgresRollbackInspectionMaterial(
		ctx,
		attempt,
		saved.ForwardPlan,
		saved.OriginalRuntime,
		verified.FenceRevision,
		false,
		saved.OriginalReplication,
	)
	if err != nil {
		return err
	}
	defer material.Clear()
	retire := func() error {
		return composehelper.RetireDirectPostgresRollbackCandidate(ctx,
			composehelper.DirectPostgresRollbackRetirementInput{
				Inspection: directPostgresRollbackInspectionInput(saved, volumeRoot, material),
				Attempt:    attempt, Progress: progress, Serving: serving.Observation, Receipt: receipt,
			})
	}
	if !needsDirectPostgresRollbackRestartPolicy(saved) {
		return retire()
	}
	original, err := exchange.RequestPostgresRollbackInspectionMaterial(
		ctx, attempt, saved.ForwardPlan, saved.OriginalRuntime, verified.FenceRevision, true, saved.OriginalReplication)
	if err != nil {
		return err
	}
	defer original.Clear()
	input := composehelper.PostgresRollbackEnableInput{
		Inspection: directPostgresRollbackInspectionInput(
			saved,
			volumeRoot,
			material,
		), AgentID: attempt.Executor.AgentID,
		OriginalApplied: original.OriginalArtifact, Pending: pending, Verified: postgresRollbackDockerVerified(verified),
	}
	authority := composehelper.PostgresRollbackRestartAuthority{
		StartGrant: started.Admission, Started: started.Observation, Serving: serving.Observation, Receipt: receipt,
	}
	action := executionplan.PostgresRollbackRestartAction{
		ServingRevision: receipt.Revision,
		Policy:          saved.OriginalRuntime.Target.RestartPolicy,
		Original:        serving.Observation.Original,
		Candidate:       serving.Observation.Candidate,
	}
	readback, err := exchange.applyDirectPostgresRollbackRestartPolicy(
		ctx,
		attempt,
		taskRunner,
		input,
		authority,
		action,
		saved.Stages.RestartPolicyActionRevision,
	)
	original.Clear()
	if err != nil {
		return err
	}
	if _, err := exchange.reportPostgresRollbackRestart(ctx, attempt, action, readback); err != nil {
		return err
	}
	return retire()
}

func (exchange *nativeExchange) applyDirectPostgresRollbackRestartPolicy(
	ctx context.Context,
	attempt workexecution.Attempt,
	taskRunner runner.Runner,
	input composehelper.PostgresRollbackEnableInput,
	authority composehelper.PostgresRollbackRestartAuthority,
	action executionplan.PostgresRollbackRestartAction,
	actionRevision int64,
) (composehelper.PostgresRollbackRestartReadback, error) {
	var zero composehelper.PostgresRollbackRestartReadback
	if actionRevision != 0 {
		grant, err := exchange.requestPostgresRollbackRestart(ctx, attempt, action)
		if err != nil {
			return zero, err
		}
		if !grant.Replay || grant.Revision != actionRevision {
			return zero, invalidNativePostgresRollback()
		}
		return composehelper.ReconcileDirectPostgresRollbackRestartPolicy(ctx, taskRunner, input, authority, grant)
	}
	return composehelper.RestoreDirectPostgresRollbackRestartPolicy(
		ctx,
		taskRunner,
		input,
		authority,
		func(ctx context.Context, readback composehelper.PostgresRollbackRestartObservation, policy backingchange.RestartPolicy,
		) (composehelper.PostgresRollbackRestartGrant, error) {
			disabled := backingchange.RestartPolicy{Name: "no"}
			if action.Policy != policy || readback.Policy != disabled || readback.Original != action.Original ||
				readback.Candidate != action.Candidate || !validNativeRollbackObservationTime(attempt, readback.ObservedAt) {
				return composehelper.PostgresRollbackRestartGrant{}, invalidNativePostgresRollback()
			}
			grant, err := exchange.requestPostgresRollbackRestart(ctx, attempt, action)
			if err == nil && grant.Replay {
				return composehelper.PostgresRollbackRestartGrant{}, invalidNativePostgresRollback()
			}
			return grant, err
		},
	)
}
