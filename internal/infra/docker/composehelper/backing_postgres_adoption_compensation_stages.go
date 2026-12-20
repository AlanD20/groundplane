package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type adoptionCompensationState struct {
	id        string
	startedAt time.Time
	absent    bool
	stopped   bool
	disabled  bool
	restored  bool
}

func (resume *adoptionCompensation) runStage(ctx context.Context, step adoptionCompensationStage,
	previous int64, evidence workexecution.Input, retained *executionplan.ManagedPostgresAdoptionCompensationGrant,
	admit AdmitManagedPostgresAdoptionCompensation,
) (executionplan.ManagedPostgresAdoptionCompensationReport, error) {
	var zero executionplan.ManagedPostgresAdoptionCompensationReport
	attempt := resume.input.Attempt
	action := executionplan.ManagedPostgresAdoptionCompensationAction{
		AttemptID: attempt.ID, ForwardAttemptID: resume.input.Runtime.Custody.Attempt.ID,
		WorkInput: attempt.Input, Approved: resume.input.Runtime.Custody.Approved,
		BoundaryRevision: resume.input.BoundaryRevision, BoundaryEvidence: resume.input.BoundaryEvidence,
		PreviousRevision: previous, PreviousEvidence: evidence, Action: step, Target: resume.compensationTarget(step),
	}
	var grant executionplan.ManagedPostgresAdoptionCompensationGrant
	if retained != nil {
		action, grant = retained.Action, *retained
		grant.Fresh = false
	} else {
		state, err := resume.readStage(ctx, step)
		if err != nil {
			return zero, err
		}
		action.ObjectID, action.StartedAt = state.id, state.startedAt
		if err := resume.input.ConfirmClaim(ctx, attempt); err != nil {
			return zero, err
		}
		grant, err = admit(ctx, action)
		if err != nil {
			return zero, err
		}
	}
	now := time.Now().UTC()
	inherited := retained != nil && action.AttemptID != attempt.ID
	if !resume.matchesCompensationAction(action, step, previous, evidence) || grant.Action != action ||
		grant.Revision <= previous || grant.AdmittedAt.After(now) ||
		(!inherited && (action.AttemptID != attempt.ID || grant.AdmittedAt.Before(*attempt.StartedAt))) ||
		(inherited && (grant.Fresh || grant.ExpiresAt.After(*attempt.StartedAt))) ||
		!grant.AdmittedAt.Before(grant.ExpiresAt) || grant.ExpiresAt.Sub(grant.AdmittedAt) > 2*time.Minute ||
		grant.ExpiresAt.After(attempt.Deadline) ||
		(grant.Fresh && (grant.Saved != nil || !now.Before(grant.ExpiresAt))) ||
		(!grant.Fresh && grant.Saved == nil && now.Before(grant.ExpiresAt)) {
		return zero, invalidManagedPostgresAdoptionCustody()
	}
	var effectErr error
	if grant.Fresh {
		dispatch, cancel := context.WithDeadline(ctx, grant.ExpiresAt)
		defer cancel()
		state, err := resume.readStage(dispatch, step)
		if err != nil || state.id != action.ObjectID || !state.startedAt.Equal(action.StartedAt) {
			return zero, errs.WrapJoined(errs.KindStateConflict, invalidManagedPostgresAdoptionCustody(), err)
		}
		if !state.settled(step) {
			if err := resume.input.ConfirmClaim(dispatch, attempt); err != nil {
				return zero, err
			}
			if err := dispatch.Err(); err != nil {
				return zero, err
			}
			effectErr = resume.mutateStage(dispatch, step, state)
			if effectErr != nil && (step == executionplan.ManagedPostgresAdoptionDisablePrimaryRestart ||
				step == executionplan.ManagedPostgresAdoptionDisableProxyRestart ||
				step == executionplan.ManagedPostgresAdoptionRestoreIncumbentPolicy) {
				return zero, effectErr
			}
		}
	}
	report, err := resume.observeStage(ctx, grant)
	if err != nil {
		return zero, errs.WrapJoined(errs.KindStateConflict, err, effectErr)
	}
	if saved := grant.Saved; saved != nil {
		liveAt := report.ObservedAt
		report.ObservedAt = saved.ObservedAt
		if report != *saved || saved.ObservedAt.Before(grant.AdmittedAt) || saved.ObservedAt.After(liveAt) {
			return zero, invalidManagedPostgresAdoptionCustody()
		}
	}
	if step == executionplan.ManagedPostgresAdoptionStartIncumbent {
		resume.incumbentBoot, resume.incumbentStartGrant = report.StartedAt, grant
	}
	return report, nil
}

func (state adoptionCompensationState) settled(stage adoptionCompensationStage) bool {
	switch stage {
	case executionplan.ManagedPostgresAdoptionDisableProxyRestart,
		executionplan.ManagedPostgresAdoptionDisablePrimaryRestart:
		return state.absent || state.disabled
	case executionplan.ManagedPostgresAdoptionStopProxy, executionplan.ManagedPostgresAdoptionStopPrimary:
		return state.absent || state.stopped && state.disabled
	case executionplan.ManagedPostgresAdoptionStartIncumbent:
		return !state.absent && !state.stopped
	case executionplan.ManagedPostgresAdoptionRestoreIncumbentPolicy:
		return state.restored
	default:
		return state.absent
	}
}

func validAdoptionCompensationReport(report executionplan.ManagedPostgresAdoptionCompensationReport) bool {
	return !report.ObservedAt.IsZero() &&
		(report.ObjectID == report.Action.ObjectID || report.Absent && report.ObjectID == "") &&
		(report.Action.Action == executionplan.ManagedPostgresAdoptionStartIncumbent ||
			report.StartedAt.Equal(report.Action.StartedAt) || report.Absent) &&
		(adoptionCompensationState{absent: report.Absent, stopped: report.Stopped, disabled: report.RestartDisabled,
			restored: report.Action.Action == executionplan.ManagedPostgresAdoptionRestoreIncumbentPolicy &&
				!report.Absent && !report.Stopped && !report.StartedAt.IsZero()}).settled(report.Action.Action)
}

func (resume *adoptionCompensation) mutateStage(
	ctx context.Context,
	step adoptionCompensationStage,
	state adoptionCompensationState,
) error {
	var args []string
	switch step {
	case executionplan.ManagedPostgresAdoptionDisablePrimaryRestart,
		executionplan.ManagedPostgresAdoptionDisableProxyRestart:
		args = []string{"container", "update", "--restart=no", state.id}
	case executionplan.ManagedPostgresAdoptionStopPrimary, executionplan.ManagedPostgresAdoptionStopProxy:
		if !state.disabled {
			return invalidManagedPostgresAdoptionCustody()
		}
		signal := "SIGTERM"
		if step == executionplan.ManagedPostgresAdoptionStopPrimary {
			signal = "SIGINT"
		}
		args = []string{"container", "kill", "--signal=" + signal, state.id}
	case executionplan.ManagedPostgresAdoptionRemovePrimary, executionplan.ManagedPostgresAdoptionRemoveProxy:
		if !state.disabled || !state.stopped {
			return invalidManagedPostgresAdoptionCustody()
		}
		args = []string{"container", "rm", "--", state.id}
	case executionplan.ManagedPostgresAdoptionRemoveUpstream:
		args = []string{"network", "rm", "--", state.id}
	case executionplan.ManagedPostgresAdoptionRemoveSocket:
		args = []string{"volume", "rm", "--", state.id}
	case executionplan.ManagedPostgresAdoptionStartIncumbent:
		if err := resume.confirmIncumbentCanStart(ctx); err != nil {
			return err
		}
		return startPostgresRollbackContainer(ctx, resume.runtime.agentCommands, state.id)
	case executionplan.ManagedPostgresAdoptionRestoreIncumbentPolicy:
		if !state.disabled || state.stopped {
			return invalidManagedPostgresAdoptionCustody()
		}
		policy := resume.runtime.incumbent.prior.Target.RestartPolicy
		if policy == (backingchange.RestartPolicy{Name: "no"}) {
			return invalidManagedPostgresAdoptionCustody()
		}
		return updatePostgresRollbackRestartPolicy(ctx, resume.runtime.agentCommands, state.id, policy)
	default:
		return invalidManagedPostgresAdoptionCustody()
	}
	result, err := runEntryCommand(ctx, resume.commands, runner.RunCmdOpts{Name: DockerExecutable, Args: args})
	clear(result.Stdout)
	return err
}
