package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type ManagedPostgresAdoptionRuntimeInput struct {
	Custody           ManagedPostgresAdoptionCustodyInput
	FenceReport       executionplan.ManagedPostgresAdoptionFenceReport
	FenceEvidence     workexecution.Input
	FenceRevision     int64
	PrimaryArtifact   []byte
	ProxyArtifact     []byte
	PrimaryReference  workexecution.Input
	ProxyReference    workexecution.Input
	OwnerHeadRevision int64
	ConfirmClaim      func(context.Context, workexecution.Attempt) error
}

type ManagedPostgresAdoptionRuntimeObservation struct {
	Topology        backingchange.ManagedPostgresTopology
	Primary         postgres16protocol.RecoveryCatalogPrimary
	StableAlias     string
	EnvoyReadback   []byte
	RuntimeRevision int64
	RuntimeEvidence workexecution.Input
}

type AdmitManagedPostgresAdoptionRuntime func(context.Context, executionplan.ManagedPostgresAdoptionRuntimeAction) (
	executionplan.ManagedPostgresAdoptionRuntimeGrant, error,
)

type RecordManagedPostgresAdoptionRuntime func(context.Context, executionplan.ManagedPostgresAdoptionRuntimeReport) (
	workexecution.Input, int64, error,
)

// ConfirmManagedPostgresAdoptionRuntimeReady checks the two exact local
// images, sealed Compose material and resource vacancy before fencing.
func ConfirmManagedPostgresAdoptionRuntimeReady(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresAdoptionRuntimeInput,
) error {
	if ctx == nil || commands == nil {
		return invalidManagedPostgresAdoptionCustody()
	}
	local := postgresRollbackAgentRunner{Runner: commands}
	runtime, err := openAdoptionRuntime(ctx, local, input)
	if err != nil {
		return err
	}
	defer runtime.clear()
	if err := verifyDormantPostgresImage(ctx, local, runtime.primarySpec); err != nil {
		return err
	}
	if err := verifyDormantDatabaseImage(ctx, local, runtime.proxy.Services[0].GetImageReference(), runtime.incumbent.plan.ProxyImageID); err != nil {
		return err
	}
	for _, step := range []adoptionRuntimeStage{
		executionplan.ManagedPostgresAdoptionCreateUpstream,
		executionplan.ManagedPostgresAdoptionCreateSocket,
		executionplan.ManagedPostgresAdoptionCreatePrimary,
		executionplan.ManagedPostgresAdoptionCreateProxy,
	} {
		id, _, err := runtime.readStage(
			ctx,
			local,
			step,
			executionplan.ManagedPostgresAdoptionRuntimeGrant{Fresh: true},
		)
		if err != nil || id != "" {
			return errs.WrapJoined(errs.KindStateConflict, invalidManagedPostgresAdoptionCustody(), err)
		}
	}
	return ctx.Err()
}

// ApplyManagedPostgresAdoptionRuntime keeps the incumbent stopped and
// reuses its exact PGDATA. Every mutation has separate native authority.
func ApplyManagedPostgresAdoptionRuntime(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresAdoptionRuntimeInput,
	admit AdmitManagedPostgresAdoptionRuntime,
	record RecordManagedPostgresAdoptionRuntime,
) (result ManagedPostgresAdoptionRuntimeObservation, resultErr error) {
	var zero ManagedPostgresAdoptionRuntimeObservation
	if ctx == nil || commands == nil || admit == nil || record == nil || input.ConfirmClaim == nil {
		return zero, invalidManagedPostgresAdoptionCustody()
	}
	local := postgresRollbackAgentRunner{Runner: commands}
	runtime, err := openAdoptionRuntime(ctx, local, input)
	if err != nil {
		return zero, err
	}
	defer runtime.clear()
	if err := runtime.validateFence(); err != nil {
		return zero, err
	}
	runtime.agentCommands = commands
	commands = local
	ctx, cancel := context.WithDeadline(ctx, input.Custody.Attempt.Deadline)
	defer cancel()
	executor, err := backingfence.New(input.Custody.VolumeRoot)
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := executor.Close(); err != nil {
			clear(result.EnvoyReadback)
			result = zero
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	evidence, revision := input.FenceEvidence, input.FenceRevision
	for _, step := range runtime.steps() {
		action := runtime.action(step, revision, evidence)
		grant, err := admit(ctx, action)
		if err != nil {
			return zero, err
		}
		report, err := runtime.runStage(ctx, commands, executor, step, action, grant)
		if err != nil {
			return zero, err
		}
		evidence, revision, err = record(ctx, report)
		if err != nil {
			return zero, err
		}
		if evidence.Validate() != nil || evidence.ID != input.Custody.Attempt.Input.ID ||
			evidence == action.PreviousEvidence ||
			revision <= grant.Revision {
			return zero, invalidManagedPostgresAdoptionCustody()
		}
		runtime.accept(report)
	}
	if err := input.ConfirmClaim(ctx, input.Custody.Attempt); err != nil {
		return zero, err
	}
	observed, err := runtime.observeServing(ctx, commands, executor)
	if err != nil {
		return zero, err
	}
	observed.RuntimeRevision, observed.RuntimeEvidence = revision, evidence
	return observed, nil
}

func (runtime *adoptionRuntime) runStage(ctx context.Context, commands runner.Runner, executor *backingfence.Executor,
	step adoptionRuntimeStage, action executionplan.ManagedPostgresAdoptionRuntimeAction,
	grant executionplan.ManagedPostgresAdoptionRuntimeGrant,
) (executionplan.ManagedPostgresAdoptionRuntimeReport, error) {
	var zero executionplan.ManagedPostgresAdoptionRuntimeReport
	attempt := runtime.input.Custody.Attempt
	now := time.Now().UTC()
	if grant.Action != action || grant.Revision <= action.PreviousRevision ||
		grant.AdmittedAt.Location() != time.UTC || grant.ExpiresAt.Location() != time.UTC ||
		grant.AdmittedAt.Before(*attempt.StartedAt) || grant.AdmittedAt.After(now) ||
		!grant.AdmittedAt.Before(grant.ExpiresAt) || grant.ExpiresAt.Sub(grant.AdmittedAt) > 2*time.Minute ||
		grant.ExpiresAt.After(attempt.Deadline) ||
		grant.Fresh && (grant.Saved != nil || !now.Before(grant.ExpiresAt)) ||
		!grant.Fresh && grant.Saved == nil && now.Before(grant.ExpiresAt) {
		return zero, invalidManagedPostgresAdoptionCustody()
	}
	var effectErr error
	if grant.Fresh {
		dispatch, cancel := context.WithDeadline(ctx, grant.ExpiresAt)
		defer cancel()
		if err := runtime.confirmRetained(dispatch, commands, executor); err != nil {
			return zero, err
		}
		if err := runtime.confirmFreshStage(dispatch, commands, step); err != nil {
			return zero, err
		}
		if err := runtime.input.ConfirmClaim(dispatch, attempt); err != nil {
			return zero, err
		}
		if err := dispatch.Err(); err != nil {
			return zero, err
		}
		effectErr = runtime.mutateStage(dispatch, commands, step, grant)
		if effectErr != nil && (step == executionplan.ManagedPostgresAdoptionEnablePrimaryRestart ||
			step == executionplan.ManagedPostgresAdoptionEnableProxyRestart) {
			return zero, effectErr
		}
	}
	object, started, err := runtime.readStage(ctx, commands, step, grant)
	if err != nil || object == "" || ctx.Err() != nil {
		return zero, errs.WrapJoined(
			errs.KindStateConflict,
			invalidManagedPostgresAdoptionCustody(),
			effectErr,
			err,
			ctx.Err(),
		)
	}
	if err := runtime.confirmRetained(ctx, commands, executor); err != nil {
		return zero, err
	}
	report := executionplan.ManagedPostgresAdoptionRuntimeReport{
		Action: action, GrantRevision: grant.Revision, ObjectID: object, StartedAt: started, ObservedAt: time.Now().UTC(),
	}
	if !report.ObservedAt.Before(attempt.Deadline) {
		return zero, invalidManagedPostgresAdoptionCustody()
	}
	if saved := grant.Saved; saved != nil {
		if saved.Action != action || saved.GrantRevision != grant.Revision || saved.ObjectID != report.ObjectID ||
			!saved.StartedAt.Equal(report.StartedAt) || saved.ObservedAt.Before(grant.AdmittedAt) ||
			saved.ObservedAt.After(report.ObservedAt) {
			return zero, invalidManagedPostgresAdoptionCustody()
		}
		return *saved, nil
	}
	return report, nil
}
