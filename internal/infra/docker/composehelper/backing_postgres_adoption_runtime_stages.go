package composehelper

import (
	"context"
	"path/filepath"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type adoptionRuntimeStage = executionplan.ManagedPostgresAdoptionRuntimeActionKind

func (*adoptionRuntime) steps() []adoptionRuntimeStage {
	return []adoptionRuntimeStage{
		executionplan.ManagedPostgresAdoptionCreateUpstream,
		executionplan.ManagedPostgresAdoptionCreateSocket,
		executionplan.ManagedPostgresAdoptionCreatePrimary,
		executionplan.ManagedPostgresAdoptionStartPrimary,
		executionplan.ManagedPostgresAdoptionCreateProxy,
		executionplan.ManagedPostgresAdoptionStartProxy,
		executionplan.ManagedPostgresAdoptionEnablePrimaryRestart,
		executionplan.ManagedPostgresAdoptionEnableProxyRestart,
	}
}

func (runtime *adoptionRuntime) action(
	step adoptionRuntimeStage,
	revision int64,
	evidence workexecution.Input,
) executionplan.ManagedPostgresAdoptionRuntimeAction {
	input := runtime.input
	target, containerID := runtime.approved.PrimaryServiceID, ""
	switch step {
	case executionplan.ManagedPostgresAdoptionCreateUpstream:
		target = runtime.incumbent.plan.UpstreamNetworkID
	case executionplan.ManagedPostgresAdoptionStartPrimary, executionplan.ManagedPostgresAdoptionEnablePrimaryRestart:
		containerID = runtime.primaryID
	case executionplan.ManagedPostgresAdoptionCreateProxy:
		target = runtime.approved.ProxyServiceID
	case executionplan.ManagedPostgresAdoptionStartProxy, executionplan.ManagedPostgresAdoptionEnableProxyRestart:
		target, containerID = runtime.approved.ProxyServiceID, runtime.proxyID
	}
	return executionplan.ManagedPostgresAdoptionRuntimeAction{
		AttemptID: input.Custody.Attempt.ID, WorkInput: input.Custody.Attempt.Input, Approved: input.Custody.Approved,
		FenceRevision: input.FenceRevision, FenceEvidence: input.FenceEvidence, Action: step, Target: target,
		PreviousRevision: revision, PreviousEvidence: evidence, DockerID: containerID,
	}
}

func (runtime *adoptionRuntime) accept(report executionplan.ManagedPostgresAdoptionRuntimeReport) {
	switch report.Action.Action {
	case executionplan.ManagedPostgresAdoptionCreateUpstream:
		runtime.upstreamID = report.ObjectID
	case executionplan.ManagedPostgresAdoptionCreatePrimary:
		runtime.primaryID = report.ObjectID
	case executionplan.ManagedPostgresAdoptionCreateProxy:
		runtime.proxyID = report.ObjectID
	case executionplan.ManagedPostgresAdoptionStartPrimary:
		runtime.primaryBoot = report.StartedAt
	case executionplan.ManagedPostgresAdoptionStartProxy:
		runtime.proxyBoot = report.StartedAt
	}
}

func (runtime *adoptionRuntime) confirmFreshStage(
	ctx context.Context,
	commands runner.Runner,
	step adoptionRuntimeStage,
) error {
	selected := runtime.incumbent.plan.Preflight
	consumer, err := inspectDirectRestoreNetwork(ctx, commands, runtime.consumer,
		runtime.incumbent.prior.Target.ProjectID, runtime.incumbent.prior.Target.EnvironmentID)
	if err != nil || consumer != selected.ConsumerDockerID {
		return invalidManagedPostgresAdoptionCustody()
	}
	if step != executionplan.ManagedPostgresAdoptionCreateUpstream {
		id, err := runtime.readUpstream(ctx, commands, true)
		if err != nil || id == "" || id != runtime.upstreamID {
			return invalidManagedPostgresAdoptionCustody()
		}
	}
	if runtime.proxyBoot.IsZero() {
		if err := inspectManagedPostgresAdoptionVacantBridge(ctx, commands, selected); err != nil {
			return err
		}
	}
	if runtime.primaryID == "" {
		if err := runtime.incumbent.inspectDockerCustody(ctx, commands, true); err != nil {
			return err
		}
	} else if err := runtime.confirmPrimaryMountCustody(ctx, commands); err != nil {
		return err
	}
	if step == executionplan.ManagedPostgresAdoptionCreatePrimary {
		if err := verifyPostgresAdditionalVolumeAttachments(ctx, commands, runtime.primarySpec, ""); err != nil {
			return err
		}
		present, err := inspectPostgresSocketVolume(ctx, commands, *runtime.primarySpec.socket)
		if err != nil || !present {
			return invalidManagedPostgresAdoptionCustody()
		}
		exact, err := readPostgresRollbackVolume(ctx, commands, runtime.incumbent.prior.AuthorizedVolumeDirectory,
			selected.VolumeKey, runtime.primarySpec.data.GetDockerName())
		if err != nil || !runtime.matchesDataVolume(exact) {
			return invalidManagedPostgresAdoptionCustody()
		}
	}
	if step == executionplan.ManagedPostgresAdoptionStartPrimary ||
		step == executionplan.ManagedPostgresAdoptionStartProxy {
		primary := step == executionplan.ManagedPostgresAdoptionStartPrimary
		if err := runtime.confirmDormantContainer(ctx, commands, primary); err != nil || primary {
			return err
		}
		if _, err := runtime.readHealthyAdoptionPrimary(ctx, commands, runtime.primaryBoot); err != nil {
			return err
		}
		return confirmManagedPostgresProxyConfig(ctx, runtime.proxyID, runtime.approved.Route, false)
	}
	if step == executionplan.ManagedPostgresAdoptionEnablePrimaryRestart ||
		step == executionplan.ManagedPostgresAdoptionEnableProxyRestart {
		serving, err := runtime.observeServing(ctx, commands, nil)
		clear(serving.EnvoyReadback)
		if err != nil {
			return err
		}
		if step == executionplan.ManagedPostgresAdoptionEnablePrimaryRestart &&
			runtime.incumbent.prior.Target.RestartPolicy == (backingchange.RestartPolicy{Name: "no"}) {
			return nil
		}
	}
	object, _, err := runtime.readStage(
		ctx,
		commands,
		step,
		executionplan.ManagedPostgresAdoptionRuntimeGrant{Fresh: true},
	)
	if err != nil || object != "" {
		return errs.WrapJoined(errs.KindStateConflict, invalidManagedPostgresAdoptionCustody(), err)
	}
	return nil
}

func (runtime *adoptionRuntime) confirmPrimaryMountCustody(ctx context.Context, commands runner.Runner) error {
	if err := verifyPostgresAdditionalVolumeAttachments(ctx, commands, runtime.primarySpec, runtime.primaryID); err != nil {
		return err
	}
	target, preflight := runtime.incumbent.prior.Target, runtime.incumbent.plan.Preflight
	volume, err := readPostgresRollbackVolume(ctx, commands, runtime.incumbent.prior.AuthorizedVolumeDirectory,
		preflight.VolumeKey, runtime.primarySpec.data.DockerName)
	if err != nil || !runtime.matchesDataVolume(volume) {
		return invalidManagedPostgresAdoptionCustody()
	}
	if err := inspectManagedPostgresAdoptionVolumeAliases(ctx, commands, volume, runtime.primarySpec.data, runtime.primary.ProjectName); err != nil {
		return err
	}
	custody := postgresDataMountCustody{
		observer:    runtime.incumbent.observer,
		workID:      runtime.input.Custody.Attempt.WorkItemID,
		paths:       []string{volume.Device, volume.Mountpoint},
		actor:       runtime.input.Custody.Attempt.Executor,
		stageVolume: volume.Name,
		stageUsers:  [2]string{target.ContainerID, runtime.primaryID},
	}
	return verifyPostgresDataMountCustody(ctx, commands, custody)
}

func (runtime *adoptionRuntime) matchesDataVolume(volume postgresRollbackVolume) bool {
	return volume.Name == runtime.primarySpec.data.GetDockerName() &&
		volume.Device == filepath.Join(
			runtime.incumbent.prior.AuthorizedVolumeDirectory,
			runtime.incumbent.plan.Preflight.VolumeKey,
		)
}

func (runtime *adoptionRuntime) mutateStage(
	ctx context.Context,
	commands runner.Runner,
	step adoptionRuntimeStage,
	grant executionplan.ManagedPostgresAdoptionRuntimeGrant,
) error {
	switch step {
	case executionplan.ManagedPostgresAdoptionCreateUpstream:
		_, err := createDormantManagedBridge(ctx, commands, runtime.upstream)
		return err
	case executionplan.ManagedPostgresAdoptionCreateSocket:
		return ensurePostgresSocketVolume(ctx, commands, runtime.primarySpec.socket, true)
	case executionplan.ManagedPostgresAdoptionCreatePrimary, executionplan.ManagedPostgresAdoptionCreateProxy:
		artifact := runtime.proxy
		if step == executionplan.ManagedPostgresAdoptionCreatePrimary {
			artifact = runtime.primary
		}
		result, err := runEntryCompose(ctx, commands, artifact, "up", "--no-start", "--no-deps", "--no-recreate",
			"--no-build", "--pull", "never", "--", artifact.Services[0].ComposeName)
		clear(result.Stdout)
		if err != nil || step == executionplan.ManagedPostgresAdoptionCreatePrimary {
			return err
		}
		proxy, err := runtime.readAdoptionContainer(ctx, commands, false)
		if err != nil {
			return err
		}
		if !runtime.isDormantContainer(proxy, false) || proxy.Created.Before(grant.AdmittedAt) ||
			!proxy.Created.Before(grant.ExpiresAt) {
			return invalidManagedPostgresAdoptionCustody()
		}
		if err := runtime.input.ConfirmClaim(ctx, runtime.input.Custody.Attempt); err != nil {
			return err
		}
		return prepareManagedPostgresProxyConfig(ctx, proxy, runtime.approved.Route)
	case executionplan.ManagedPostgresAdoptionStartPrimary, executionplan.ManagedPostgresAdoptionStartProxy:
		id := runtime.proxyID
		if step == executionplan.ManagedPostgresAdoptionStartPrimary {
			id = runtime.primaryID
		}
		result, err := runEntryCommand(
			ctx,
			commands,
			runner.RunCmdOpts{Name: DockerExecutable, Args: []string{"container", "start", id}},
		)
		clear(result.Stdout)
		return err
	case executionplan.ManagedPostgresAdoptionEnablePrimaryRestart:
		policy := runtime.incumbent.prior.Target.RestartPolicy
		if policy == (backingchange.RestartPolicy{Name: "no"}) {
			return nil
		}
		return updatePostgresRollbackRestartPolicy(ctx, runtime.agentCommands, runtime.primaryID, policy)
	case executionplan.ManagedPostgresAdoptionEnableProxyRestart:
		return updatePostgresRollbackRestartPolicy(
			ctx,
			runtime.agentCommands,
			runtime.proxyID,
			backingchange.RestartPolicy{Name: "unless-stopped"},
		)
	default:
		return invalidManagedPostgresAdoptionCustody()
	}
}
