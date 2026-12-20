package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
)

func (resume *adoptionCompensation) confirmIncumbentCanStart(ctx context.Context) error {
	if err := resume.confirmCandidateAbsence(ctx); err != nil {
		return err
	}
	state, err := resume.readIncumbent(ctx, executionplan.ManagedPostgresAdoptionCompensationGrant{})
	if err != nil || !state.stopped || !state.disabled {
		return invalidManagedPostgresAdoptionCustody()
	}
	if err := resume.runtime.incumbent.inspectDockerCustody(ctx, resume.commands, true); err != nil {
		return err
	}
	return resume.input.ConfirmClaim(ctx, resume.input.Attempt)
}

func (resume *adoptionCompensation) confirmCandidateAbsence(ctx context.Context) error {
	for _, primary := range []bool{false, true} {
		state, err := resume.readCandidate(ctx, primary)
		if err != nil || !state.absent {
			return invalidManagedPostgresAdoptionCustody()
		}
	}
	for _, upstream := range []bool{true, false} {
		state, err := resume.readPrivateResource(ctx, upstream)
		if err != nil || !state.absent {
			return invalidManagedPostgresAdoptionCustody()
		}
	}
	return ctx.Err()
}

func (resume *adoptionCompensation) readIncumbent(ctx context.Context,
	startGrant executionplan.ManagedPostgresAdoptionCompensationGrant,
) (adoptionCompensationState, error) {
	var zero adoptionCompensationState
	selected := resume.runtime.incumbent.plan.Preflight
	view, err := resume.incumbentInspection(ctx, startGrant)
	if err != nil {
		return zero, err
	}
	data, err := InspectPostgresRetainedData(
		ctx,
		resume.input.Runtime.Custody.VolumeRoot,
		resume.runtime.incumbent.prior.Target,
	)
	if err != nil || backingchange.PostgresStorageIdentity(data) != selected.Storage {
		return zero, invalidManagedPostgresAdoptionCustody()
	}
	if len(resume.runtime.primarySpec.additionalVolumes) != 0 {
		if err := verifyPostgresRetainedAdditionalVolumes(ctx, resume.commands, resume.runtime.incumbent.artifact,
			resume.runtime.incumbent.prior.Target); err != nil {
			return zero, err
		}
	}
	return view, ctx.Err()
}

func (resume *adoptionCompensation) incumbentInspection(ctx context.Context,
	startGrant executionplan.ManagedPostgresAdoptionCompensationGrant,
) (adoptionCompensationState, error) {
	var zero adoptionCompensationState
	target := resume.runtime.incumbent.prior.Target
	original, inspectErr := resume.docker.Inspect(ctx, target)
	if inspectErr == nil {
		policy, err := readPostgresReplicationCurrentRestartPolicy(ctx, resume.commands, original.ContainerID)
		if err != nil {
			return zero, err
		}
		exact := adoptionCompensationState{
			id:        target.ContainerID,
			startedAt: original.StartedAt.UTC(),
			disabled:  original.RestartDisabled,
			stopped:   original.Status == backingfence.Exited,
			restored:  policy == target.RestartPolicy,
		}
		if original.Status == backingfence.Running && (exact.disabled || exact.restored) &&
			(resume.incumbentBoot.IsZero() || resume.incumbentBoot.Equal(exact.startedAt)) {
			return exact, nil
		}
		if !exact.stopped || !exact.disabled || original.ExitCode != 0 || !resume.incumbentBoot.IsZero() {
			return zero, invalidManagedPostgresAdoptionCustody()
		}
		shutdown := resume.input.ShutdownGrant
		if shutdown == nil || original.FinishedAt.Before(shutdown.AdmittedAt) ||
			!original.FinishedAt.Before(shutdown.ExpiresAt) ||
			resume.input.Runtime.FenceRevision != 0 &&
				!original.FinishedAt.Equal(resume.input.Runtime.FenceReport.FinishedAt) {
			return zero, invalidManagedPostgresAdoptionCustody()
		}
		return exact, nil
	}
	if startGrant.Revision == 0 {
		startGrant = resume.incumbentStartGrant
	}
	if startGrant.Revision == 0 || resume.input.ShutdownGrant == nil {
		return zero, inspectErr
	}
	selected := resume.runtime.incumbent.plan.Preflight
	upper := resume.input.ShutdownGrant.AdmittedAt
	if resume.input.Runtime.FenceRevision != 0 {
		upper = resume.input.Runtime.FenceReport.FinishedAt
	}
	policy, err := readPostgresReplicationCurrentRestartPolicy(ctx, resume.commands, target.ContainerID)
	if err != nil {
		return zero, err
	}
	disabled, restored := policy == (backingchange.RestartPolicy{Name: "no"}), policy == target.RestartPolicy
	if !disabled && !restored {
		return zero, invalidManagedPostgresAdoptionCustody()
	}
	inspect := resume.docker.InspectPostgresRollbackStartedOriginal
	if !disabled {
		if resume.incumbentBoot.IsZero() {
			return zero, invalidManagedPostgresAdoptionCustody()
		}
		inspect = resume.docker.InspectPostgresRollbackRestoredRestartPolicy
	}
	running, err := inspect(
		ctx,
		target,
		selected.ConsumerNetworkID,
		selected.ConsumerDockerID,
		startGrant.AdmittedAt,
		upper,
	)
	if err != nil {
		return zero, err
	}
	boot := running.Observation.StartedAt.UTC()
	if !boot.Before(startGrant.ExpiresAt) || !resume.incumbentBoot.IsZero() && !resume.incumbentBoot.Equal(boot) {
		return zero, invalidManagedPostgresAdoptionCustody()
	}
	return adoptionCompensationState{
		id:        target.ContainerID,
		startedAt: boot,
		disabled:  disabled,
		restored:  restored,
	}, nil
}

func (resume *adoptionCompensation) observeIncumbentServing(
	ctx context.Context,
) (ManagedPostgresAdoptionCompensationObservation, error) {
	var zero ManagedPostgresAdoptionCompensationObservation
	if err := resume.confirmCandidateAbsence(ctx); err != nil {
		return zero, err
	}
	before, err := resume.readIncumbent(ctx, resume.incumbentStartGrant)
	if err != nil || before.stopped || !before.restored || !before.startedAt.Equal(resume.incumbentBoot) {
		return zero, invalidManagedPostgresAdoptionCustody()
	}
	endpoint, sql, err := resume.readIncumbentSQL(ctx, before)
	if err != nil {
		return zero, err
	}
	after, err := resume.readIncumbent(ctx, resume.incumbentStartGrant)
	if err != nil || after != before {
		return zero, invalidManagedPostgresAdoptionCustody()
	}
	again, err := inspectManagedPostgresAdoptionEndpoint(ctx, resume.commands, resume.runtime.incumbent.prior,
		resume.runtime.incumbent.plan.Preflight.ConsumerSubnet)
	if err != nil || again != endpoint {
		return zero, invalidManagedPostgresAdoptionCustody()
	}
	if err := resume.input.ConfirmClaim(ctx, resume.input.Attempt); err != nil {
		return zero, err
	}
	now := time.Now().UTC()
	if !now.Before(resume.input.Attempt.Deadline) {
		return zero, invalidManagedPostgresAdoptionCustody()
	}
	return ManagedPostgresAdoptionCompensationObservation{
		Original: backingfence.Observation{ContainerID: after.id, Status: backingfence.Running,
			RestartDisabled: after.disabled, StartedAt: after.startedAt},
		Primary: sql, ConsumerDockerID: endpoint.DockerID, ConsumerEndpointID: endpoint.EndpointID, ConsumerIP: endpoint.IP,
		StableAlias: resume.runtime.incumbent.plan.Preflight.StableAlias, ObservedAt: now,
	}, nil
}

func (resume *adoptionCompensation) readIncumbentSQL(ctx context.Context, state adoptionCompensationState,
) (postgresAdoptionEndpoint, postgres16protocol.RecoveryCatalogPrimary, error) {
	var zeroEndpoint postgresAdoptionEndpoint
	var zeroSQL postgres16protocol.RecoveryCatalogPrimary
	runtime, selected := resume.runtime, resume.runtime.incumbent.plan.Preflight
	endpoint, err := inspectManagedPostgresAdoptionEndpoint(
		ctx,
		resume.commands,
		runtime.incumbent.prior,
		selected.ConsumerSubnet,
	)
	if err != nil || endpoint.DockerID != selected.ConsumerDockerID {
		return zeroEndpoint, zeroSQL, invalidManagedPostgresAdoptionCustody()
	}
	sql, err := readPostgresRecoveryCatalogRow[postgres16protocol.RecoveryCatalogPrimary](
		func(query string) ([]byte, error) {
			return runPostgresRecoveryCatalogQuery(ctx, resume.commands, state.id, query)
		},
		postgresRecoveryCatalogPrimarySQL,
	)
	if err != nil || sql.Validate() != nil || sql.SystemID != selected.Primary.SystemID ||
		sql.ServerVersion != selected.Primary.ServerVersion || sql.PostmasterStartedAt.Before(state.startedAt.Add(-2*time.Second)) ||
		sql.PostmasterStartedAt.Before(
			selected.Primary.PostmasterStartedAt,
		) || sql.PostmasterStartedAt.After(time.Now()) {
		return zeroEndpoint, zeroSQL, invalidManagedPostgresAdoptionCustody()
	}
	probe, err := runEntryCommand(
		ctx,
		resume.commands,
		runner.RunCmdOpts{Name: DockerExecutable, CaptureLimitBytes: 1024,
			Args: []string{"container", "exec", "--user=70:70", state.id, "/usr/local/bin/pg_isready",
				"--host=" + endpoint.IP.String(), "--port=5432", "--username=postgres", "--dbname=postgres", "--timeout=2", "--quiet"}},
	)
	clear(probe.Stdout)
	if err != nil {
		return zeroEndpoint, zeroSQL, err
	}
	return endpoint, sql, nil
}
