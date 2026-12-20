package composehelper

import (
	"context"
	"fmt"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingproxy"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type ManagedPostgresRollbackPolicyGrant struct {
	Effect           backingchange.RollbackEffect
	Revision         int64
	DispatchRevision int64
	AdmittedAt       time.Time
	OriginalArtifact []byte
	Before           *executionplan.ManagedPostgresRollbackServingReadback
	Takeover         *executionplan.ManagedPostgresRollbackPolicyTakeoverScope
}

type AdmitManagedPostgresRollbackOriginalPolicy func(context.Context, executionplan.ManagedPostgresRollbackServingReadback) (revision int64, fresh bool, err error)

type ManagedPostgresRollbackPolicyReadback struct {
	Before      executionplan.ManagedPostgresRollbackServingReadback
	Observation executionplan.ManagedPostgresRollbackServingObservation
}

// RestoreManagedPostgresRollbackOriginalPolicy requires the switched route to
// reach the same writable PostgreSQL process before restoring its reviewed
// restart policy. The authenticated callback is called only after these checks.
func RestoreManagedPostgresRollbackOriginalPolicy(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresRollbackFenceInput,
	grant ManagedPostgresRollbackPolicyGrant,
	authorize AdmitManagedPostgresRollbackOriginalPolicy,
) (ManagedPostgresRollbackPolicyReadback, error) {
	var zero ManagedPostgresRollbackPolicyReadback
	if ctx == nil || commands == nil || ctx.Err() != nil {
		return zero, invalidManagedPostgresRollbackOriginalPolicy()
	}
	if _, bounded := ctx.Deadline(); !bounded || !time.Now().Before(input.Attempt.Deadline) ||
		(grant.DispatchRevision == 0 && authorize == nil) {
		return zero, invalidManagedPostgresRollbackOriginalPolicy()
	}
	spec, err := openManagedPostgresRollbackOriginalPolicy(input, grant)
	if err != nil {
		return zero, err
	}
	ctx, cancel := context.WithDeadline(ctx, input.Attempt.Deadline)
	defer cancel()
	return withManagedPostgresRollbackPolicyObservation(
		ctx,
		commands,
		input,
		spec,
		func(read managedPostgresRollbackPolicyEffects) (ManagedPostgresRollbackPolicyReadback, error) {
			read.update = func(ctx context.Context) error {
				return updatePostgresRollbackRestartPolicy(
					ctx,
					commands,
					input.Assignment.Original.Primary.ContainerID,
					input.Assignment.Original.Primary.RestartPolicy,
				)
			}
			return restoreManagedPostgresRollbackOriginalPolicy(ctx, input, grant, authorize, read)
		},
	)
}

func withManagedPostgresRollbackPolicyObservation(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresRollbackFenceInput,
	spec dormantPostgresSpec,
	run func(managedPostgresRollbackPolicyEffects) (ManagedPostgresRollbackPolicyReadback, error),
) (_ ManagedPostgresRollbackPolicyReadback, resultErr error) {
	var zero ManagedPostgresRollbackPolicyReadback
	engine, err := backingfence.New(input.VolumeRoot)
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := engine.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	proxy, err := backingproxy.New(commands)
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := proxy.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	saved := input.Assignment
	local := postgresRollbackAgentRunner{Runner: commands}
	host := managedPostgresRecoveryOriginalHost{
		topology:       saved.Original,
		previousExitAt: saved.OriginalFence.FinishedAt,
		spec:           spec,
		commands:       local,
		fence:          engine,
	}
	topology := saved.Original
	topology.Primary.StartedAt, topology.PrimaryEndpointID = saved.Started.OriginalStartedAt, saved.Started.OriginalEndpointID
	topology.Route, topology.ConfigSHA256 = saved.Authority.Reverse.After, saved.Switched.ConfigSHA256
	topology.ObservedAt = time.Time{}
	selected := managedPostgresRollbackFenceProxy(saved)
	selected.Destination.StartedAt, selected.DestinationEndpointID = topology.Primary.StartedAt, topology.PrimaryEndpointID
	started := StartedPostgresRestore{
		Prepared:   executionplan.DormantBackingCandidate{ContainerID: topology.Primary.ContainerID},
		StartedAt:  topology.Primary.StartedAt,
		EndpointID: topology.PrimaryEndpointID,
		Address:    topology.Route.Upstream.String(),
	}
	artifactHash, err := dormantPostgresConfigHash(ctx, local, spec)
	if err != nil {
		return zero, err
	}
	inspect := func(ctx context.Context) (backingchange.RestartPolicy, backingendpoint.ManagedObservation, error) {
		return inspectManagedPostgresRollbackPolicyPair(
			ctx,
			host,
			engine,
			proxy,
			input,
			topology,
			selected,
			started,
			artifactHash,
		)
	}
	stableAlias := backingendpoint.New(topology.ServiceID)
	return run(managedPostgresRollbackPolicyEffects{
		observe: func(ctx context.Context) (executionplan.ManagedPostgresRollbackServingReadback, error) {
			return observeManagedPostgresRollbackServing(ctx, local, topology, started, stableAlias, inspect)
		},
		physical: inspect,
	})
}

func openManagedPostgresRollbackOriginalPolicy(
	input ManagedPostgresRollbackFenceInput,
	grant ManagedPostgresRollbackPolicyGrant,
) (dormantPostgresSpec, error) {
	var zero dormantPostgresSpec
	saved, attempt := input.Assignment, input.Attempt
	now := time.Now()
	if grant.Takeover != nil || saved.Switched == nil || saved.SwitchRevision != saved.CheckpointRevision ||
		grant.Revision <= saved.SwitchRevision ||
		(grant.Before == nil) != (grant.DispatchRevision == 0) ||
		(grant.DispatchRevision != 0 && grant.DispatchRevision <= grant.Revision) ||
		grant.AdmittedAt.Location() != time.UTC ||
		grant.AdmittedAt.IsZero() ||
		grant.AdmittedAt.Before(saved.Switched.ObservedAt) ||
		grant.AdmittedAt.After(now) ||
		!grant.AdmittedAt.Before(attempt.Deadline) {
		return zero, invalidManagedPostgresRollbackOriginalPolicy()
	}
	effect, err := executionplan.ManagedPostgresRollbackServingEffect(saved)
	if err != nil || effect != grant.Effect {
		return zero, invalidManagedPostgresRollbackOriginalPolicy()
	}
	return openManagedPostgresRollbackPolicyArtifact(input, grant.OriginalArtifact)
}

func openManagedPostgresRollbackPolicyArtifact(
	input ManagedPostgresRollbackFenceInput,
	artifact []byte,
) (dormantPostgresSpec, error) {
	wire, err := executionplan.EncodeManagedPostgresRollbackAssignment(input.Attempt, input.Assignment)
	if err != nil {
		return dormantPostgresSpec{}, err
	}
	clear(wire.GetManagedPostgresRollback())
	return openManagedPostgresRollbackOriginalArtifact(input, artifact)
}

type managedPostgresRollbackPolicyEffects struct {
	observe  func(context.Context) (executionplan.ManagedPostgresRollbackServingReadback, error)
	physical func(context.Context) (backingchange.RestartPolicy, backingendpoint.ManagedObservation, error)
	update   func(context.Context) error
}

func restoreManagedPostgresRollbackOriginalPolicy(
	ctx context.Context,
	input ManagedPostgresRollbackFenceInput,
	grant ManagedPostgresRollbackPolicyGrant,
	authorize AdmitManagedPostgresRollbackOriginalPolicy,
	effects managedPostgresRollbackPolicyEffects,
) (ManagedPostgresRollbackPolicyReadback, error) {
	var zero ManagedPostgresRollbackPolicyReadback
	saved := input.Assignment
	approved := saved.Original.Primary.RestartPolicy
	disabled := backingchange.RestartPolicy{Name: "no"}
	dispatchRev := grant.DispatchRevision
	var before executionplan.ManagedPostgresRollbackServingReadback
	var updateErr error
	if dispatchRev == 0 {
		var err error
		before, err = effects.observe(ctx)
		if err != nil {
			return zero, err
		}
		if before.Policy != disabled || before.Route != saved.Switched.Route ||
			before.ObservedAt.Before(grant.AdmittedAt) {
			return zero, invalidManagedPostgresRollbackOriginalPolicy()
		}
		revision, fresh, err := authorize(ctx, before)
		// Different before observations cannot reuse a dispatch receipt.
		// Reopen via the reservation with its original saved Before instead.
		if err != nil {
			return zero, err
		}
		if !fresh || revision <= grant.Revision || ctx.Err() != nil {
			return zero, invalidManagedPostgresRollbackOriginalPolicy()
		}
		dispatchRev = revision
		policy, route, err := effects.physical(ctx)
		if err != nil {
			return zero, err
		}
		if policy != disabled || route != before.Route || ctx.Err() != nil {
			return zero, invalidManagedPostgresRollbackOriginalPolicy()
		}
		if approved != disabled {
			updateErr = effects.update(ctx)
		}
	} else {
		before = *grant.Before
	}
	after, err := effects.observe(ctx)
	if err != nil {
		return zero, errs.WrapJoined(errs.KindStateConflict, updateErr, err)
	}
	want := before
	want.Policy, want.ObservedAt = approved, after.ObservedAt
	if after != want || after.ObservedAt.Before(before.ObservedAt) ||
		!after.ObservedAt.Before(input.Attempt.Deadline) ||
		ctx.Err() != nil {
		return zero, errs.WrapJoined(errs.KindStateConflict, updateErr, invalidManagedPostgresRollbackOriginalPolicy())
	}
	return ManagedPostgresRollbackPolicyReadback{
		Before: before,
		Observation: executionplan.ManagedPostgresRollbackServingObservation{
			GrantRevision: grant.Revision, DispatchRevision: dispatchRev, SwitchRevision: saved.SwitchRevision,
			SwitchProof: saved.SwitchProof, Readback: after,
		},
	}, nil
}

func inspectManagedPostgresRollbackPolicyPair(
	ctx context.Context,
	host managedPostgresRecoveryOriginalHost,
	engine *backingfence.Executor,
	proxy *backingproxy.Executor,
	input ManagedPostgresRollbackFenceInput,
	topology backingchange.ManagedPostgresTopology,
	selected backingproxy.Selection,
	started StartedPostgresRestore,
	artifactHash [32]byte,
) (backingchange.RestartPolicy, backingendpoint.ManagedObservation, error) {
	var noPolicy backingchange.RestartPolicy
	var noRoute backingendpoint.ManagedObservation
	saved := input.Assignment
	fence := managedPostgresRollbackFenceObservation(saved.Started.Candidate)
	if err := inspectInterruptedManagedPostgresStartFence(
		ctx,
		engine,
		input.VolumeRoot,
		saved.Current,
		fence,
	); err != nil {
		return noPolicy, noRoute, err
	}
	policy, err := inspectManagedPostgresRecoveryPolicyPrimary(ctx, host, topology)
	if err != nil {
		return noPolicy, noRoute, err
	}
	actual, err := readManagedPostgresStartedContainer(ctx, host.commands, topology.Primary.ContainerID)
	if err != nil {
		return noPolicy, noRoute, err
	}
	if !matchesPostgresRestoreContainer(
		actual.dormantPostgresContainer,
		host.spec,
		topology.Primary.ContainerID,
		artifactHash,
	) {
		return noPolicy, noRoute, invalidManagedPostgresRollbackOriginalPolicy()
	}
	if err := verifyPostgresRestoreAttachments(
		ctx,
		host.commands,
		host.spec,
		topology.Primary.ContainerID,
	); err != nil {
		return noPolicy, noRoute, err
	}
	topology.Primary.RestartPolicy = policy
	data, err := InspectPostgresRetainedData(ctx, input.VolumeRoot, topology.Primary)
	if err != nil {
		return noPolicy, noRoute, err
	}
	if backingchange.PostgresStorageIdentity(data) != saved.Started.OriginalStorage {
		return noPolicy, noRoute, invalidManagedPostgresRollbackOriginalPolicy()
	}
	if err := ensurePostgresSocketVolume(ctx, host.commands, host.spec.socket, false); err != nil {
		return noPolicy, noRoute, err
	}
	if err := verifyManagedPostgresStartBridge(
		ctx,
		host.commands,
		host.spec.network,
		saved.Current,
		&started,
	); err != nil {
		return noPolicy, noRoute, err
	}
	route, err := proxy.Inspect(ctx, selected, saved.Authority.Reverse)
	if err != nil {
		return noPolicy, noRoute, err
	}
	if err := inspectInterruptedManagedPostgresStartFence(
		ctx,
		engine,
		input.VolumeRoot,
		saved.Current,
		fence,
	); err != nil {
		return noPolicy, noRoute, err
	}
	if route != saved.Switched.Route || !route.Converged(saved.Authority.Reverse.After.Generation) {
		return noPolicy, noRoute, invalidManagedPostgresRollbackOriginalPolicy()
	}
	return policy, route, nil
}

type managedPostgresRollbackPolicyInspection func(context.Context) (backingchange.RestartPolicy, backingendpoint.ManagedObservation, error)

func observeManagedPostgresRollbackServing(
	ctx context.Context,
	commands runner.Runner,
	topology backingchange.ManagedPostgresTopology,
	started StartedPostgresRestore,
	alias string,
	inspect managedPostgresRollbackPolicyInspection,
) (executionplan.ManagedPostgresRollbackServingReadback, error) {
	var zero executionplan.ManagedPostgresRollbackServingReadback
	policy, route, err := inspect(ctx)
	if err != nil {
		return zero, err
	}
	proof, err := probeServingPostgresRestore(ctx, commands, started)
	if err != nil {
		return zero, err
	}
	if err := probeManagedPostgresRollbackConsumer(ctx, commands, topology, alias); err != nil {
		return zero, err
	}
	confirmedPolicy, confirmedRoute, err := inspect(ctx)
	if err != nil {
		return zero, err
	}
	if confirmedPolicy != policy || confirmedRoute != route || ctx.Err() != nil {
		return zero, invalidManagedPostgresRollbackOriginalPolicy()
	}
	return executionplan.ManagedPostgresRollbackServingReadback{
		OriginalContainerID: started.Prepared.ContainerID,
		OriginalStartedAt:   started.StartedAt,
		OriginalEndpointID:  started.EndpointID,
		ServerVersion:       proof.ServerVersion,
		PostmasterStartedAt: proof.PostmasterStartedAt,
		StableAlias:         alias,
		Route:               route,
		ConfigSHA256:        topology.ConfigSHA256,
		Policy:              policy,
		ObservedAt:          time.Now().UTC(),
	}, nil
}

// The probe uses the retained primary's exact local image and the captured
// consumer bridge. Its fixed pg_isready process needs no credentials, mounts
// or privileged execution and Docker removes it on exit.
func probeManagedPostgresRollbackConsumer(
	ctx context.Context,
	commands runner.Runner,
	topology backingchange.ManagedPostgresTopology,
	alias string,
) error {
	if topology.Validate() != nil || alias != backingendpoint.New(topology.ServiceID) {
		return invalidManagedPostgresRollbackOriginalPolicy()
	}
	result, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable, Timeout: 10 * time.Second,
		Args: []string{
			"container",
			"run",
			"--rm",
			"--pull=never",
			"--restart=no",
			"--network=" + topology.ConsumerNetwork.DockerID,
			"--read-only",
			"--cap-drop=ALL",
			"--security-opt=no-new-privileges=true",
			"--user=70:70",
			"--pids-limit=16",
			"--memory=64m",
			"--no-healthcheck",
			"--tmpfs=" + postgresRestoreDataTarget + ":ro,noexec,nodev,nosuid,size=1m",
			"--entrypoint=/usr/local/bin/pg_isready",
			topology.Primary.ImageID,
			"--host=" + alias,
			fmt.Sprintf(
				"--port=%d",
				topology.Port,
			),
			"--username=postgres",
			"--dbname=postgres",
			"--timeout=2",
			"--quiet",
		},
	})
	clear(result.Stdout)
	clear(result.Stderr)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return invalidManagedPostgresRollbackOriginalPolicy()
	}
	return nil
}

func invalidManagedPostgresRollbackOriginalPolicy() error {
	return errs.New(
		errs.KindStateConflict,
		"Managed PostgreSQL rollback serving requires the same writable original, healthy stable listener and approved restart policy",
	)
}
