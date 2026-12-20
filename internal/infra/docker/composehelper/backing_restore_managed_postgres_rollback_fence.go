package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingproxy"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type ManagedPostgresRollbackFenceInput struct {
	Attempt    workexecution.Attempt
	Assignment executionplan.ManagedPostgresRollbackAssignment
	VolumeRoot string
}

type ManagedPostgresRollbackFenceGrant struct {
	Effect     backingchange.RollbackEffect
	Revision   int64
	AdmittedAt time.Time
	Replay     bool
}

type ManagedPostgresRollbackFenceReadback struct {
	PostgresRollbackFencedPair
	GrantRevision     int64
	PreflightEvidence workexecution.Input
	Route             backingendpoint.ManagedObservation
	ConfigSHA256      string
	ObservedAt        time.Time
}

// FenceManagedPostgresRollbackCandidate excludes the exact serving candidate
// under the authenticated rollback claim. Only a fresh per-action admission
// permits the corresponding Docker write. A replay without an admission
// callback can only inspect an already completed fence.
func FenceManagedPostgresRollbackCandidate(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresRollbackFenceInput,
	grant ManagedPostgresRollbackFenceGrant,
	admit backingfence.AdmitRollbackMutation,
) (ManagedPostgresRollbackFenceReadback, error) {
	var zero ManagedPostgresRollbackFenceReadback
	if ctx == nil || commands == nil || ctx.Err() != nil || !grant.Replay && admit == nil {
		return zero, invalidManagedPostgresRollbackFence()
	}
	if _, bounded := ctx.Deadline(); !bounded {
		return zero, invalidManagedPostgresRollbackFence()
	}
	proof, err := openManagedPostgresRollbackFence(input, grant)
	if err != nil {
		return zero, err
	}
	ctx, cancel := context.WithDeadline(ctx, input.Attempt.Deadline)
	defer cancel()
	return withManagedPostgresRollbackFence(
		ctx,
		commands,
		input,
		func(engine *backingfence.Executor, read managedPostgresRollbackFenceReads) (ManagedPostgresRollbackFenceReadback, error) {
			return fenceManagedPostgresRollbackCandidate(
				ctx,
				input,
				grant,
				proof,
				admit,
				managedPostgresRollbackFenceEffects{
					managedPostgresRollbackFenceReads: read,
					fence: func(ctx context.Context, admit backingfence.AdmitRollbackMutation, verify func(context.Context) error) (backingfence.Observation, error) {
						return engine.FencePostgresRollback(ctx, input.Assignment.Current.Primary, admit, verify)
					},
				},
			)
		},
	)
}

func withManagedPostgresRollbackFence(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresRollbackFenceInput,
	run func(*backingfence.Executor, managedPostgresRollbackFenceReads) (ManagedPostgresRollbackFenceReadback, error),
) (_ ManagedPostgresRollbackFenceReadback, resultErr error) {
	var zero ManagedPostgresRollbackFenceReadback
	saved := input.Assignment
	network, err := networkname.New(saved.Current.UpstreamNetwork.ID)
	if err != nil {
		return zero, err
	}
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
	local := postgresRollbackAgentRunner{Runner: commands}
	return run(engine, managedPostgresRollbackFenceReads{
		inspect: func(ctx context.Context) (PostgresRollbackFencedPair, error) {
			return inspectManagedPostgresRollbackFencePair(ctx, engine, input)
		},
		route: func(ctx context.Context, running bool) (backingendpoint.ManagedObservation, error) {
			if running {
				current := saved.Current
				current.ObservedAt = time.Time{}
				var raw []byte
				var err error
				if saved.ForwardPlan.Operation == backingchange.ChangeRuntime {
					raw, err = proxy.ObservePostgresReplicationRollbackTopology(
						ctx,
						current,
						saved.Original,
						saved.OriginalFence.FinishedAt,
						saved.Authority.Retirement,
					)
				} else {
					raw, err = proxy.ObservePostgresRollbackTopology(ctx, current, saved.Original, saved.OriginalFence.FinishedAt)
				}
				clear(raw)
				if err != nil {
					return backingendpoint.ManagedObservation{}, err
				}
			} else if err := verifyManagedPostgresStartBridge(ctx, local, network, saved.Current, nil); err != nil {
				return backingendpoint.ManagedObservation{}, err
			}
			return proxy.Inspect(ctx, managedPostgresRollbackFenceProxy(saved), saved.Authority.Reverse)
		},
	})
}

func openManagedPostgresRollbackFence(
	input ManagedPostgresRollbackFenceInput,
	grant ManagedPostgresRollbackFenceGrant,
) (workexecution.Input, error) {
	saved, attempt := input.Assignment, input.Attempt
	if saved.Preflight == nil || saved.PreflightRevision <= 0 || grant.Revision <= saved.PreflightRevision ||
		grant.AdmittedAt.Location() != time.UTC || grant.AdmittedAt.Before(saved.Preflight.ObservedAt) ||
		grant.AdmittedAt.After(time.Now()) || !grant.AdmittedAt.Before(attempt.Deadline) {
		return workexecution.Input{}, invalidManagedPostgresRollbackFence()
	}
	progress, err := saved.Progress.Begin(saved.Plan)
	if err != nil || progress.Pending == nil || grant.Effect != *progress.Pending ||
		grant.Effect.Step != backingchange.FenceCurrent {
		return workexecution.Input{}, invalidManagedPostgresRollbackFence()
	}
	return executionplan.ValidateManagedPostgresRollbackPreflight(attempt, saved, *saved.Preflight)
}

type managedPostgresRollbackFenceEffects struct {
	managedPostgresRollbackFenceReads
	fence func(context.Context, backingfence.AdmitRollbackMutation, func(context.Context) error) (backingfence.Observation, error)
}

type managedPostgresRollbackFenceReads struct {
	inspect func(context.Context) (PostgresRollbackFencedPair, error)
	route   func(context.Context, bool) (backingendpoint.ManagedObservation, error)
}

func fenceManagedPostgresRollbackCandidate(
	ctx context.Context,
	input ManagedPostgresRollbackFenceInput,
	grant ManagedPostgresRollbackFenceGrant,
	preflight workexecution.Input,
	admit backingfence.AdmitRollbackMutation,
	effects managedPostgresRollbackFenceEffects,
) (ManagedPostgresRollbackFenceReadback, error) {
	var zero ManagedPostgresRollbackFenceReadback
	saved := input.Assignment
	prior, err := effects.inspect(ctx)
	if err != nil {
		return zero, err
	}
	if !matchesManagedPostgresRollbackFencePair(saved, prior) {
		return zero, invalidManagedPostgresRollbackFence()
	}
	var candidate backingfence.Observation
	if prior.Candidate.Status == backingfence.Running && admit != nil {
		if !grant.Replay && prior.Candidate.RestartDisabled != (saved.Current.Primary.RestartPolicy.Name == "no") {
			return zero, invalidManagedPostgresRollbackFence()
		}
		verifyBeforeWrite := func(ctx context.Context) error {
			before, err := effects.inspect(ctx)
			if err != nil {
				return err
			}
			if !matchesManagedPostgresRollbackFencePair(saved, before) ||
				before.Candidate.Status != backingfence.Running {
				return invalidManagedPostgresRollbackFence()
			}
			route, err := effects.route(ctx, true)
			if err != nil {
				return err
			}
			if !route.Converged(saved.Current.Route.Generation) {
				return invalidManagedPostgresRollbackFence()
			}
			confirmed, err := effects.inspect(ctx)
			if err != nil {
				return err
			}
			if confirmed != before {
				return invalidManagedPostgresRollbackFence()
			}
			return ctx.Err()
		}
		candidate, err = effects.fence(
			ctx,
			func(ctx context.Context, action backingfence.Action, target backingfence.Target) (bool, error) {
				if target != saved.Current.Primary ||
					action != backingfence.DisableRestart && action != backingfence.RequestShutdown {
					return false, invalidManagedPostgresRollbackFence()
				}
				return admit(ctx, action, target)
			},
			verifyBeforeWrite,
		)
		if err != nil {
			return zero, err
		}
	} else {
		if !grant.Replay || prior.Candidate.Status != backingfence.Exited {
			return zero, invalidManagedPostgresRollbackFence()
		}
		candidate = prior.Candidate
	}
	return confirmManagedPostgresRollbackFenced(ctx, input, grant, preflight, candidate, grant.AdmittedAt,
		input.Attempt.Deadline, grant.AdmittedAt, input.Attempt.Deadline, effects.managedPostgresRollbackFenceReads)
}

func confirmManagedPostgresRollbackFenced(ctx context.Context, input ManagedPostgresRollbackFenceInput,
	grant ManagedPostgresRollbackFenceGrant, preflight workexecution.Input, candidate backingfence.Observation,
	shutdownAdmitted, shutdownUntil, observedFrom, until time.Time, read managedPostgresRollbackFenceReads,
) (ManagedPostgresRollbackFenceReadback, error) {
	var zero ManagedPostgresRollbackFenceReadback
	saved := input.Assignment
	if candidate.Status != backingfence.Exited || !candidate.Fenced() || candidate.ExitCode != 0 ||
		candidate.FinishedAt.Before(shutdownAdmitted) || !candidate.FinishedAt.Before(shutdownUntil) {
		return zero, invalidManagedPostgresRollbackFence()
	}
	route, err := read.route(ctx, false)
	if err != nil {
		return zero, err
	}
	confirmed, err := read.inspect(ctx)
	if err != nil {
		return zero, err
	}
	if !route.Converged(saved.Current.Route.Generation) || !matchesManagedPostgresRollbackFencePair(saved, confirmed) ||
		!sameManagedPostgresCleanupFence(candidate, confirmed.Candidate) || ctx.Err() != nil {
		return zero, invalidManagedPostgresRollbackFence()
	}
	observed := time.Now().UTC()
	if observed.Before(candidate.FinishedAt) || observed.Before(observedFrom) || !observed.Before(until) {
		return zero, invalidManagedPostgresRollbackFence()
	}
	return ManagedPostgresRollbackFenceReadback{PostgresRollbackFencedPair: confirmed, GrantRevision: grant.Revision,
		PreflightEvidence: preflight, Route: route, ConfigSHA256: saved.Current.ConfigSHA256, ObservedAt: observed}, nil
}

func inspectManagedPostgresRollbackFencePair(ctx context.Context, engine *backingfence.Executor,
	input ManagedPostgresRollbackFenceInput,
) (PostgresRollbackFencedPair, error) {
	var zero PostgresRollbackFencedPair
	saved := input.Assignment
	retained := managedPostgresRollbackFenceObservation(saved.OriginalFence)
	if err := inspectInterruptedManagedPostgresStartFence(ctx, engine, input.VolumeRoot, saved.Original, retained); err != nil {
		return zero, err
	}
	target := saved.Current.Primary
	observed, err := engine.Inspect(ctx, target)
	if err != nil {
		return zero, err
	}
	storage, err := InspectPostgresRetainedData(ctx, input.VolumeRoot, target)
	if err != nil {
		return zero, err
	}
	return PostgresRollbackFencedPair{Original: retained, OriginalData: saved.Original.PrimaryStorage,
		Candidate: observed, CandidateData: backingchange.PostgresStorageIdentity(storage)}, nil
}

func managedPostgresRollbackFenceObservation(
	fence executionplan.PostgresRollbackFencedRuntime,
) backingfence.Observation {
	return backingfence.Observation{ContainerID: fence.ContainerID, StartedAt: fence.StartedAt,
		FinishedAt: fence.FinishedAt, Status: backingfence.Exited, RestartDisabled: true}
}

func matchesManagedPostgresRollbackFencePair(
	saved executionplan.ManagedPostgresRollbackAssignment,
	observed PostgresRollbackFencedPair,
) bool {
	current := saved.Current.Primary
	return sameManagedPostgresCleanupFence(
		managedPostgresRollbackFenceObservation(saved.OriginalFence),
		observed.Original,
	) &&
		observed.OriginalData == saved.Original.PrimaryStorage &&
		observed.CandidateData == saved.Current.PrimaryStorage &&
		observed.Candidate.ContainerID == current.ContainerID &&
		observed.Candidate.StartedAt.Equal(current.StartedAt) &&
		(observed.Candidate.Status == backingfence.Running || observed.Candidate.Status == backingfence.Exited &&
			observed.Candidate.Fenced() && observed.Candidate.ExitCode == 0)
}

func managedPostgresRollbackFenceProxy(saved executionplan.ManagedPostgresRollbackAssignment) backingproxy.Selection {
	current, original := saved.Current, saved.Original.Primary
	return backingproxy.Selection{ProjectID: current.Primary.ProjectID, EnvironmentID: current.Primary.EnvironmentID,
		Proxy: backingproxy.Runtime(current.Proxy), Destination: backingproxy.Runtime{ContainerID: original.ContainerID,
			ImageID: original.ImageID, StartedAt: original.StartedAt, ServiceID: original.ServiceID, ComposeName: original.ComposeName,
			AppliedPlanID: original.AppliedPlanID, RenderGeneration: original.RenderGeneration}, DestinationEndpointID: saved.Original.PrimaryEndpointID,
		ConsumerNetwork: backingproxy.Network(current.ConsumerNetwork), ConsumerEndpointID: current.ConsumerEndpointID,
		ConsumerIP: current.ConsumerIP, UpstreamNetwork: backingproxy.Network(current.UpstreamNetwork)}
}

func invalidManagedPostgresRollbackFence() error {
	return errs.New(
		errs.KindStateConflict,
		"Managed PostgreSQL rollback fence requires its exact retained original, approved current primary and unchanged endpoint",
	)
}
