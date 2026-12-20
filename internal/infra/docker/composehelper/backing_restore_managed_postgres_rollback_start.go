package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingproxy"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type ManagedPostgresRollbackOriginalStartGrant struct {
	Effect     backingchange.RollbackEffect
	Revision   int64
	AdmittedAt time.Time
	Replay     bool
	Takeover   *executionplan.ManagedPostgresRollbackStartTakeoverScope
}

type ManagedPostgresRollbackOriginalStartReadback struct {
	Fenced           PostgresRollbackFencedPair
	GrantRevision    int64
	OriginalTopology backingchange.ManagedPostgresTopology
	Route            backingendpoint.ManagedObservation
	ConfigSHA256     string
	ObservedAt       time.Time
}

// StartManagedPostgresRollbackOriginal starts just the retained original with
// restart still disabled and Envoy still pointed at the fenced candidate. The
// caller authenticates the grant and holds the exact rollback lifecycle claim.
// A replay only reads an already running process admitted by the same grant.
func StartManagedPostgresRollbackOriginal(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresRollbackFenceInput,
	originalApplied []byte,
	grant ManagedPostgresRollbackOriginalStartGrant,
) (ManagedPostgresRollbackOriginalStartReadback, error) {
	var zero ManagedPostgresRollbackOriginalStartReadback
	if ctx == nil || commands == nil || ctx.Err() != nil {
		return zero, invalidManagedPostgresRollbackOriginalStart()
	}
	if _, bounded := ctx.Deadline(); !bounded || !time.Now().Before(input.Attempt.Deadline) {
		return zero, invalidManagedPostgresRollbackOriginalStart()
	}
	spec, err := openManagedPostgresRollbackOriginalStart(input, originalApplied, grant)
	if err != nil {
		return zero, err
	}
	ctx, cancel := context.WithDeadline(ctx, input.Attempt.Deadline)
	defer cancel()
	return withManagedPostgresRollbackOriginalStart(
		ctx,
		commands,
		input,
		spec,
		input.Attempt.Deadline,
		func(effects managedPostgresRollbackOriginalStartEffects) (ManagedPostgresRollbackOriginalStartReadback, error) {
			return startManagedPostgresRollbackOriginal(ctx, input, grant, effects)
		},
	)
}

func withManagedPostgresRollbackOriginalStart(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresRollbackFenceInput,
	spec dormantPostgresSpec,
	stoppedUntil time.Time,
	run func(managedPostgresRollbackOriginalStartEffects) (ManagedPostgresRollbackOriginalStartReadback, error),
) (_ ManagedPostgresRollbackOriginalStartReadback, resultErr error) {
	var zero ManagedPostgresRollbackOriginalStartReadback
	saved := input.Assignment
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
	host := managedPostgresRecoveryOriginalHost{
		topology:       saved.Original,
		previousExitAt: saved.OriginalFence.FinishedAt,
		spec:           spec,
		commands:       local,
	}
	readRoute := func(ctx context.Context, original *StartedPostgresRestore) (backingendpoint.ManagedObservation, error) {
		if err := verifyManagedPostgresStartBridge(ctx, local, spec.network, saved.Current, original); err != nil {
			return backingendpoint.ManagedObservation{}, err
		}
		return proxy.Inspect(ctx, managedPostgresRollbackFenceProxy(saved), saved.Authority.Reverse)
	}
	return run(managedPostgresRollbackOriginalStartEffects{
		stopped: func(ctx context.Context) (ManagedPostgresRollbackOriginalReadback, error) {
			return verifyManagedPostgresRollbackOriginalWithin(
				ctx,
				input,
				stoppedUntil,
				managedPostgresRollbackOriginalReads{
					pair: func(ctx context.Context) (PostgresRollbackFencedPair, error) {
						return inspectManagedPostgresRollbackFencePair(ctx, engine, input)
					},
					route: func(ctx context.Context) (backingendpoint.ManagedObservation, error) { return readRoute(ctx, nil) },
					artifact: func(ctx context.Context) error {
						return inspectManagedPostgresRollbackOriginalArtifact(ctx, local, saved, spec)
					},
				},
			)
		},
		start: func(ctx context.Context) error {
			if saved.ForwardPlan.Operation == backingchange.ChangeRuntime {
				if err := attachManagedRollbackOriginal(ctx, local, saved, func() error {
					pair, err := inspectManagedPostgresRollbackFencePair(ctx, engine, input)
					if err != nil {
						return err
					}
					if !matchesManagedPostgresRollbackFencePair(saved, pair) ||
						!sameManagedPostgresCleanupFence(
							managedPostgresRollbackFenceObservation(saved.Fenced.Candidate),
							pair.Candidate,
						) {
						return invalidManagedPostgresRollbackOriginalStart()
					}
					route, err := readRoute(ctx, nil)
					if err != nil || route != saved.Fenced.Route {
						return invalidManagedPostgresRollbackOriginalStart()
					}
					return ctx.Err()
				}); err != nil {
					return err
				}
			}
			return host.start(ctx)
		},
		managedPostgresRollbackOriginalStartReads: managedPostgresRollbackOriginalStartReads{
			running: func(ctx context.Context) (backingchange.ManagedPostgresTopology, error) {
				return inspectManagedPostgresRollbackOriginalStarted(ctx, host, engine, input)
			},
			candidateFenced: func(ctx context.Context) error {
				return inspectInterruptedManagedPostgresStartFence(ctx, engine, input.VolumeRoot, saved.Current,
					managedPostgresRollbackFenceObservation(saved.Fenced.Candidate))
			},
			route: readRoute,
		},
	})
}

func openManagedPostgresRollbackOriginalStart(input ManagedPostgresRollbackFenceInput, raw []byte,
	grant ManagedPostgresRollbackOriginalStartGrant,
) (dormantPostgresSpec, error) {
	var zero dormantPostgresSpec
	saved, attempt := input.Assignment, input.Attempt
	now := time.Now()
	if grant.Takeover != nil || saved.Fenced == nil || saved.OriginalVerified == nil ||
		saved.OriginalVerificationRevision != saved.CheckpointRevision ||
		grant.Revision <= saved.OriginalVerificationRevision ||
		grant.AdmittedAt.Location() != time.UTC ||
		grant.AdmittedAt.IsZero() ||
		grant.AdmittedAt.Before(saved.OriginalVerified.ObservedAt) ||
		grant.AdmittedAt.After(now) ||
		!grant.AdmittedAt.Before(attempt.Deadline) {
		return zero, invalidManagedPostgresRollbackOriginalStart()
	}
	effect, err := executionplan.ManagedPostgresRollbackEnableEffect(saved)
	if err != nil || effect != grant.Effect {
		return zero, invalidManagedPostgresRollbackOriginalStart()
	}
	return openManagedPostgresRollbackStartArtifact(input, raw)
}

func openManagedPostgresRollbackStartArtifact(
	input ManagedPostgresRollbackFenceInput,
	raw []byte,
) (dormantPostgresSpec, error) {
	wire, err := executionplan.EncodeManagedPostgresRollbackAssignment(input.Attempt, input.Assignment)
	if err != nil {
		return dormantPostgresSpec{}, err
	}
	clear(wire.GetManagedPostgresRollback())
	return openManagedPostgresRollbackOriginalArtifact(input, raw)
}

type managedPostgresRollbackOriginalStartEffects struct {
	managedPostgresRollbackOriginalStartReads
	stopped func(context.Context) (ManagedPostgresRollbackOriginalReadback, error)
	start   func(context.Context) error
}

type managedPostgresRollbackOriginalStartReads struct {
	running         func(context.Context) (backingchange.ManagedPostgresTopology, error)
	candidateFenced func(context.Context) error
	route           func(context.Context, *StartedPostgresRestore) (backingendpoint.ManagedObservation, error)
}

func startManagedPostgresRollbackOriginal(ctx context.Context, input ManagedPostgresRollbackFenceInput,
	grant ManagedPostgresRollbackOriginalStartGrant, effects managedPostgresRollbackOriginalStartEffects,
) (ManagedPostgresRollbackOriginalStartReadback, error) {
	var zero ManagedPostgresRollbackOriginalStartReadback
	saved, verified := input.Assignment, input.Assignment.OriginalVerified
	var startErr error
	if !grant.Replay {
		stopped, err := effects.stopped(ctx)
		if err != nil {
			return zero, err
		}
		if stopped.FenceRevision != saved.FenceRevision || stopped.FenceProof != saved.FenceProof ||
			stopped.OriginalImageID != verified.OriginalImageID || stopped.OriginalArtifactSHA256 != verified.OriginalArtifactSHA256 ||
			stopped.ConfigSHA256 != saved.Current.ConfigSHA256 || stopped.Route != verified.Route || stopped.ObservedAt.Before(grant.AdmittedAt) ||
			ctx.Err() != nil {
			return zero, invalidManagedPostgresRollbackOriginalStart()
		}
		// Docker can start the process before its reply is lost. No retry is
		// issued here. Only the exact post-start observation proves the effect.
		startErr = effects.start(ctx)
	}
	readback, err := readManagedPostgresRollbackOriginalStarted(
		ctx,
		input,
		grant,
		grant.AdmittedAt,
		input.Attempt.Deadline,
		effects.managedPostgresRollbackOriginalStartReads,
	)
	if err != nil {
		return zero, errs.WrapJoined(errs.KindStateConflict, startErr, err)
	}
	return readback, nil
}

func readManagedPostgresRollbackOriginalStarted(
	ctx context.Context,
	input ManagedPostgresRollbackFenceInput,
	grant ManagedPostgresRollbackOriginalStartGrant,
	observedFrom, until time.Time,
	read managedPostgresRollbackOriginalStartReads,
) (ManagedPostgresRollbackOriginalStartReadback, error) {
	var zero ManagedPostgresRollbackOriginalStartReadback
	saved := input.Assignment
	if err := read.candidateFenced(ctx); err != nil {
		return zero, err
	}
	started, err := read.running(ctx)
	if err != nil {
		return zero, err
	}
	if !matchesManagedPostgresRollbackOriginalStarted(input, grant, started) {
		return zero, invalidManagedPostgresRollbackOriginalStart()
	}
	route, err := read.route(ctx, &StartedPostgresRestore{
		Prepared:  executionplan.DormantBackingCandidate{ContainerID: started.Primary.ContainerID},
		StartedAt: started.Primary.StartedAt, EndpointID: started.PrimaryEndpointID,
	})
	if err != nil {
		return zero, err
	}
	if route != saved.OriginalVerified.Route || !route.Converged(saved.Current.Route.Generation) {
		return zero, invalidManagedPostgresRollbackOriginalStart()
	}
	confirmed, err := read.running(ctx)
	if err != nil {
		return zero, err
	}
	if err := read.candidateFenced(ctx); err != nil {
		return zero, err
	}
	at := time.Now().UTC()
	if confirmed != started || at.Before(confirmed.Primary.StartedAt) || at.Before(observedFrom) || !at.Before(until) ||
		ctx.Err() != nil {
		return zero, invalidManagedPostgresRollbackOriginalStart()
	}
	confirmed.ObservedAt = at
	fenced := saved.Fenced
	return ManagedPostgresRollbackOriginalStartReadback{
		Fenced: PostgresRollbackFencedPair{
			Original:     managedPostgresRollbackFenceObservation(fenced.Original),
			OriginalData: fenced.Original.Storage,
			Candidate: managedPostgresRollbackFenceObservation(
				fenced.Candidate,
			),
			CandidateData: fenced.Candidate.Storage,
		},
		OriginalTopology: confirmed,
		GrantRevision:    grant.Revision,
		Route:            route,
		ConfigSHA256:     saved.Current.ConfigSHA256,
		ObservedAt:       at,
	}, nil
}

func matchesManagedPostgresRollbackOriginalStarted(input ManagedPostgresRollbackFenceInput,
	grant ManagedPostgresRollbackOriginalStartGrant, current backingchange.ManagedPostgresTopology,
) bool {
	until := input.Attempt.Deadline
	if grant.Takeover != nil {
		until = grant.Takeover.Recovery.ExpiresAt
	}
	return !current.Primary.StartedAt.Before(grant.AdmittedAt) && current.Primary.StartedAt.Before(until) &&
		matchesManagedPostgresRollbackOriginalRuntime(input, current)
}

func matchesManagedPostgresRollbackOriginalRuntime(
	input ManagedPostgresRollbackFenceInput,
	current backingchange.ManagedPostgresTopology,
) bool {
	saved := input.Assignment
	expected, candidate := saved.Original, saved.Fenced.Candidate
	restart := backingchange.RestartPolicy{Name: "no"}
	if !current.ObservedAt.IsZero() || current.Primary.RestartPolicy != restart || current.Validate() != nil ||
		!current.Primary.StartedAt.After(
			candidate.FinishedAt,
		) || current.PrimaryEndpointID == saved.Original.PrimaryEndpointID ||
		current.PrimaryEndpointID == saved.Current.PrimaryEndpointID {
		return false
	}
	expected.Primary.StartedAt, expected.Primary.RestartPolicy = current.Primary.StartedAt, restart
	expected.PrimaryEndpointID, expected.ObservedAt = current.PrimaryEndpointID, time.Time{}
	return expected == current
}

func inspectManagedPostgresRollbackOriginalStarted(
	ctx context.Context,
	host managedPostgresRecoveryOriginalHost,
	engine *backingfence.Executor,
	input ManagedPostgresRollbackFenceInput,
) (backingchange.ManagedPostgresTopology, error) {
	var zero backingchange.ManagedPostgresTopology
	current := input.Assignment.Original
	target := current.Primary
	hash, err := dormantPostgresConfigHash(ctx, host.commands, host.spec)
	if err != nil {
		return zero, err
	}
	actual, err := readManagedPostgresStartedContainer(ctx, host.commands, target.ContainerID)
	if err != nil {
		return zero, err
	}
	endpoint, ok := host.selectedPrivateEndpoint(actual, true)
	if !ok || !matchesPostgresRestoreContainer(actual.dormantPostgresContainer, host.spec, target.ContainerID, hash) {
		return zero, invalidManagedPostgresRollbackOriginalStart()
	}
	if err := verifyPostgresRestoreAttachments(ctx, host.commands, host.spec, target.ContainerID); err != nil {
		return zero, err
	}
	current.Primary.StartedAt, current.Primary.RestartPolicy = actual.State.StartedAt.UTC(), backingchange.RestartPolicy{
		Name: "no",
	}
	current.PrimaryEndpointID, current.ObservedAt = endpoint.EndpointID, time.Time{}
	if !matchesManagedPostgresRollbackOriginalRuntime(input, current) {
		return zero, invalidManagedPostgresRollbackOriginalStart()
	}
	observed, err := engine.Inspect(ctx, current.Primary)
	if err != nil {
		return zero, err
	}
	if observed.ContainerID != target.ContainerID || observed.Status != backingfence.Running ||
		!observed.RestartDisabled ||
		!observed.StartedAt.Equal(current.Primary.StartedAt) {
		return zero, invalidManagedPostgresRollbackOriginalStart()
	}
	storage, err := InspectPostgresRetainedData(ctx, input.VolumeRoot, current.Primary)
	if err != nil {
		return zero, err
	}
	if backingchange.PostgresStorageIdentity(storage) != current.PrimaryStorage {
		return zero, invalidManagedPostgresRollbackOriginalStart()
	}
	if err := ensurePostgresSocketVolume(ctx, host.commands, host.spec.socket, false); err != nil {
		return zero, err
	}
	return current, nil
}

func invalidManagedPostgresRollbackOriginalStart() error {
	return errs.New(
		errs.KindStateConflict,
		"Managed PostgreSQL rollback Start requires the exact retained original, stopped replacement and unchanged proxy route",
	)
}
