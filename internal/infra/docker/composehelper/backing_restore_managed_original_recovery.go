package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingproxy"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type ManagedPostgresRecoveryOriginalInput struct {
	Retirement      FencedManagedPostgresDormantCleanupInput
	Retired         ManagedPostgresDormantCleanupReadback
	RetiredRevision int64
	PrimaryArtifact []byte
	Actor           workexecution.Identity // current process, which may replay an older Start
}

type ManagedPostgresRecoveryOriginalPreflight struct {
	RetiredRevision  int64
	ForwardAttemptID string
	Replacement      workexecution.Identity
	FenceRevision    int64
	PhaseRevision    int64
	OriginalFence    backingfence.Observation
	PrimaryStorage   backingchange.PostgresStorageIdentity
	ObservedAt       time.Time
}

type ManagedPostgresRecoveryOriginalGrant struct {
	Preflight  ManagedPostgresRecoveryOriginalPreflight
	Revision   int64
	AdmittedAt time.Time
	ExpiresAt  time.Time
	Replay     bool
}

type ManagedPostgresRecoveryOriginalReadback struct {
	RetiredRevision     int64
	StartRevision       int64
	Topology            backingchange.ManagedPostgresTopology
	Evidence            workexecution.Input
	ServerVersion       string
	PostmasterStartedAt time.Time
}

type AdmitManagedPostgresRecoveryOriginal func(context.Context, ManagedPostgresRecoveryOriginalPreflight) (ManagedPostgresRecoveryOriginalGrant, error)

// StartManagedPostgresRecoveryOriginal starts only the retained original with
// a fresh recovery grant. The caller holds the local lifecycle claim through
// proof and publication. The original remains restart-disabled at this stage.
func StartManagedPostgresRecoveryOriginal(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresRecoveryOriginalInput,
	admit AdmitManagedPostgresRecoveryOriginal,
) (ManagedPostgresRecoveryOriginalReadback, error) {
	if admit == nil || input.Actor != input.Retirement.Replacement {
		return ManagedPostgresRecoveryOriginalReadback{}, invalidManagedPostgresRecoveryOriginal()
	}
	return runManagedPostgresRecoveryOriginal(
		ctx,
		commands,
		input,
		func(ctx context.Context, effects managedPostgresRecoveryOriginalEffects) (ManagedPostgresRecoveryOriginalReadback, error) {
			return startManagedPostgresRecoveryOriginal(ctx, input, effects, admit)
		},
	)
}

// ObserveManagedPostgresRecoveryOriginal accounts for the consumed start of
// the exact original. The earlier dispatch window stays binding on replay.
func ObserveManagedPostgresRecoveryOriginal(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresRecoveryOriginalInput,
	grant ManagedPostgresRecoveryOriginalGrant,
) (ManagedPostgresRecoveryOriginalReadback, error) {
	return runManagedPostgresRecoveryOriginal(
		ctx,
		commands,
		input,
		func(ctx context.Context, effects managedPostgresRecoveryOriginalEffects) (ManagedPostgresRecoveryOriginalReadback, error) {
			if !grant.Replay || !validManagedPostgresRecoveryOriginalGrant(input, grant, time.Now()) {
				return ManagedPostgresRecoveryOriginalReadback{}, invalidManagedPostgresRecoveryOriginal()
			}
			return effects.running(ctx, grant)
		},
	)
}

type managedPostgresRecoveryOriginalEffects struct {
	stopped func(context.Context) error
	start   func(context.Context) error
	running func(context.Context, ManagedPostgresRecoveryOriginalGrant) (ManagedPostgresRecoveryOriginalReadback, error)
}

func startManagedPostgresRecoveryOriginal(ctx context.Context, input ManagedPostgresRecoveryOriginalInput,
	effects managedPostgresRecoveryOriginalEffects, admit AdmitManagedPostgresRecoveryOriginal,
) (ManagedPostgresRecoveryOriginalReadback, error) {
	var zero ManagedPostgresRecoveryOriginalReadback
	if err := effects.stopped(ctx); err != nil {
		return zero, err
	}
	preflight := managedPostgresRecoveryOriginalPreflight(input, time.Now().UTC())
	grant, err := admit(ctx, preflight)
	if err != nil {
		return zero, err
	}
	if grant.Replay || grant.Preflight != preflight ||
		!validManagedPostgresRecoveryOriginalGrant(input, grant, time.Now()) || !time.Now().Before(grant.ExpiresAt) {
		return zero, invalidManagedPostgresRecoveryOriginal()
	}
	dispatch, cancel := context.WithDeadline(ctx, grant.ExpiresAt)
	defer cancel()
	if err := effects.stopped(dispatch); err != nil {
		return zero, err
	}
	if err := dispatch.Err(); err != nil {
		return zero, err
	}
	// Docker can apply Start before losing its reply. Read the one captured
	// process and never reissue Start.
	startErr := effects.start(dispatch)
	observed, err := effects.running(ctx, grant)
	if err != nil && startErr != nil {
		return zero, errs.WrapJoined(errs.KindStateConflict, startErr, err)
	}
	return observed, err
}

func runManagedPostgresRecoveryOriginal(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresRecoveryOriginalInput,
	run func(context.Context, managedPostgresRecoveryOriginalEffects) (ManagedPostgresRecoveryOriginalReadback, error),
) (_ ManagedPostgresRecoveryOriginalReadback, resultErr error) {
	var zero ManagedPostgresRecoveryOriginalReadback
	if ctx == nil || commands == nil || ctx.Err() != nil {
		return zero, invalidManagedPostgresRecoveryOriginal()
	}
	if _, bounded := ctx.Deadline(); !bounded {
		return zero, invalidManagedPostgresRecoveryOriginal()
	}
	retirement := input.Retirement
	if input.Actor.Validate() != nil || input.Actor.Executor != workexecution.Agent ||
		input.Actor.HostID != retirement.Replacement.HostID ||
		input.Actor != retirement.Replacement && input.Actor.Generation <= retirement.Replacement.Generation {
		return zero, invalidManagedPostgresRecoveryOriginal()
	}
	spec, err := openManagedPostgresDormantCleanup(retirement.ManagedPostgresDormantCleanupInput, &retirement)
	if err != nil {
		return zero, err
	}
	if !validManagedPostgresRecoveryRetirement(input, time.Now()) {
		return zero, invalidManagedPostgresRecoveryOriginal()
	}
	topology := *retirement.Bound.ManagedPredecessor
	socket, err := openManagedPostgresRecoveryOriginalSocket(topology, input.PrimaryArtifact)
	if err != nil {
		return zero, err
	}
	observer, err := localPostgresRollbackObserver(input.Actor.AgentID, retirement.VolumeRoot)
	if err != nil {
		return zero, err
	}
	fence, err := backingfence.New(retirement.VolumeRoot)
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := fence.Close(); err != nil {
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
	host := managedPostgresRecoveryOriginalHost{
		input:          input,
		previousExitAt: retirement.OriginalFence.FinishedAt,
		spec:           spec,
		topology:       topology,
		commands: postgresRollbackAgentRunner{
			Runner: commands,
		},
		fence:    fence,
		proxy:    proxy,
		observer: observer,
		socket:   socket,
	}
	return run(
		ctx,
		managedPostgresRecoveryOriginalEffects{stopped: host.stopped, start: host.start, running: host.running},
	)
}

func validManagedPostgresRecoveryRetirement(input ManagedPostgresRecoveryOriginalInput, now time.Time) bool {
	scope, read := input.Retirement, input.Retired
	return read.retired() && read.VerifiedRevision == scope.VerifiedRevision &&
		read.FenceRevision == scope.FenceRevision &&
		read.PhaseRevision == scope.PhaseRevision &&
		read.CleanupRevision > scope.PhaseRevision &&
		input.RetiredRevision > read.CleanupRevision &&
		validManagedPostgresDormantCleanupObservation(
			scope.ManagedPostgresDormantCleanupInput,
			read.ManagedPostgresDormantCleanupObservation,
			&scope,
		) &&
		!read.ObservedAt.After(now)
}

func managedPostgresRecoveryOriginalPreflight(
	input ManagedPostgresRecoveryOriginalInput,
	at time.Time,
) ManagedPostgresRecoveryOriginalPreflight {
	scope := input.Retirement
	return ManagedPostgresRecoveryOriginalPreflight{
		RetiredRevision:  input.RetiredRevision,
		ForwardAttemptID: scope.Forward.ID,
		Replacement:      scope.Replacement,
		FenceRevision:    scope.FenceRevision,
		PhaseRevision:    scope.PhaseRevision,
		OriginalFence:    scope.OriginalFence,
		PrimaryStorage:   scope.Bound.ManagedPredecessor.PrimaryStorage,
		ObservedAt:       at,
	}
}

func validManagedPostgresRecoveryOriginalGrant(
	input ManagedPostgresRecoveryOriginalInput,
	grant ManagedPostgresRecoveryOriginalGrant,
	now time.Time,
) bool {
	preflight := grant.Preflight
	return grant.Revision > input.RetiredRevision &&
		preflight == managedPostgresRecoveryOriginalPreflight(input, preflight.ObservedAt) &&
		managedPostgresRecoveryInstant(preflight.ObservedAt) &&
		!preflight.ObservedAt.Before(input.Retired.ObservedAt) &&
		managedPostgresRecoveryInstant(grant.AdmittedAt) &&
		!grant.AdmittedAt.Before(preflight.ObservedAt) &&
		!grant.AdmittedAt.After(now) &&
		managedPostgresRecoveryInstant(grant.ExpiresAt) &&
		grant.ExpiresAt.After(grant.AdmittedAt) &&
		grant.ExpiresAt.Sub(grant.AdmittedAt) <= executionplan.ManagedPostgresDormantCleanupWindow
}

func managedPostgresRecoveryInstant(at time.Time) bool {
	return at.Location() == time.UTC && at.UnixNano() > 0 && at.Equal(time.Unix(0, at.UnixNano()))
}

func invalidManagedPostgresRecoveryOriginal() error {
	return errs.New(
		errs.KindStateConflict,
		"Managed PostgreSQL recovery requires the exact retired candidate, retained original and unchanged proxy",
	)
}
