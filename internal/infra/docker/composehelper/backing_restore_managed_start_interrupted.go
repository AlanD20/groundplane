package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingproxy"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type InterruptedManagedPostgresRestoreStartInput struct {
	Start         ManagedPostgresRestoreStartInput
	Replacement   workexecution.Identity
	Admission     ManagedPostgresRestoreStartAdmission
	OriginalFence backingfence.Observation
}

// ObserveInterruptedManagedPostgresRestoreStart accounts for a consumed
// dispatch from the same host's previous Agent. The caller authenticates the
// replacement and holds the local Backing lifecycle claim. The caller's
// context bounds inspection, while the actual Start must have happened before
// the original attempt expired.
func ObserveInterruptedManagedPostgresRestoreStart(ctx context.Context, commands runner.Runner,
	input InterruptedManagedPostgresRestoreStartInput,
) (_ StartedPostgresRestore, resultErr error) {
	var zero StartedPostgresRestore
	if ctx == nil || commands == nil {
		return zero, invalidInterruptedManagedPostgresRestoreStart()
	}
	if _, bounded := ctx.Deadline(); !bounded || ctx.Err() != nil {
		return zero, invalidInterruptedManagedPostgresRestoreStart()
	}
	spec, err := openInterruptedManagedPostgresRestoreStart(input)
	if err != nil {
		return zero, err
	}
	start := input.Start
	engine, err := backingfence.New(start.VolumeRoot)
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := engine.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	local := postgresRollbackAgentRunner{Runner: commands}
	authority, prior := *start.Bound.ManagedEndpoint, *start.Bound.ManagedPostgresPriorTopology()
	readCandidate := func(ctx context.Context) (StartedPostgresRestore, error) {
		if err := verifyManagedPostgresCandidateInputs(ctx, local, spec, start.Bound, start.RuntimeInput, start.VolumeRoot, start.Candidate); err != nil {
			return zero, err
		}
		return inspectManagedPostgresStartedContainer(ctx, local, spec, start.Candidate, authority,
			input.Admission.AdmittedAt, start.Attempt.Deadline)
	}
	if absent := start.Bound.ManagedPredecessorAbsence; absent != nil {
		return readInterruptedManagedPostgresRestoreStart(ctx, interruptedManagedPostgresStartChecks{
			fence: context.Context.Err,
			candidate: func(ctx context.Context) (StartedPostgresRestore, error) {
				started, err := readCandidate(ctx)
				if err != nil {
					return zero, err
				}
				if err := engine.ProveMissingManagedStartedPostgres(ctx, commands, *absent, start.Bound.Plan, authority, start.Bound.Runtime, started,
					backingchange.RestartPolicy{Name: "no"}, authority.Transition.Before.Generation); err != nil {
					return zero, err
				}
				return started, nil
			},
		})
	}
	proxy, err := backingproxy.New(commands)
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := proxy.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	return readInterruptedManagedPostgresRestoreStart(ctx, interruptedManagedPostgresStartChecks{
		fence: func(ctx context.Context) error {
			return inspectInterruptedManagedPostgresStartFence(
				ctx,
				engine,
				start.VolumeRoot,
				prior,
				input.OriginalFence,
			)
		},
		candidate: readCandidate,
		route: func(ctx context.Context, started StartedPostgresRestore) error {
			if err := verifyManagedPostgresStartProxy(ctx, proxy, start.Bound.Plan, authority, prior); err != nil {
				return err
			}
			return verifyManagedPostgresStartBridge(ctx, local, spec.network, prior, &started)
		},
	})
}

func openInterruptedManagedPostgresRestoreStart(
	input InterruptedManagedPostgresRestoreStartInput,
) (dormantPostgresSpec, error) {
	var zero dormantPostgresSpec
	start, admission, replacement := input.Start, input.Admission, input.Replacement
	bound, forward := start.Bound, start.Attempt
	if forward.Validate() != nil || replacement.Validate() != nil || replacement.Executor != workexecution.Agent ||
		replacement.HostID != forward.Executor.HostID || replacement.Generation <= forward.Executor.Generation ||
		!admission.Replay || admission.AdmittedAt.Location() != time.UTC || !matchesManagedPostgresRestoreAttempt(bound, forward) ||
		len(
			bound.Cutover.Receipts,
		) != 3 || bound.Cutover.Pending == nil || *bound.Cutover.Pending != admission.Effect ||
		bound.PendingGrantRevision != admission.GrantRevision || bound.VerifiedPostgresCandidate == nil ||
		*bound.VerifiedPostgresCandidate != start.Candidate || bound.StartedPostgresCandidate != nil ||
		bound.StartedPostgresDispatchRevision != 0 {
		return zero, invalidInterruptedManagedPostgresRestoreStart()
	}
	if bound.ManagedPredecessorAbsence != nil {
		if bound.ManagedPredecessor != nil || input.OriginalFence != (backingfence.Observation{}) {
			return zero, invalidInterruptedManagedPostgresRestoreStart()
		}
	} else if bound.ManagedPredecessor == nil || !matchesInterruptedManagedPostgresStartFence(
		*bound.ManagedPredecessor, input.OriginalFence, admission.AdmittedAt,
	) {
		return zero, invalidInterruptedManagedPostgresRestoreStart()
	}
	return openManagedPostgresRestoreStart(start, admission)
}

func matchesInterruptedManagedPostgresStartFence(
	prior backingchange.ManagedPostgresTopology,
	observed backingfence.Observation,
	admittedAt time.Time,
) bool {
	return observed.ContainerID == prior.Primary.ContainerID && observed.Status == backingfence.Exited &&
		observed.Fenced() &&
		observed.StartedAt.Equal(prior.Primary.StartedAt) &&
		observed.ExitCode == 0 &&
		!observed.FinishedAt.After(admittedAt)
}

func inspectInterruptedManagedPostgresStartFence(ctx context.Context, engine *backingfence.Executor, volumeRoot string,
	prior backingchange.ManagedPostgresTopology, expected backingfence.Observation,
) error {
	actual, err := engine.Inspect(ctx, prior.Primary)
	if err != nil {
		return err
	}
	if actual.ContainerID != expected.ContainerID || actual.Status != expected.Status ||
		actual.RestartDisabled != expected.RestartDisabled ||
		!actual.StartedAt.Equal(expected.StartedAt) ||
		!actual.FinishedAt.Equal(expected.FinishedAt) ||
		actual.ExitCode != expected.ExitCode {
		return invalidInterruptedManagedPostgresRestoreStart()
	}
	storage, err := InspectPostgresRetainedData(ctx, volumeRoot, prior.Primary)
	if err != nil {
		return err
	}
	if backingchange.PostgresStorageIdentity(storage) != prior.PrimaryStorage {
		return invalidInterruptedManagedPostgresRestoreStart()
	}
	return nil
}

type interruptedManagedPostgresStartChecks struct {
	fence     func(context.Context) error
	candidate func(context.Context) (StartedPostgresRestore, error)
	route     func(context.Context, StartedPostgresRestore) error
}

func readInterruptedManagedPostgresRestoreStart(
	ctx context.Context,
	checks interruptedManagedPostgresStartChecks,
) (StartedPostgresRestore, error) {
	var zero StartedPostgresRestore
	if err := checks.fence(ctx); err != nil {
		return zero, err
	}
	started, err := checks.candidate(ctx)
	if err != nil {
		return zero, err
	}
	if checks.route != nil {
		if err := checks.route(ctx, started); err != nil {
			return zero, err
		}
	}
	confirmed, err := checks.candidate(ctx)
	if err != nil {
		return zero, err
	}
	if confirmed != started {
		return zero, invalidInterruptedManagedPostgresRestoreStart()
	}
	if err := checks.fence(ctx); err != nil {
		return zero, err
	}
	return confirmed, ctx.Err()
}

func invalidInterruptedManagedPostgresRestoreStart() error {
	return errs.New(
		errs.KindStateConflict,
		"interrupted Managed PostgreSQL restore requires the original start dispatch and exact running candidate",
	)
}
