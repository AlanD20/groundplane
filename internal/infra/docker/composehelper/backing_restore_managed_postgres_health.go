package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

type ManagedPostgresRestoreHealthInput struct {
	Bound        executionplan.BoundBackingChange
	Attempt      workexecution.Attempt
	RuntimeInput []byte
	VolumeRoot   string
}

// VerifyServingManagedPostgresRestore checks the exact candidate before and
// after its read-only PostgreSQL probe. The proxy must remain on the reviewed
// private bridge. The caller verifies the active route separately.
func VerifyServingManagedPostgresRestore(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresRestoreHealthInput,
	started StartedPostgresRestore,
) (ServingPostgresRestore, error) {
	if ctx == nil {
		return ServingPostgresRestore{}, invalidPostgresRestoreEnable()
	}
	ctx, cancel := context.WithDeadline(ctx, input.Attempt.Deadline)
	defer cancel()
	return observeServingManagedPostgresRestore(ctx, commands, input, started)
}

// VerifyInterruptedManagedPostgresRestore only observes a candidate that
// started in time and whose switch was already committed. The caller sets a
// bounded inspection deadline independent of the closed forward window.
func VerifyInterruptedManagedPostgresRestore(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresRestoreHealthInput,
	started StartedPostgresRestore,
) (ServingPostgresRestore, error) {
	return verifyInterruptedManagedPostgresCandidate(ctx, commands, input, started, backingchange.VerifyServing, 5)
}

// VerifyInterruptedManagedPostgresSwitch observes the exact candidate from a
// pending SwitchEndpoint without authorizing database or proxy actions.
func VerifyInterruptedManagedPostgresSwitch(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresRestoreHealthInput,
	started StartedPostgresRestore,
) (ServingPostgresRestore, error) {
	return verifyInterruptedManagedPostgresCandidate(ctx, commands, input, started, backingchange.SwitchEndpoint, 4)
}

func verifyInterruptedManagedPostgresCandidate(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresRestoreHealthInput,
	started StartedPostgresRestore,
	step backingchange.Step,
	receipts int,
) (ServingPostgresRestore, error) {
	progress := input.Bound.Cutover
	if ctx == nil || len(progress.Receipts) != receipts || progress.Pending == nil ||
		progress.Pending.Step != step || input.Bound.PendingGrantRevision <= 0 ||
		input.Bound.StartedPostgresCandidate == nil || *input.Bound.StartedPostgresCandidate != started {
		return ServingPostgresRestore{}, invalidPostgresRestoreEnable()
	}
	if _, bounded := ctx.Deadline(); !bounded {
		return ServingPostgresRestore{}, invalidPostgresRestoreEnable()
	}
	return observeServingManagedPostgresRestore(ctx, commands, input, started)
}

func observeServingManagedPostgresRestore(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresRestoreHealthInput,
	started StartedPostgresRestore,
) (ServingPostgresRestore, error) {
	var zero ServingPostgresRestore
	bound, attempt := input.Bound, input.Attempt
	if ctx == nil || commands == nil || !matchesManagedPostgresRestoreAttempt(bound, attempt) ||
		started.StartedAt.Before(*attempt.StartedAt) || !started.StartedAt.Before(attempt.Deadline) ||
		executionplan.ValidateManagedPostgresCandidateNetwork(started, *bound.ManagedEndpoint) != nil ||
		bound.StartedPostgresCandidate != nil && *bound.StartedPostgresCandidate != started {
		return zero, invalidPostgresRestoreEnable()
	}
	candidate := started.Prepared
	if len(bound.Cutover.Receipts) != 0 {
		generation, err := candidate.Generation()
		verified := bound.Cutover.Receipts[0]
		if err != nil || verified.Observed != generation || verified.Proof != generation.Runtime {
			return zero, invalidPostgresRestoreEnable()
		}
	}
	spec, err := openManagedPostgresCandidateRuntime(bound, input.RuntimeInput, input.VolumeRoot, candidate)
	if err != nil {
		return zero, err
	}
	if !spec.service.GetHasHealthcheck() {
		return zero, invalidPostgresRestoreEnable()
	}
	localCommands := postgresRollbackAgentRunner{Runner: commands}
	return verifyManagedPostgresHealthyCandidate(
		ctx,
		localCommands,
		started,
		func(ctx context.Context) (string, error) {
			if err := verifyManagedPostgresCandidateInputs(ctx, localCommands, spec, bound, input.RuntimeInput, input.VolumeRoot, candidate); err != nil {
				return "", err
			}
			if err := verifyManagedPostgresStartBridge(ctx, localCommands, spec.network, *bound.ManagedPostgresPriorTopology(), &started); err != nil {
				return "", err
			}
			actual, err := readManagedPostgresStartedContainer(ctx, localCommands, candidate.ContainerID)
			if err != nil {
				return "", err
			}
			current, err := actual.evidence(
				spec,
				candidate,
				*bound.ManagedEndpoint,
				started.StartedAt,
				attempt.Deadline,
				time.Now(),
			)
			if err != nil || current != started {
				return "", postgresRestoreStartUncertain()
			}
			if actual.State.Health == nil {
				return "", postgresRestoreUnhealthy()
			}
			return actual.State.Health.Status, nil
		},
	)
}

func verifyManagedPostgresHealthyCandidate(ctx context.Context, commands runner.Runner, started StartedPostgresRestore,
	observe func(context.Context) (string, error),
) (ServingPostgresRestore, error) {
	var zero ServingPostgresRestore
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		status, err := observe(ctx)
		if err != nil {
			return zero, err
		}
		switch status {
		case "healthy":
			proof, err := probeServingPostgresRestore(ctx, commands, started)
			if err != nil {
				return zero, err
			}
			status, err = observe(ctx)
			if err != nil {
				return zero, err
			}
			if status != "healthy" {
				return zero, postgresRestoreStartUncertain()
			}
			if err := ctx.Err(); err != nil {
				return zero, err
			}
			proof.VerifiedAt = time.Now().UTC()
			return proof, nil
		case "starting":
		default:
			return zero, postgresRestoreUnhealthy()
		}
		select {
		case <-ctx.Done():
			return zero, ctx.Err()
		case <-ticker.C:
		}
	}
}
