package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type PostgresReplicationSlotInput struct {
	Attempt                 workexecution.Attempt
	Plan                    backingchange.Plan
	Cutover                 backingchange.Cutover
	Source                  PostgresReplicationRuntime
	VolumeRoot              string
	SlotNonce               [16]byte
	MaximumRetainedWALBytes int64
}

type PostgresReplicationSlotIntent = backingchange.PostgresReplicationSlotIntent
type PostgresReplicationSlotPreflight = backingchange.PostgresReplicationSlotPreflight
type PostgresReplicationSlotGrant = backingchange.PostgresReplicationSlotGrant

type PostgresReplicationSlotReceipt = backingchange.PostgresReplicationSlotReceipt

// AdmitPostgresReplicationSlot must durably record positive absence and admit
// one slot creation for the current attempt under the Backing lifecycle claim.
// The Controller must retain the exact preflight and grant across reconnects.
type AdmitPostgresReplicationSlot func(context.Context, PostgresReplicationSlotPreflight) (PostgresReplicationSlotGrant, error)

// PreparePostgresReplicationSlot reserves WAL on the existing primary before
// base-backup seeding. It never fences writers, starts the standby, or promotes.
func PreparePostgresReplicationSlot(ctx context.Context, taskRunner runner.Runner, input PostgresReplicationSlotInput,
	admit AdmitPostgresReplicationSlot,
) (PostgresReplicationSlotReceipt, error) {
	if admit == nil {
		return PostgresReplicationSlotReceipt{}, invalidReplicationProbe()
	}
	return runPostgresReplicationSlot(
		ctx,
		taskRunner,
		input,
		func(ctx context.Context, intent PostgresReplicationSlotIntent,
			effects postgresReplicationSlotEffects,
		) (PostgresReplicationSlotReceipt, error) {
			return preparePostgresReplicationSlot(ctx, input.Attempt, intent, admit, effects)
		},
	)
}

// ReconcilePostgresReplicationSlot verifies the exact already-admitted slot.
// An absent or unusable slot is unresolved and never authorizes another create.
func ReconcilePostgresReplicationSlot(ctx context.Context, taskRunner runner.Runner, input PostgresReplicationSlotInput,
	grant PostgresReplicationSlotGrant,
) (PostgresReplicationSlotReceipt, error) {
	return runPostgresReplicationSlot(
		ctx,
		taskRunner,
		input,
		func(ctx context.Context, intent PostgresReplicationSlotIntent,
			effects postgresReplicationSlotEffects,
		) (PostgresReplicationSlotReceipt, error) {
			return reconcilePostgresReplicationSlot(ctx, input.Attempt, intent, grant, effects)
		},
	)
}

func runPostgresReplicationSlot(
	ctx context.Context,
	taskRunner runner.Runner,
	input PostgresReplicationSlotInput,
	run func(context.Context, PostgresReplicationSlotIntent, postgresReplicationSlotEffects) (PostgresReplicationSlotReceipt, error),
) (_ PostgresReplicationSlotReceipt, resultErr error) {
	intent, err := input.intent()
	if err != nil || ctx == nil || taskRunner == nil {
		return PostgresReplicationSlotReceipt{}, invalidReplicationProbe()
	}
	ctx, cancel := context.WithDeadline(ctx, input.Attempt.Deadline)
	defer cancel()
	ctx, limit := context.WithTimeout(ctx, 30*time.Second)
	defer limit()
	executor, err := backingfence.New(input.VolumeRoot)
	if err != nil {
		return PostgresReplicationSlotReceipt{}, err
	}
	defer func() {
		if err := executor.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	attest := func(ctx context.Context) error {
		return attestPostgresSlotSource(ctx, taskRunner, input, executor.Inspect)
	}
	effects := postgresReplicationSlotEffects{
		inspect: func(ctx context.Context) (postgresReplicationSlotObservation, error) {
			return observePostgresReplicationSlot(ctx, taskRunner, input.Source.Target.ContainerID, intent.Slot, attest)
		},
		create: func(ctx context.Context) error {
			return createPostgresReplicationSlot(
				ctx,
				taskRunner,
				input.Source.Target.ContainerID,
				intent.Slot,
				input.Attempt.Deadline,
			)
		},
	}
	return run(ctx, intent, effects)
}

func (input PostgresReplicationSlotInput) intent() (PostgresReplicationSlotIntent, error) {
	attempt, source, plan := input.Attempt, input.Source, input.Plan
	target := source.Target
	physical, err := SealPostgresReplicationRuntime(
		source.Generation.Runtime.ID,
		target,
		source.Data,
		source.ConfigHash,
	)
	if err != nil || physical != source.Generation || plan.Operation != backingchange.ChangeRuntime ||
		input.Cutover.Validate(plan) != nil || input.Cutover.Plan != attempt.Input || input.Cutover.Pending == nil ||
		plan.PriorRuntime == nil ||
		*plan.PriorRuntime != source.Generation.Runtime || plan.PriorVolume != source.Generation.VolumeID ||
		target.ProjectID != plan.BackingProject || target.EnvironmentID != plan.Environment ||
		plan.Mode == backingchange.Direct && target.ServiceID != plan.Service ||
		environmentpath.ValidateRoot(input.VolumeRoot) != nil {
		return PostgresReplicationSlotIntent{}, invalidReplicationProbe()
	}
	return backingchange.NewPostgresReplicationSlotIntent(
		attempt,
		*input.Cutover.Pending,
		physical,
		input.SlotNonce,
		input.MaximumRetainedWALBytes,
	)
}
