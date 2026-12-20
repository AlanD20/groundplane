package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

type PostgresConsumedEnableOriginalPolicyInput struct {
	Original          PostgresConsumedEnableOriginalInput
	Start             PostgresConsumedEnableOriginalGrant
	Serving           PostgresConsumedEnableOriginalServing
	RunningRevision   int64
	RunningRecordedAt time.Time
}

type PostgresConsumedEnableOriginalPolicyObservation struct {
	RunningRevision int64
	Original        executionplan.PostgresRollbackStartedRuntime
	CandidateAbsent bool
	ObservedAt      time.Time
}

type PostgresConsumedEnableOriginalPolicyGrant struct {
	RunningRevision int64
	Revision        int64
	Policy          backingchange.RestartPolicy
	AdmittedAt      time.Time
	ExpiresAt       time.Time
	Replay          bool
}

type PostgresConsumedEnableOriginalPolicyReadback struct {
	PostgresConsumedEnableOriginalPolicyObservation
	ActionRevision int64
	Policy         backingchange.RestartPolicy
}

type AdmitPostgresConsumedEnableOriginalPolicy func(context.Context, PostgresConsumedEnableOriginalPolicyObservation) (PostgresConsumedEnableOriginalPolicyGrant, error)

// RestoreConsumedEnableOriginalPolicy applies the exact reviewed policy to an
// already serving primary after a separately committed Controller admission.
func RestoreConsumedEnableOriginalPolicy(
	ctx context.Context,
	taskRunner runner.Runner,
	input PostgresConsumedEnableOriginalPolicyInput,
	admit AdmitPostgresConsumedEnableOriginalPolicy,
) (PostgresConsumedEnableOriginalPolicyReadback, error) {
	if admit == nil {
		return PostgresConsumedEnableOriginalPolicyReadback{}, invalidPostgresConsumedEnableOriginal()
	}
	return runConsumedEnableOriginalPolicy(
		ctx,
		taskRunner,
		input,
		func(effects postgresConsumedEnableOriginalPolicyEffects) (PostgresConsumedEnableOriginalPolicyReadback, error) {
			return restoreConsumedEnableOriginalPolicy(ctx, input, admit, effects)
		},
	)
}

// ObserveConsumedEnableOriginalPolicy proves an already applied policy without
// restoring it again or starting any runtime.
func ObserveConsumedEnableOriginalPolicy(
	ctx context.Context,
	taskRunner runner.Runner,
	input PostgresConsumedEnableOriginalPolicyInput,
	grant PostgresConsumedEnableOriginalPolicyGrant,
) (PostgresConsumedEnableOriginalPolicyReadback, error) {
	if !grant.Replay {
		return PostgresConsumedEnableOriginalPolicyReadback{}, invalidPostgresConsumedEnableOriginal()
	}
	return runConsumedEnableOriginalPolicy(
		ctx,
		taskRunner,
		input,
		func(effects postgresConsumedEnableOriginalPolicyEffects) (PostgresConsumedEnableOriginalPolicyReadback, error) {
			return readConsumedEnableOriginalPolicy(ctx, input, effects, grant)
		},
	)
}

func runConsumedEnableOriginalPolicy(
	ctx context.Context,
	taskRunner runner.Runner,
	input PostgresConsumedEnableOriginalPolicyInput,
	run func(postgresConsumedEnableOriginalPolicyEffects) (PostgresConsumedEnableOriginalPolicyReadback, error),
) (readback PostgresConsumedEnableOriginalPolicyReadback, resultErr error) {
	if !validPostgresConsumedEnableOriginalPolicyInput(ctx, input) {
		return readback, invalidPostgresConsumedEnableOriginal()
	}
	_, resultErr = runPostgresConsumedEnableOriginal(
		ctx,
		taskRunner,
		input.Original,
		func(ctx context.Context, effects postgresConsumedEnableOriginalEffects) (PostgresConsumedEnableOriginalServing, error) {
			var err error
			if !activePostgresRollbackRestartPolicy(effects.approvedPolicy) ||
				input.Serving.StableAlias != effects.stableAlias ||
				input.Serving.NetworkName != effects.networkName {
				return PostgresConsumedEnableOriginalServing{}, invalidPostgresConsumedEnableOriginal()
			}
			readback, err = run(postgresConsumedEnableOriginalPolicyEffects{
				inspect: func(ctx context.Context, restored bool) (executionplan.PostgresRollbackStartedRuntime, error) {
					return effects.inspectPolicyRuntime(ctx, input.Start, restored)
				},
				update: func(ctx context.Context, id string, policy backingchange.RestartPolicy) error {
					return updatePostgresRollbackRestartPolicy(ctx, taskRunner, id, policy)
				},
				approved: effects.approvedPolicy,
			})
			return PostgresConsumedEnableOriginalServing{}, err
		},
	)
	if resultErr != nil {
		return PostgresConsumedEnableOriginalPolicyReadback{}, resultErr
	}
	return readback, nil
}

func validPostgresConsumedEnableOriginalPolicyInput(
	ctx context.Context,
	input PostgresConsumedEnableOriginalPolicyInput,
) bool {
	if !validPostgresConsumedEnableOriginalGrant(ctx, input.Original, input.Start) {
		return false
	}
	serving, original := input.Serving, input.Original.Retirement.Inspection.Original
	return input.RunningRevision > input.Start.Revision && serving.RetiredRevision == input.Original.RetiredRevision &&
		serving.StartRevision == input.Start.Revision && serving.CandidateAbsent && serving.ServingPrimary &&
		serving.Original.ContainerID == original.ContainerID && serving.Original.Storage == original.Data &&
		serving.Original.StartedAt.After(input.Start.AdmittedAt) && !serving.PostmasterStartedAt.IsZero() &&
		!serving.PostmasterStartedAt.Before(serving.Original.StartedAt.Truncate(time.Microsecond)) &&
		!serving.ObservedAt.Before(
			serving.PostmasterStartedAt,
		) && !input.RunningRecordedAt.Before(serving.ObservedAt) &&
		!input.RunningRecordedAt.After(time.Now())
}
