package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
)

type postgresConsumedEnableOriginalPolicyEffects struct {
	inspect  func(context.Context, bool) (executionplan.PostgresRollbackStartedRuntime, error)
	update   func(context.Context, string, backingchange.RestartPolicy) error
	approved backingchange.RestartPolicy
}

func restoreConsumedEnableOriginalPolicy(ctx context.Context, input PostgresConsumedEnableOriginalPolicyInput,
	admit AdmitPostgresConsumedEnableOriginalPolicy, effects postgresConsumedEnableOriginalPolicyEffects,
) (PostgresConsumedEnableOriginalPolicyReadback, error) {
	var zero PostgresConsumedEnableOriginalPolicyReadback
	before, err := inspectConsumedEnableOriginalPolicy(ctx, input, effects, false, input.RunningRecordedAt)
	if err != nil {
		return zero, err
	}
	grant, err := admit(ctx, before)
	if err != nil {
		return zero, err
	}
	if !validConsumedEnableOriginalPolicyGrant(input, effects.approved, grant) ||
		!grant.Replay && grant.AdmittedAt.Before(before.ObservedAt) {
		return zero, invalidPostgresConsumedEnableOriginal()
	}
	if !grant.Replay {
		dispatch, cancel := context.WithDeadline(ctx, grant.ExpiresAt)
		defer cancel()
		current, err := inspectConsumedEnableOriginalPolicy(dispatch, input, effects, false, grant.AdmittedAt)
		if err != nil {
			return zero, err
		}
		if err := dispatch.Err(); err != nil {
			return zero, err
		}
		// A failed response can follow a successful update. Inspect only.
		_ = effects.update(dispatch, current.Original.ContainerID, grant.Policy)
	}
	return readConsumedEnableOriginalPolicy(ctx, input, effects, grant)
}

func readConsumedEnableOriginalPolicy(ctx context.Context, input PostgresConsumedEnableOriginalPolicyInput,
	effects postgresConsumedEnableOriginalPolicyEffects, grant PostgresConsumedEnableOriginalPolicyGrant,
) (PostgresConsumedEnableOriginalPolicyReadback, error) {
	if !validConsumedEnableOriginalPolicyGrant(input, effects.approved, grant) {
		return PostgresConsumedEnableOriginalPolicyReadback{}, invalidPostgresConsumedEnableOriginal()
	}
	seen, err := inspectConsumedEnableOriginalPolicy(ctx, input, effects, true, grant.AdmittedAt)
	if err != nil {
		return PostgresConsumedEnableOriginalPolicyReadback{}, err
	}
	return PostgresConsumedEnableOriginalPolicyReadback{PostgresConsumedEnableOriginalPolicyObservation: seen,
		Policy: grant.Policy, ActionRevision: grant.Revision}, nil
}

func inspectConsumedEnableOriginalPolicy(ctx context.Context, input PostgresConsumedEnableOriginalPolicyInput,
	effects postgresConsumedEnableOriginalPolicyEffects, restored bool, earliest time.Time,
) (PostgresConsumedEnableOriginalPolicyObservation, error) {
	observed, err := effects.inspect(ctx, restored)
	if err != nil {
		return PostgresConsumedEnableOriginalPolicyObservation{}, err
	}
	if err := ctx.Err(); err != nil {
		return PostgresConsumedEnableOriginalPolicyObservation{}, err
	}
	at := time.Now().UTC()
	if observed != input.Serving.Original || at.Before(earliest) {
		return PostgresConsumedEnableOriginalPolicyObservation{}, invalidPostgresConsumedEnableOriginal()
	}
	return PostgresConsumedEnableOriginalPolicyObservation{RunningRevision: input.RunningRevision, Original: observed,
		CandidateAbsent: true, ObservedAt: at}, nil
}

func validConsumedEnableOriginalPolicyGrant(
	input PostgresConsumedEnableOriginalPolicyInput,
	approved backingchange.RestartPolicy,
	grant PostgresConsumedEnableOriginalPolicyGrant,
) bool {
	return activePostgresRollbackRestartPolicy(approved) && grant.Policy == approved &&
		grant.RunningRevision == input.RunningRevision &&
		grant.Revision > grant.RunningRevision &&
		!grant.AdmittedAt.Before(input.RunningRecordedAt) &&
		!grant.AdmittedAt.After(time.Now()) &&
		grant.ExpiresAt.After(grant.AdmittedAt)
}
