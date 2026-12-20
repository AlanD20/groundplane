package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type managedPostgresRestartPolicyEffects struct {
	inspect func(context.Context) (ManagedPostgresRestartPolicyObservation, error)
	update  func(context.Context, string, backingchange.RestartPolicy) error
}

func restoreManagedPostgresRestartPolicy(ctx context.Context, input ManagedPostgresRestartPolicyInput,
	admit AdmitManagedPostgresRestartPolicy, docker managedPostgresRestartPolicyEffects,
) (ManagedPostgresRestartPolicyReadback, error) {
	var zero ManagedPostgresRestartPolicyReadback
	disabled, approved := backingchange.RestartPolicy{Name: "no"}, input.ApprovedPolicy
	before, err := docker.inspect(ctx)
	if err != nil {
		return zero, err
	}
	if !matchesManagedPostgresRestartObservation(input, before) ||
		before.Policy != disabled && before.Policy != approved {
		return zero, invalidManagedPostgresRestartPolicy()
	}
	grant, err := admit(ctx, before, approved)
	if err != nil {
		return zero, err
	}
	deadline, bounded := ctx.Deadline()
	if !bounded || ctx.Err() != nil || grant.SwitchRevision != input.SwitchRevision ||
		grant.Revision <= grant.SwitchRevision ||
		grant.ApprovedPolicy != approved ||
		grant.AdmittedAt.IsZero() ||
		grant.AdmittedAt.Location() != time.UTC ||
		grant.AdmittedAt.Before(input.Switch.ObservedAt) ||
		grant.AdmittedAt.After(time.Now()) ||
		!grant.AdmittedAt.Before(deadline) ||
		grant.ExpiresAt.Location() != time.UTC ||
		!grant.ExpiresAt.After(grant.AdmittedAt) ||
		grant.ExpiresAt.Sub(grant.AdmittedAt) > 2*time.Minute {
		return zero, invalidManagedPostgresRestartPolicy()
	}
	var updateErr error
	if !grant.Replay {
		if before.Policy != disabled || grant.AdmittedAt.Before(before.Serving.ObservedAt) ||
			!time.Now().Before(grant.ExpiresAt) {
			return zero, invalidManagedPostgresRestartPolicy()
		}
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, grant.ExpiresAt)
		defer cancel()
		current, err := docker.inspect(ctx)
		if err != nil {
			return zero, err
		}
		if !matchesManagedPostgresRestartObservation(input, current) || current.Policy != disabled ||
			current.Serving.ObservedAt.Before(grant.AdmittedAt) {
			return zero, invalidManagedPostgresRestartPolicy()
		}
		if err := ctx.Err(); err != nil || !time.Now().Before(grant.ExpiresAt) {
			return zero, invalidManagedPostgresRestartPolicy()
		}
		// Docker may commit an update whose reply is lost. No retry is
		// issued here. Only the exact post-update readback can settle it.
		updateErr = docker.update(ctx, current.Serving.Candidate.Prepared.ContainerID, grant.ApprovedPolicy)
	}
	after, err := docker.inspect(ctx)
	if err != nil {
		return zero, errs.WrapJoined(errs.KindRequestFailed, updateErr, err)
	}
	if !matchesManagedPostgresRestartObservation(input, after) || after.Policy != approved ||
		after.Serving.ObservedAt.Before(grant.AdmittedAt) || ctx.Err() != nil {
		return zero, errs.WrapJoined(errs.KindStateConflict, updateErr, invalidManagedPostgresRestartPolicy())
	}
	return ManagedPostgresRestartPolicyReadback{
		ManagedPostgresRestartPolicyObservation: after,
		GrantRevision:                           grant.Revision,
	}, nil
}

func matchesManagedPostgresRestartObservation(
	input ManagedPostgresRestartPolicyInput,
	seen ManagedPostgresRestartPolicyObservation,
) bool {
	serving, original := seen.Serving, input.Serving
	return serving.Validate() == nil && serving.Candidate == original.Candidate &&
		serving.ServerVersion == original.ServerVersion &&
		serving.PostmasterStartedAt.Equal(original.PostmasterStartedAt) &&
		!serving.ObservedAt.Before(original.ObservedAt) &&
		seen.Endpoint == input.Switch.Observation &&
		seen.ConfigSHA256 == input.Switch.ConfigSHA256
}
