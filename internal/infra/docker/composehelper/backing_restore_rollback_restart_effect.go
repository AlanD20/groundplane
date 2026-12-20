package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
)

type postgresRollbackRestartEffects struct {
	inspect func(context.Context, bool) (PostgresRollbackRestartObservation, error)
	update  func(context.Context, string, backingchange.RestartPolicy) error
}

func restorePostgresRollbackRestartPolicy(
	ctx context.Context,
	authority PostgresRollbackRestartAuthority,
	policy backingchange.RestartPolicy,
	admit AdmitPostgresRollbackRestartPolicy,
	docker postgresRollbackRestartEffects,
) (PostgresRollbackRestartReadback, error) {
	var zero PostgresRollbackRestartReadback
	disabled := backingchange.RestartPolicy{Name: "no"}
	before, err := docker.inspect(ctx, false)
	if err != nil {
		return zero, err
	}
	if !matchesPostgresRollbackRestartObservation(authority, disabled, before) {
		return zero, invalidPostgresRollbackRestartPolicy()
	}
	grant, err := admit(ctx, before, policy)
	if err != nil {
		return zero, err
	}
	if !validPostgresRollbackRestartGrant(ctx, authority, policy, grant) || grant.AdmittedAt.Before(before.ObservedAt) {
		return zero, invalidPostgresRollbackRestartPolicy()
	}
	if !grant.Replay {
		current, err := docker.inspect(ctx, false)
		if err != nil {
			return zero, err
		}
		if !matchesPostgresRollbackRestartObservation(authority, disabled, current) ||
			current.ObservedAt.Before(grant.AdmittedAt) {
			return zero, invalidPostgresRollbackRestartPolicy()
		}
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		// The daemon may commit despite a lost reply. Read back once and let
		// the next admission lookup reconcile without repeating the update.
		_ = docker.update(ctx, current.Original.ContainerID, grant.ApprovedPolicy)
	}
	seen, err := docker.inspect(ctx, true)
	if err != nil {
		return zero, err
	}
	return postgresRollbackRestartReadback(authority, grant, seen)
}

func validPostgresRollbackRestartGrant(
	ctx context.Context,
	authority PostgresRollbackRestartAuthority,
	policy backingchange.RestartPolicy,
	grant PostgresRollbackRestartGrant,
) bool {
	deadline, bounded := ctx.Deadline()
	return bounded && grant.ServingRevision == authority.Receipt.Revision && grant.Revision > grant.ServingRevision &&
		grant.ApprovedPolicy == policy && !grant.AdmittedAt.Before(authority.Receipt.RecordedAt) &&
		!grant.AdmittedAt.After(time.Now()) && grant.AdmittedAt.Before(deadline)
}

func postgresRollbackRestartReadback(authority PostgresRollbackRestartAuthority, grant PostgresRollbackRestartGrant,
	seen PostgresRollbackRestartObservation,
) (PostgresRollbackRestartReadback, error) {
	if seen.ObservedAt.Before(grant.AdmittedAt) ||
		!matchesPostgresRollbackRestartObservation(authority, grant.ApprovedPolicy, seen) {
		return PostgresRollbackRestartReadback{}, invalidPostgresRollbackRestartPolicy()
	}
	return PostgresRollbackRestartReadback{PostgresRollbackRestartObservation: seen, GrantRevision: grant.Revision}, nil
}

func matchesPostgresRollbackRestartObservation(
	authority PostgresRollbackRestartAuthority,
	policy backingchange.RestartPolicy,
	seen PostgresRollbackRestartObservation,
) bool {
	return seen.Original == authority.Started.Original && seen.Candidate == authority.Started.Candidate &&
		seen.Policy == policy &&
		!seen.ObservedAt.Before(authority.Receipt.RecordedAt)
}
