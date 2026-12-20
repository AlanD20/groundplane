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

type ManagedPostgresRecoveryOriginalPolicyInput struct {
	Original        ManagedPostgresRecoveryOriginalInput
	Start           ManagedPostgresRecoveryOriginalGrant
	Running         ManagedPostgresRecoveryOriginalReadback
	RunningRevision int64
	Actor           workexecution.Identity
}

type ManagedPostgresRecoveryOriginalPolicyObservation struct {
	RunningRevision     int64
	Actor               workexecution.Identity
	Topology            backingchange.ManagedPostgresTopology
	Evidence            workexecution.Input
	ServerVersion       string
	PostmasterStartedAt time.Time
}

type ManagedPostgresRecoveryOriginalPolicyGrant struct {
	RunningRevision int64
	Actor           workexecution.Identity
	RunningEvidence workexecution.Input
	Revision        int64
	Policy          backingchange.RestartPolicy
	AdmittedAt      time.Time
	ExpiresAt       time.Time
	Replay          bool
}

type ManagedPostgresRecoveryOriginalPolicyReadback struct {
	ManagedPostgresRecoveryOriginalPolicyObservation
	ActionRevision int64
}

type AdmitManagedPostgresRecoveryOriginalPolicy func(context.Context, ManagedPostgresRecoveryOriginalPolicyObservation) (ManagedPostgresRecoveryOriginalPolicyGrant, error)

// RestoreManagedPostgresRecoveryOriginalPolicy attests the exact recovered
// primary before and after restoring only its captured Docker restart policy.
// The caller authenticates the grant and holds the local lifecycle claim.
func RestoreManagedPostgresRecoveryOriginalPolicy(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresRecoveryOriginalPolicyInput,
	admit AdmitManagedPostgresRecoveryOriginalPolicy,
) (_ ManagedPostgresRecoveryOriginalPolicyReadback, resultErr error) {
	var zero ManagedPostgresRecoveryOriginalPolicyReadback
	if ctx == nil || commands == nil || admit == nil || ctx.Err() != nil {
		return zero, invalidManagedPostgresRecoveryOriginalPolicy()
	}
	if _, bounded := ctx.Deadline(); !bounded {
		return zero, invalidManagedPostgresRecoveryOriginalPolicy()
	}
	original := input.Original
	scope := original.Retirement
	spec, err := openManagedPostgresDormantCleanup(scope.ManagedPostgresDormantCleanupInput, &scope)
	if err != nil {
		return zero, err
	}
	if !validManagedPostgresRecoveryOriginalPolicyInput(input, time.Now()) {
		return zero, invalidManagedPostgresRecoveryOriginalPolicy()
	}
	prior := *scope.Bound.ManagedPredecessor
	socket, err := openManagedPostgresRecoveryOriginalSocket(prior, original.PrimaryArtifact)
	if err != nil {
		return zero, err
	}
	observer, err := localPostgresRollbackObserver(input.Actor.AgentID, scope.VolumeRoot)
	if err != nil {
		return zero, err
	}
	fence, err := backingfence.New(scope.VolumeRoot)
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
		input:          original,
		previousExitAt: scope.OriginalFence.FinishedAt,
		spec:           spec,
		topology:       prior,
		commands: postgresRollbackAgentRunner{
			Runner: commands,
		},
		fence:    fence,
		proxy:    proxy,
		observer: observer,
		socket:   socket,
	}
	return restoreManagedPostgresRecoveryOriginalPolicy(ctx, input, admit, managedPostgresRecoveryOriginalPolicyEffects{
		inspect: func(ctx context.Context) (ManagedPostgresRecoveryOriginalPolicyObservation, error) {
			return inspectManagedPostgresRecoveryOriginalPolicy(ctx, host, input)
		},
		update: func(ctx context.Context, id string, policy backingchange.RestartPolicy) error {
			return updatePostgresRollbackRestartPolicy(ctx, commands, id, policy)
		},
	})
}

func validManagedPostgresRecoveryOriginalPolicyInput(
	input ManagedPostgresRecoveryOriginalPolicyInput,
	now time.Time,
) bool {
	original, running := input.Original, input.Running
	scope, actor := original.Retirement, input.Actor
	startActor := scope.Replacement
	if actor.Validate() != nil || actor.Executor != workexecution.Agent || actor.HostID != startActor.HostID ||
		actor != startActor && actor.Generation <= startActor.Generation ||
		!validManagedPostgresRecoveryRetirement(
			original,
			now,
		) || !validManagedPostgresRecoveryOriginalGrant(original, input.Start, now) ||
		input.RunningRevision <= input.Start.Revision || running.StartRevision != input.Start.Revision ||
		running.RetiredRevision != original.RetiredRevision || running.ServerVersion == "" {
		return false
	}
	prior, recovered := *scope.Bound.ManagedPredecessor, running.Topology
	approved := prior.Primary.RestartPolicy
	disabled := backingchange.RestartPolicy{Name: "no"}
	if approved != disabled && !activePostgresRollbackRestartPolicy(approved) ||
		recovered.Primary.RestartPolicy != disabled ||
		recovered.Primary.StartedAt.Before(input.Start.AdmittedAt) ||
		!recovered.Primary.StartedAt.Before(input.Start.ExpiresAt) ||
		!recovered.Primary.StartedAt.After(scope.OriginalFence.FinishedAt) ||
		recovered.ObservedAt.After(now) ||
		!managedPostgresRecoveryInstant(running.PostmasterStartedAt) ||
		running.PostmasterStartedAt.Before(recovered.Primary.StartedAt.Truncate(time.Microsecond)) ||
		running.PostmasterStartedAt.After(recovered.ObservedAt) {
		return false
	}
	prior.Primary.StartedAt, prior.Primary.RestartPolicy = recovered.Primary.StartedAt, disabled
	prior.PrimaryEndpointID, prior.ObservedAt = recovered.PrimaryEndpointID, recovered.ObservedAt
	evidence, err := recovered.Reference(scope.Forward.Input.ID)
	return prior == recovered && err == nil && evidence == running.Evidence
}

type managedPostgresRecoveryOriginalPolicyEffects struct {
	inspect func(context.Context) (ManagedPostgresRecoveryOriginalPolicyObservation, error)
	update  func(context.Context, string, backingchange.RestartPolicy) error
}

func restoreManagedPostgresRecoveryOriginalPolicy(ctx context.Context, input ManagedPostgresRecoveryOriginalPolicyInput,
	admit AdmitManagedPostgresRecoveryOriginalPolicy, effects managedPostgresRecoveryOriginalPolicyEffects,
) (ManagedPostgresRecoveryOriginalPolicyReadback, error) {
	var zero ManagedPostgresRecoveryOriginalPolicyReadback
	disabled := backingchange.RestartPolicy{Name: "no"}
	approved := input.Original.Retirement.Bound.ManagedPredecessor.Primary.RestartPolicy
	before, err := effects.inspect(ctx)
	if err != nil {
		return zero, err
	}
	if !matchesManagedPostgresRecoveryOriginalPolicy(input, before, approved) {
		return zero, invalidManagedPostgresRecoveryOriginalPolicy()
	}
	grant, err := admit(ctx, before)
	if err != nil {
		return zero, err
	}
	if !validManagedPostgresRecoveryOriginalPolicyGrant(
		input,
		grant,
		approved,
		before.Topology.ObservedAt,
		time.Now(),
	) ||
		ctx.Err() != nil {
		return zero, invalidManagedPostgresRecoveryOriginalPolicy()
	}
	var updateErr error
	if !grant.Replay && approved != disabled {
		if before.Topology.Primary.RestartPolicy != disabled {
			return zero, invalidManagedPostgresRecoveryOriginalPolicy()
		}
		dispatch, cancel := context.WithDeadline(ctx, grant.ExpiresAt)
		defer cancel()
		current, err := effects.inspect(dispatch)
		if err != nil {
			return zero, err
		}
		if !matchesManagedPostgresRecoveryOriginalPolicy(input, current, approved) ||
			current.Topology.Primary.RestartPolicy != disabled ||
			current.Topology.ObservedAt.Before(before.Topology.ObservedAt) ||
			dispatch.Err() != nil {
			return zero, invalidManagedPostgresRecoveryOriginalPolicy()
		}
		updateErr = effects.update(dispatch, current.Topology.Primary.ContainerID, approved)
	}
	after, err := effects.inspect(ctx)
	if err != nil {
		return zero, errs.WrapJoined(errs.KindRequestFailed, updateErr, err)
	}
	if !matchesManagedPostgresRecoveryOriginalPolicy(input, after, approved) ||
		after.Topology.Primary.RestartPolicy != approved ||
		after.Topology.ObservedAt.Before(before.Topology.ObservedAt) ||
		ctx.Err() != nil {
		return zero, errs.WrapJoined(errs.KindStateConflict, updateErr, invalidManagedPostgresRecoveryOriginalPolicy())
	}
	return ManagedPostgresRecoveryOriginalPolicyReadback{ManagedPostgresRecoveryOriginalPolicyObservation: after,
		ActionRevision: grant.Revision}, nil
}

func validManagedPostgresRecoveryOriginalPolicyGrant(input ManagedPostgresRecoveryOriginalPolicyInput,
	grant ManagedPostgresRecoveryOriginalPolicyGrant, approved backingchange.RestartPolicy, inspectedAt, now time.Time,
) bool {
	return grant.RunningRevision == input.RunningRevision && grant.Revision > grant.RunningRevision &&
		grant.Actor == input.Actor &&
		grant.RunningEvidence == input.Running.Evidence &&
		grant.Policy == approved &&
		managedPostgresRecoveryInstant(grant.AdmittedAt) &&
		!grant.AdmittedAt.Before(input.Running.Topology.ObservedAt) &&
		!grant.AdmittedAt.After(now) &&
		managedPostgresRecoveryInstant(grant.ExpiresAt) &&
		grant.ExpiresAt.After(grant.AdmittedAt) &&
		grant.ExpiresAt.Sub(grant.AdmittedAt) <= executionplan.ManagedPostgresDormantCleanupWindow &&
		(grant.Replay || !grant.AdmittedAt.Before(inspectedAt) && now.Before(grant.ExpiresAt))
}

func matchesManagedPostgresRecoveryOriginalPolicy(input ManagedPostgresRecoveryOriginalPolicyInput,
	observed ManagedPostgresRecoveryOriginalPolicyObservation, approved backingchange.RestartPolicy,
) bool {
	recovered, current := input.Running.Topology, observed.Topology
	policy := current.Primary.RestartPolicy
	if observed.RunningRevision != input.RunningRevision || observed.Actor != input.Actor ||
		observed.ServerVersion != input.Running.ServerVersion || !observed.PostmasterStartedAt.Equal(input.Running.PostmasterStartedAt) ||
		policy != approved && policy != (backingchange.RestartPolicy{Name: "no"}) ||
		current.ObservedAt.Before(recovered.ObservedAt) {
		return false
	}
	recovered.ObservedAt, recovered.Primary.RestartPolicy = current.ObservedAt, policy
	evidence, err := current.Reference(input.Original.Retirement.Forward.Input.ID)
	return recovered == current && err == nil && evidence == observed.Evidence
}

func invalidManagedPostgresRecoveryOriginalPolicy() error {
	return errs.New(
		errs.KindStateConflict,
		"Managed PostgreSQL recovery restart policy requires the exact serving original, retired candidate and unchanged endpoint",
	)
}
