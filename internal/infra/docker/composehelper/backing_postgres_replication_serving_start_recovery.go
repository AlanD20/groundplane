package composehelper

import (
	"context"
	"net/netip"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingproxy"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ConfirmInterruptedPostgresReplicationServingStartReady reopens the exact
// never-started container, its storage and the unpublished Managed route.
func ConfirmInterruptedPostgresReplicationServingStartReady(ctx context.Context, commands runner.Runner,
	input PostgresReplicationServingCreateRecoveryInput, creation executionplan.PostgresReplicationServingCreateGrant,
	created executionplan.PostgresReplicationServingCreated,
) error {
	return withInterruptedPostgresServingStart(
		ctx,
		commands,
		input,
		creation,
		created,
		true,
		func(ctx context.Context, commands runner.Runner, spec dormantPostgresSpec, _ *backingproxy.Executor, attest func(context.Context, string) error) error {
			read := func() error {
				candidate := created.Candidate
				networkID := input.Promotion.Fence.Fence.Intent.Binding.Serving.NetworkID
				createdAt, err := inspectPostgresReplicationServingCreated(ctx, commands, input.Managed, spec,
					candidate.ContainerID, networkID, candidate.ConfigSHA256)
				if err != nil || !createdAt.Equal(created.CreatedAt) {
					return invalidReplicationProbe()
				}
				return nil
			}
			if err := read(); err != nil {
				return err
			}
			if err := attest(ctx, "created"); err != nil {
				return err
			}
			return read()
		},
	)
}

// StartInterruptedPostgresReplicationServingCandidate may start the exact
// dormant container once under a fresh grant. An inherited grant only
// observes that its admitted boot now serves the promoted database timeline.
func StartInterruptedPostgresReplicationServingCandidate(ctx context.Context, commands runner.Runner,
	input PostgresReplicationServingCreateRecoveryInput, creation executionplan.PostgresReplicationServingCreateGrant,
	grant executionplan.PostgresReplicationServingStartGrant,
) (executionplan.PostgresReplicationServingStarted, error) {
	return recoverInterruptedPostgresReplicationServingCandidate(ctx, commands, input, creation, grant, nil)
}

func recoverInterruptedPostgresReplicationServingCandidate(ctx context.Context, commands runner.Runner,
	input PostgresReplicationServingCreateRecoveryInput, creation executionplan.PostgresReplicationServingCreateGrant,
	grant executionplan.PostgresReplicationServingStartGrant,
	confirmEndpoint func(context.Context, runner.Runner, *backingproxy.Executor, StartedPostgresRestore) error,
) (executionplan.PostgresReplicationServingStarted, error) {
	var observation executionplan.PostgresReplicationServingStarted
	fence := input.Promotion.Fence.Fence
	attempt := fence.Probe.Standby.Scope.Attempt
	created, err := grant.Created.Reference(creation, input.Transferred, input.Promotion.Intent.Standby)
	now := time.Now()
	if err != nil || grant.Validate() != nil || grant.CreatedEvidence != created || grant.Effect != creation.Effect ||
		confirmEndpoint != nil && !grant.Replay ||
		grant.AdmittedAt.After(now) || grant.Replay && now.Before(grant.ExpiresAt) ||
		!grant.Replay && (grant.AdmittedAt.Before(attempt.Deadline) || !now.Before(grant.ExpiresAt)) {
		return observation, invalidReplicationProbe()
	}
	err = withInterruptedPostgresServingStart(
		ctx,
		commands,
		input,
		creation,
		grant.Created,
		confirmEndpoint == nil,
		func(ctx context.Context, commands runner.Runner, spec dormantPostgresSpec, proxy *backingproxy.Executor, attest func(context.Context, string) error) error {
			serving := fence.Intent.Binding.Serving
			candidate := grant.Created.Candidate.ContainerID
			shutdown := input.TransferGrant.Shutdown
			read := func(ctx context.Context) (StartedPostgresRestore, error) {
				return inspectPostgresReplicationServingStarted(ctx, commands, spec, input.Managed, serving, grant)
			}
			effects := interruptedPostgresServingStartEffects{
				start: func(ctx context.Context) error {
					return dispatchPostgresReplicationServingStart(
						ctx,
						commands,
						spec,
						input.Managed,
						serving.NetworkID,
						grant,
						attest,
					)
				},
				read: func(ctx context.Context) (StartedPostgresRestore, postgres16protocol.ReplicationIdentity, error) {
					return verifyPostgresReplicationPrimary(ctx, commands, candidate, shutdown.Checkpoint, read)
				},
				confirmRunning: func(ctx context.Context, started StartedPostgresRestore, floor postgres16protocol.ReplicationIdentity) (
					postgres16protocol.ReplicationIdentity, error,
				) {
					var zero postgres16protocol.ReplicationIdentity
					if err := attest(ctx, "running"); err != nil {
						return zero, err
					}
					if confirmEndpoint != nil {
						if err := confirmEndpoint(ctx, commands, proxy, started); err != nil {
							return zero, err
						}
						if err := attest(ctx, "running"); err != nil {
							return zero, err
						}
					}
					latest, identity, err := verifyPostgresReplicationPrimary(ctx, commands, candidate, floor, read)
					if err != nil || latest != started {
						return zero, invalidReplicationProbe()
					}
					if final, err := read(ctx); err != nil || final != started {
						return zero, invalidReplicationProbe()
					}
					return identity, fence.ConfirmClaim(ctx, attempt)
				},
			}
			started, identity, err := recoverPostgresServingStart(ctx, grant, effects)
			if err != nil {
				return err
			}
			address, err := netip.ParseAddr(started.Address)
			if err != nil {
				return invalidReplicationProbe()
			}
			observation = executionplan.PostgresReplicationServingStarted{
				GrantRevision: grant.Revision, CreatedEvidence: created, StartedAt: started.StartedAt, ObservedAt: time.Now().UTC(),
				Network: started.Network, NetworkID: started.NetworkID, EndpointID: started.EndpointID, Address: address, Identity: identity,
			}
			return observation.Validate(grant, shutdown)
		},
	)
	if err != nil {
		return executionplan.PostgresReplicationServingStarted{}, err
	}
	return observation, nil
}

func withInterruptedPostgresServingStart(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationServingCreateRecoveryInput,
	creation executionplan.PostgresReplicationServingCreateGrant,
	created executionplan.PostgresReplicationServingCreated,
	requireOriginalRoute bool,
	run func(context.Context, runner.Runner, dormantPostgresSpec, *backingproxy.Executor, func(context.Context, string) error) error,
) error {
	fence := input.Promotion.Fence.Fence
	storage, err := input.Transferred.Reference(input.TransferGrant)
	if ctx == nil || commands == nil || err != nil || !creation.Replay ||
		creation.Effect != input.Promotion.Intent.Effect ||
		creation.StorageEvidence != storage ||
		creation.StorageRevision != input.StorageRevision ||
		created.Validate(creation, input.Transferred, input.Promotion.Intent.Standby) != nil {
		return invalidReplicationProbe()
	}
	local := postgresRollbackAgentRunner{Runner: commands}
	return withInterruptedPostgresServingRuntime(
		ctx,
		local,
		input,
		func(ctx context.Context, pair postgresReplicationPair, spec dormantPostgresSpec, attestRuntime func(context.Context, string, string) error) (resultErr error) {
			candidate := created.Candidate
			if candidate.ArtifactID != spec.artifact.GetArtifactId() || candidate.LocalImageID != spec.image ||
				candidate.DataDockerName != spec.data.GetDockerName() {
				return invalidReplicationProbe()
			}
			hash, err := dormantPostgresConfigHash(ctx, local, spec)
			if err != nil || hash != candidate.ConfigSHA256 {
				return invalidReplicationProbe()
			}
			var proxy *backingproxy.Executor
			if input.Managed != nil {
				proxy, err = backingproxy.New(commands)
				if err != nil {
					return err
				}
				defer func() {
					if err := proxy.Close(); err != nil {
						resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
					}
				}()
			}
			return run(ctx, local, spec, proxy, func(ctx context.Context, state string) error {
				if err := confirmPostgresReplicationDistinctServingSocket(ctx, local, pair.Source.Target.ContainerID,
					candidate.ContainerID, spec.socket.DockerName()); err != nil {
					return err
				}
				if err := attestRuntime(ctx, candidate.ContainerID, state); err != nil {
					return err
				}
				if err := confirmPostgresReplicationVolumeConsumers(ctx, local, spec.socket.DockerName(), "", candidate.ContainerID, state); err != nil {
					return err
				}
				ids, err := listDormantPostgresContainers(ctx, local, spec)
				if err != nil || len(ids) != 1 || ids[0] != candidate.ContainerID {
					return invalidReplicationProbe()
				}
				if proxy != nil {
					if err := attestInterruptedPostgresServingStartProxy(ctx, local, input, pair, proxy, state,
						candidate.ContainerID, requireOriginalRoute); err != nil {
						return err
					}
				}
				return fence.ConfirmClaim(ctx, fence.Probe.Standby.Scope.Attempt)
			})
		},
	)
}

func attestInterruptedPostgresServingStartProxy(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationServingCreateRecoveryInput,
	pair postgresReplicationPair,
	proxy *backingproxy.Executor,
	state, candidate string,
	requireOriginalRoute bool,
) error {
	serving := input.Promotion.Fence.Fence.Intent.Binding.Serving
	if requireOriginalRoute {
		prior := backingchange.ManagedPostgresTopology{
			Primary:           pair.Source.Target,
			PrimaryEndpointID: serving.EndpointID,
		}
		if err := verifyManagedPostgresStartProxy(ctx, proxy, pair.Plan, *input.Managed, prior); err != nil {
			return err
		}
	}
	members := []string{input.Managed.Proxy.ContainerID}
	if state == "running" {
		members = append(members, candidate)
	}
	return verifyManagedReplicationServingMembers(ctx, commands, serving.NetworkID, members)
}

type interruptedPostgresServingStartEffects struct {
	start          func(context.Context) error
	read           func(context.Context) (StartedPostgresRestore, postgres16protocol.ReplicationIdentity, error)
	confirmRunning func(context.Context, StartedPostgresRestore, postgres16protocol.ReplicationIdentity) (postgres16protocol.ReplicationIdentity, error)
}

func recoverPostgresServingStart(ctx context.Context, grant executionplan.PostgresReplicationServingStartGrant,
	effects interruptedPostgresServingStartEffects,
) (StartedPostgresRestore, postgres16protocol.ReplicationIdentity, error) {
	var zero StartedPostgresRestore
	var noIdentity postgres16protocol.ReplicationIdentity
	if !grant.Replay {
		launch, expire := context.WithDeadline(ctx, grant.ExpiresAt)
		defer expire()
		if err := launch.Err(); err != nil {
			return zero, noIdentity, err
		}
		if err := effects.start(launch); err != nil {
			return zero, noIdentity, err
		}
	}
	started, identity, err := effects.read(ctx)
	if err != nil {
		return zero, noIdentity, err
	}
	confirmed, err := effects.confirmRunning(ctx, started, identity)
	if err != nil || !meetsPostgresReplicationFloor(confirmed, identity) || ctx.Err() != nil {
		return zero, noIdentity, invalidReplicationProbe()
	}
	return started, confirmed, nil
}
