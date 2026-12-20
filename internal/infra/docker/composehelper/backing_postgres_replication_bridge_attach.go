package composehelper

import (
	"context"
	"net/netip"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

// PreparePostgresReplicationPrivateBridgeAttach checks the recorded empty
// bridge and verifies the same primary still serves using the same networks.
func PreparePostgresReplicationPrivateBridgeAttach(
	ctx context.Context,
	taskRunner runner.Runner,
	spec PostgresReplicationPrivateBridgeSpec,
	created PostgresReplicationCreatedPrivateBridge,
) (PostgresReplicationPrivateBridgePreflight, error) {
	return preparePostgresPrivateBridgeAttach(ctx, taskRunner, spec, created, nil)
}

// PlanPostgresReplicationPrivateBridgeAttach returns the only authorized
// connect action. It cannot change existing endpoints or target another
// container. The Agent parent may dispatch it once within a committed grant.
func PlanPostgresReplicationPrivateBridgeAttach(
	ctx context.Context,
	taskRunner runner.Runner,
	spec PostgresReplicationPrivateBridgeSpec,
	created PostgresReplicationCreatedPrivateBridge,
	grant PostgresReplicationPrivateBridgeGrant,
) (runner.RunCmdOpts, error) {
	if _, err := preparePostgresPrivateBridgeAttach(ctx, taskRunner, spec, created, &grant); err != nil {
		return runner.RunCmdOpts{}, err
	}
	return runner.RunCmdOpts{Name: DockerExecutable, Args: []string{"network", "connect", "--gw-priority=-1",
		"--ip=" + spec.SourceAddress.String(), created.NetworkID, spec.Scope.Source.Target.ContainerID}, CaptureLimitBytes: 1024}, nil
}

func preparePostgresPrivateBridgeAttach(
	ctx context.Context,
	taskRunner runner.Runner,
	spec PostgresReplicationPrivateBridgeSpec,
	created PostgresReplicationCreatedPrivateBridge,
	grant *PostgresReplicationPrivateBridgeGrant,
) (PostgresReplicationPrivateBridgePreflight, error) {
	var zero PostgresReplicationPrivateBridgePreflight
	ctx, cancel, name, scope, err := privateBridgeReadContext(ctx, taskRunner, spec)
	if err != nil {
		return zero, err
	}
	defer cancel()
	if !validCreatedPostgresPrivateBridge(spec, scope, created, time.Now()) {
		return zero, invalidReplicationProbe()
	}
	if grant != nil {
		if !validPostgresPrivateBridgeGrant(spec, scope, *grant, PostgresReplicationBridgeAttach, time.Now(), true) ||
			!matchesPrivateBridgeAttachGrant(*grant, created) {
			return zero, invalidReplicationProbe()
		}
		var expire context.CancelFunc
		ctx, expire = context.WithDeadline(ctx, grant.ExpiresAt)
		defer expire()
	}
	view, digest, err := inspectEmptyPostgresPrivateBridge(ctx, taskRunner, spec, name, created.NetworkID)
	if err != nil {
		return zero, err
	}
	if !view.Created.Equal(created.CreatedAt) || digest != created.ServingNetworksSHA256 {
		return zero, invalidReplicationProbe()
	}
	observed := PostgresReplicationPrivateBridgePreflight{
		Action:                PostgresReplicationBridgeAttach,
		Scope:                 scope,
		Source:                spec.Scope.Source.Generation,
		NetworkID:             created.NetworkID,
		CreateRevision:        created.CreateRevision,
		ServingNetworksSHA256: digest,
		ObservedAt:            time.Now().UTC(),
	}
	if ctx.Err() != nil || grant != nil && !samePostgresPrivateBridgePreflight(observed, *grant) {
		return zero, invalidReplicationProbe()
	}
	return observed, nil
}

// ObserveAttachedPostgresReplicationPrivateBridge reconciles the already
// admitted connect. The exact source must be the only endpoint and keep its
// original serving network identities and gateway preferences.
func ObserveAttachedPostgresReplicationPrivateBridge(
	ctx context.Context,
	taskRunner runner.Runner,
	spec PostgresReplicationPrivateBridgeSpec,
	created PostgresReplicationCreatedPrivateBridge,
	grant PostgresReplicationPrivateBridgeGrant,
) (PostgresReplicationAttachedPrivateBridge, error) {
	var zero PostgresReplicationAttachedPrivateBridge
	ctx, cancel, name, scope, err := privateBridgeReadContext(ctx, taskRunner, spec)
	if err != nil {
		return zero, err
	}
	defer cancel()
	if !validCreatedPostgresPrivateBridge(spec, scope, created, time.Now()) ||
		!matchesPrivateBridgeAttachGrant(grant, created) ||
		!validPostgresPrivateBridgeGrant(spec, scope, grant, PostgresReplicationBridgeAttach, time.Now(), false) {
		return zero, invalidReplicationProbe()
	}
	if err := requireListedPostgresPrivateBridge(ctx, taskRunner, name, created.NetworkID); err != nil {
		return zero, err
	}
	source, err := readAttachedPostgresPrivateBridge(ctx, taskRunner, spec, name, created)
	if err != nil {
		return zero, err
	}
	digest, sourceName, err := inspectPostgresPrivateBridgeSource(
		ctx,
		taskRunner,
		spec,
		name,
		created.NetworkID,
		source.ID,
	)
	if err != nil || digest != created.ServingNetworksSHA256 || strings.TrimPrefix(sourceName, "/") != source.Name {
		return zero, invalidReplicationProbe()
	}
	standby := PostgresReplicationStandbyInput{
		Scope:            spec.Scope,
		NetworkID:        created.NetworkID,
		SourceEndpointID: source.ID,
		SourceAddress:    spec.SourceAddress,
	}
	if err := inspectPrivateReplicationBridgeConsumers(ctx, taskRunner, standby, name, source.Name, nil); err != nil {
		return zero, err
	}
	after, err := readAttachedPostgresPrivateBridge(ctx, taskRunner, spec, name, created)
	if err != nil || after != source || ctx.Err() != nil {
		return zero, invalidReplicationProbe()
	}
	finalDigest, finalName, err := inspectPostgresPrivateBridgeSource(
		ctx,
		taskRunner,
		spec,
		name,
		created.NetworkID,
		after.ID,
	)
	if err != nil || finalDigest != digest || finalName != sourceName || ctx.Err() != nil {
		return zero, invalidReplicationProbe()
	}
	return PostgresReplicationAttachedPrivateBridge{
		Created:          created,
		AttachRevision:   grant.Revision,
		SourceEndpointID: after.ID,
		ObservedAt:       time.Now().UTC(),
	}, nil
}

type attachedPostgresPrivateBridgeSource struct{ ID, Name string }

func readAttachedPostgresPrivateBridge(
	ctx context.Context,
	taskRunner runner.Runner,
	spec PostgresReplicationPrivateBridgeSpec,
	name string,
	created PostgresReplicationCreatedPrivateBridge,
) (attachedPostgresPrivateBridgeSource, error) {
	var zero attachedPostgresPrivateBridgeSource
	network, err := readOwnedPostgresPrivateBridge(ctx, taskRunner, spec, name, created.NetworkID)
	if err != nil || !network.Created.Equal(created.CreatedAt) {
		return zero, invalidReplicationProbe()
	}
	return matchAttachedPostgresPrivateBridgeSource(spec, network)
}

func matchAttachedPostgresPrivateBridgeSource(
	spec PostgresReplicationPrivateBridgeSpec,
	network postgresPrivateBridgeDockerView,
) (attachedPostgresPrivateBridgeSource, error) {
	var zero attachedPostgresPrivateBridgeSource
	if len(network.Containers) != 1 {
		return zero, invalidReplicationProbe()
	}
	source := network.Containers[spec.Scope.Source.Target.ContainerID]
	if !validReplicationDockerID(source.EndpointID) || source.Name == "" || source.IPv6Address != "" ||
		source.IPv4Address != netip.PrefixFrom(spec.SourceAddress, spec.Subnet.Bits()).String() {
		return zero, invalidReplicationProbe()
	}
	return attachedPostgresPrivateBridgeSource{ID: source.EndpointID, Name: source.Name}, nil
}

func validCreatedPostgresPrivateBridge(spec PostgresReplicationPrivateBridgeSpec, scope workexecution.Input,
	created PostgresReplicationCreatedPrivateBridge, now time.Time,
) bool {
	return created.Scope == scope && created.CreateRevision > 0 && validReplicationDockerID(created.NetworkID) &&
		validReplicationDockerID(
			created.ServingNetworksSHA256,
		) && created.CreatedAt.After(*spec.Scope.Attempt.StartedAt) &&
		!created.ObservedAt.Before(created.CreatedAt) && !created.ObservedAt.After(now)
}

func matchesPrivateBridgeAttachGrant(
	grant PostgresReplicationPrivateBridgeGrant,
	created PostgresReplicationCreatedPrivateBridge,
) bool {
	return grant.Preflight.NetworkID == created.NetworkID && grant.Preflight.CreateRevision == created.CreateRevision &&
		grant.Preflight.ServingNetworksSHA256 == created.ServingNetworksSHA256 && !grant.Preflight.ObservedAt.Before(created.ObservedAt)
}
