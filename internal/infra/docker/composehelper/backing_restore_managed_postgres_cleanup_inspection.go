package composehelper

import (
	"context"
	"encoding/json"
	"net/netip"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingproxy"
	"github.com/AlanD20/groundplane/internal/infra/docker/environmentdirectoryhelper"
)

func inspectManagedPostgresDormantCleanup(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresDormantCleanupInput,
	spec dormantPostgresSpec,
	observer postgresRollbackObserver,
	inspectOriginal func(context.Context) (backingfence.Observation, error),
	path environmentdirectoryhelper.ManagedVolumeDirectoryRemoveRequest,
	identity environmentdirectoryhelper.AdoptedManagedVolumeIdentity,
) (ManagedPostgresDormantCleanupObservation, error) {
	var zero ManagedPostgresDormantCleanupObservation
	bound := input.Bound
	if err := VerifyManagedPostgresRestoreConfiguration(bound.Plan, *bound.ManagedEndpoint, bound.ManagedEndpointInput,
		bound.Attempt.Executor.HostID, input.VolumeRoot, input.RuntimeInput); err != nil {
		return zero, err
	}
	before, err := inspectOriginal(ctx)
	if err != nil {
		return zero, err
	}
	candidate := *bound.VerifiedPostgresCandidate
	files := environmentdirectoryhelper.Creator{}
	state, err := readDormantPostgresRetirementState(
		ctx,
		func(ctx context.Context) (dormantPostgresRetirementState, error) {
			state, err := postgresDormantRetirementDockerState(ctx, commands, spec, candidate.ContainerID, observer)
			if err != nil {
				return state, err
			}
			state.Directory, err = files.InspectAdoptedManagedVolume(ctx, path, identity)
			return state, err
		},
	)
	if err != nil {
		return zero, err
	}
	if state.Container {
		if err := inspectManagedRestoreDormantContainer(ctx, commands, spec, candidate.ContainerID,
			candidate.ConfigSHA256, *bound.ManagedEndpoint, *input.Forward.StartedAt); err != nil {
			return zero, err
		}
	}
	directory, err := files.InspectAdoptedManagedVolume(ctx, path, identity)
	if err != nil {
		return zero, err
	}
	after, err := inspectOriginal(ctx)
	if err != nil {
		return zero, err
	}
	if before != after || directory != state.Directory || ctx.Err() != nil {
		return zero, invalidManagedPostgresDormantCleanup()
	}
	original := bound.ManagedPostgresPriorTopology()
	return ManagedPostgresDormantCleanupObservation{
		Candidate: candidate, CandidateAbsent: !state.Container, VolumeAbsent: !state.Volume, DirectoryAbsent: !state.Directory, Original: after,
		EndpointEpoch: original.Route.Generation, ConfigSHA256: original.ConfigSHA256, ObservedAt: time.Now().UTC(),
	}, nil
}

func inspectMissingManagedPostgresCleanupOriginal(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresDormantCleanupInput,
	spec dormantPostgresSpec,
	observer postgresRollbackObserver,
	engine *backingfence.Executor,
	proxy *backingproxy.Executor,
) (backingfence.Observation, error) {
	bound := input.Bound
	topology := bound.ManagedPredecessorAbsence.Topology
	observed, err := engine.Inspect(ctx, topology.Primary)
	if err != nil {
		return backingfence.Observation{}, err
	}
	if observed.Status != backingfence.Absent || observed.ContainerID != topology.Primary.ContainerID {
		return backingfence.Observation{}, invalidManagedPostgresDormantCleanup()
	}
	candidate := *bound.VerifiedPostgresCandidate
	state, err := postgresDormantRetirementDockerState(ctx, commands, spec, candidate.ContainerID, observer)
	if err != nil {
		return backingfence.Observation{}, err
	}
	var containerID string
	var verify func(context.Context) error
	if state.Container {
		containerID = candidate.ContainerID
		verify = func(ctx context.Context) error {
			return inspectManagedRestoreDormantContainer(ctx, commands, spec, candidate.ContainerID,
				candidate.ConfigSHA256, *bound.ManagedEndpoint, *input.Forward.StartedAt)
		}
	}
	err = engine.VerifyMissingManagedPostgresCleanup(ctx, proxy, *bound.ManagedPredecessorAbsence,
		candidate.DataVolumeID, containerID, verify)
	return observed, err
}

func inspectManagedPostgresCleanupOriginal(
	ctx context.Context,
	commands runner.Runner,
	input ManagedPostgresDormantCleanupInput,
	network string,
	engine *backingfence.Executor,
	proxy *backingproxy.Executor,
) (backingfence.Observation, error) {
	var zero backingfence.Observation
	bound := input.Bound
	topology := *bound.ManagedPredecessor
	original, err := engine.Inspect(ctx, topology.Primary)
	if err != nil {
		return zero, err
	}
	if original.Status != backingfence.Running || original.ContainerID != topology.Primary.ContainerID ||
		!original.StartedAt.Equal(
			topology.Primary.StartedAt,
		) || original.RestartDisabled != (topology.Primary.RestartPolicy.Name == "no") {
		return zero, invalidManagedPostgresDormantCleanup()
	}
	storage, err := InspectPostgresRetainedData(ctx, input.VolumeRoot, topology.Primary)
	if err != nil {
		return zero, err
	}
	if backingchange.PostgresStorageIdentity(storage) != topology.PrimaryStorage {
		return zero, invalidManagedPostgresDormantCleanup()
	}
	if err := verifyManagedPostgresCleanupBridge(ctx, commands, network, topology); err != nil {
		return zero, err
	}
	if err := verifyManagedPostgresStartProxy(ctx, proxy, bound.Plan, *bound.ManagedEndpoint, topology); err != nil {
		return zero, err
	}
	if _, err := probeServingPostgresRestore(ctx, commands, StartedPostgresRestore{
		Prepared:  executionplan.DormantBackingCandidate{ContainerID: topology.Primary.ContainerID},
		StartedAt: original.StartedAt, Address: topology.Route.Upstream.String(),
	}); err != nil {
		return zero, err
	}
	return original, nil
}

func verifyManagedPostgresCleanupBridge(ctx context.Context, commands runner.Runner, name string,
	topology backingchange.ManagedPostgresTopology,
) error {
	const format = `{"Id":{{json .Id}},"Name":{{json .Name}},"Driver":{{json .Driver}},"Scope":{{json .Scope}},` +
		`"Internal":{{json .Internal}},"Labels":{{json .Labels}},"Containers":{{json .Containers}}}`
	result, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"network", "inspect", "--format", format, topology.UpstreamNetwork.DockerID}})
	if err != nil {
		return postgresRestoreCommandError(
			err,
			"Docker could not inspect the Managed PostgreSQL cleanup upstream bridge",
		)
	}
	defer clear(result.Stdout)
	type endpoint struct {
		EndpointID  string
		IPv4Address netip.Prefix
		IPv6Address string
	}
	var network struct {
		inspectedOwnedNetwork
		Scope      string
		Internal   bool
		Containers map[string]endpoint
	}
	if json.Unmarshal(result.Stdout, &network) != nil || network.ID != topology.UpstreamNetwork.DockerID ||
		network.Name != name || network.Driver != "bridge" || network.Scope != "local" || !network.Internal ||
		network.Labels["com.groundplane.managed"] != "true" || network.Labels["com.groundplane.kind"] != "network" ||
		network.Labels["com.groundplane.project-id"] != topology.Primary.ProjectID ||
		network.Labels["com.groundplane.environment-id"] != topology.Primary.EnvironmentID ||
		network.Labels["com.groundplane.tenant-id"] != "" || len(network.Containers) != 2 {
		return invalidManagedPostgresDormantCleanup()
	}
	proxy := network.Containers[topology.Proxy.ContainerID]
	original := network.Containers[topology.Primary.ContainerID]
	bits := topology.UpstreamSubnet.Bits()
	if proxy.EndpointID != topology.ProxyUpstreamEndpointID ||
		proxy.IPv4Address != netip.PrefixFrom(topology.ProxyUpstreamIP, bits) ||
		proxy.IPv6Address != "" ||
		original.EndpointID != topology.PrimaryEndpointID ||
		original.IPv4Address != netip.PrefixFrom(topology.Route.Upstream, bits) ||
		original.IPv6Address != "" ||
		original.EndpointID == proxy.EndpointID {
		return invalidManagedPostgresDormantCleanup()
	}
	return nil
}
