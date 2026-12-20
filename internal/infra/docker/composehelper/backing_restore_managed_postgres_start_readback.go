package composehelper

import (
	"context"
	"encoding/json"
	"net/netip"
	"slices"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingproxy"
)

func verifyManagedPostgresCandidateInputs(
	ctx context.Context,
	commands runner.Runner,
	spec dormantPostgresSpec,
	bound executionplan.BoundBackingChange,
	runtimeInput []byte,
	volumeRoot string,
	candidate executionplan.DormantBackingCandidate,
) error {
	if err := VerifyManagedPostgresRestoreConfiguration(bound.Plan, *bound.ManagedEndpoint, bound.ManagedEndpointInput,
		bound.Attempt.Executor.HostID, volumeRoot, runtimeInput); err != nil {
		return err
	}
	if err := verifyDormantPostgresInode(
		spec.artifact.AuthorizedVolumeDir,
		spec.data.ComposeName,
		managedPostgresStartStorage(candidate),
	); err != nil {
		return err
	}
	ids, err := listDormantPostgresContainers(ctx, commands, spec)
	if err != nil {
		return err
	}
	if len(ids) != 1 || ids[0] != candidate.ContainerID {
		return foreignDormantPostgresRestore()
	}
	if err := verifyPostgresRestoreAttachments(ctx, commands, spec, candidate.ContainerID); err != nil {
		return err
	}
	return verifyDormantPostgresManagedVolume(ctx, commands, spec)
}

func verifyManagedPostgresStartProxy(ctx context.Context, proxy *backingproxy.Executor, plan backingchange.Plan,
	authority backingchange.ManagedEndpointAuthority, topology backingchange.ManagedPostgresTopology,
) error {
	prior := topology.Primary
	// Inspect verifies the selected proxy and its current route only. Keep the
	// reviewed original as the route's destination during the candidate start.
	selection := backingproxy.Selection{
		ProjectID: plan.BackingProject, EnvironmentID: plan.Environment, Proxy: backingproxy.Runtime(authority.Proxy),
		Destination: backingproxy.Runtime{
			ContainerID:      prior.ContainerID,
			ImageID:          prior.ImageID,
			StartedAt:        prior.StartedAt,
			ServiceID:        prior.ServiceID,
			ComposeName:      prior.ComposeName,
			AppliedPlanID:    prior.AppliedPlanID,
			RenderGeneration: prior.RenderGeneration,
		},
		DestinationEndpointID: topology.PrimaryEndpointID,
		ConsumerNetwork: backingproxy.Network(
			authority.ConsumerNetwork,
		), ConsumerEndpointID: authority.ConsumerEndpointID,
		ConsumerIP: authority.ConsumerIP, UpstreamNetwork: backingproxy.Network(authority.UpstreamNetwork),
	}
	observation, err := proxy.Inspect(ctx, selection, authority.Transition)
	if err != nil {
		return err
	}
	if !observation.Converged(authority.Transition.Before.Generation) {
		return postgresRestoreStartUncertain()
	}
	return nil
}

func verifyManagedPostgresStartOriginal(ctx context.Context, engine *backingfence.Executor, volumeRoot string,
	topology backingchange.ManagedPostgresTopology, admittedAt time.Time,
) error {
	before, err := InspectPostgresRetainedData(ctx, volumeRoot, topology.Primary)
	if err != nil {
		return err
	}
	if backingchange.PostgresStorageIdentity(before) != topology.PrimaryStorage {
		return postgresRestoreStartUncertain()
	}
	prior, err := engine.Inspect(ctx, topology.Primary)
	if err != nil {
		return err
	}
	if prior.ContainerID != topology.Primary.ContainerID || prior.Status != backingfence.Exited || !prior.Fenced() ||
		prior.ExitCode != 0 || !prior.StartedAt.Equal(topology.Primary.StartedAt) || prior.FinishedAt.After(admittedAt) {
		return postgresRestoreStartUncertain()
	}
	after, err := InspectPostgresRetainedData(ctx, volumeRoot, topology.Primary)
	if err != nil {
		return err
	}
	if before != after {
		return postgresRestoreStartUncertain()
	}
	return nil
}

func verifyManagedPostgresStartBridge(ctx context.Context, commands runner.Runner, name string,
	topology backingchange.ManagedPostgresTopology, started *StartedPostgresRestore,
) error {
	const format = `{"Id":{{json .Id}},"Name":{{json .Name}},"Driver":{{json .Driver}},"Scope":{{json .Scope}},` +
		`"Internal":{{json .Internal}},"Labels":{{json .Labels}},"Containers":{{json .Containers}}}`
	result, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"network", "inspect", "--format", format, topology.UpstreamNetwork.DockerID}})
	if err != nil {
		return postgresRestoreCommandError(err, "Docker could not inspect the Managed PostgreSQL upstream bridge")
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
		network.Labels["com.groundplane.tenant-id"] != "" {
		return postgresRestoreStartUncertain()
	}
	proxy := network.Containers[topology.Proxy.ContainerID]
	proxyPrefix := netip.PrefixFrom(topology.ProxyUpstreamIP, topology.UpstreamSubnet.Bits())
	if proxy.EndpointID != topology.ProxyUpstreamEndpointID || proxy.IPv4Address != proxyPrefix ||
		proxy.IPv6Address != "" {
		return postgresRestoreStartUncertain()
	}
	if started == nil {
		if len(network.Containers) != 1 {
			return postgresRestoreStartUncertain()
		}
		return nil
	}
	candidate := network.Containers[started.Prepared.ContainerID]
	candidatePrefix := netip.PrefixFrom(topology.SpareIP, topology.UpstreamSubnet.Bits())
	if len(network.Containers) != 2 || candidate.EndpointID != started.EndpointID ||
		candidate.IPv4Address != candidatePrefix ||
		candidate.IPv6Address != "" ||
		candidate.EndpointID == proxy.EndpointID {
		return postgresRestoreStartUncertain()
	}
	return nil
}

type managedPostgresStartedContainer struct {
	dormantPostgresContainer
	Created         time.Time
	Networks        map[string]*managedPostgresStartedEndpoint
	Bindings        map[string][]json.RawMessage
	Privileged      bool
	PublishAllPorts bool
	RestartName     string
	RestartCount    int
}

type managedPostgresStartedEndpoint struct {
	managedRestoreDormantEndpoint
	Aliases  []string
	DNSNames []string
}

func inspectManagedPostgresStartedContainer(
	ctx context.Context,
	commands runner.Runner,
	spec dormantPostgresSpec,
	prepared executionplan.DormantBackingCandidate,
	authority backingchange.ManagedEndpointAuthority,
	admittedAt, deadline time.Time,
) (StartedPostgresRestore, error) {
	actual, err := readManagedPostgresStartedContainer(ctx, commands, prepared.ContainerID)
	if err != nil {
		return StartedPostgresRestore{}, err
	}
	return actual.evidence(spec, prepared, authority, admittedAt, deadline, time.Now())
}

func readManagedPostgresStartedContainer(
	ctx context.Context,
	commands runner.Runner,
	id string,
) (managedPostgresStartedContainer, error) {
	result, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"container", "inspect", "--format", dormantManagedContainerFormat, id}})
	if err != nil {
		return managedPostgresStartedContainer{}, postgresRestoreCommandError(
			err,
			"Docker could not inspect the started Managed PostgreSQL restore candidate",
		)
	}
	defer clear(result.Stdout)
	var actual managedPostgresStartedContainer
	if json.Unmarshal(result.Stdout, &actual) != nil {
		return managedPostgresStartedContainer{}, postgresRestoreStartUncertain()
	}
	return actual, nil
}

func (actual managedPostgresStartedContainer) evidence(
	spec dormantPostgresSpec,
	prepared executionplan.DormantBackingCandidate,
	authority backingchange.ManagedEndpointAuthority,
	admittedAt, deadline, now time.Time,
) (StartedPostgresRestore, error) {
	var zero StartedPostgresRestore
	state := actual.State
	if state == nil || state.Status != "running" || !state.Running || state.Paused || state.Restarting || state.Dead ||
		state.OOMKilled || state.PID <= 0 || state.ExitCode != 0 || !state.FinishedAt.IsZero() || actual.Created.IsZero() ||
		state.StartedAt.Before(
			actual.Created,
		) || state.StartedAt.Before(admittedAt) || !state.StartedAt.Before(deadline) ||
		state.StartedAt.After(now) || actual.Privileged || actual.PublishAllPorts || actual.RestartName != "no" ||
		actual.RestartCount != 0 || actual.Network != spec.network || len(actual.Bindings) != 0 || len(actual.Networks) != 1 ||
		!validOwnedNetworkID(actual.SandboxID) || actual.SandboxKey == "" ||
		!matchesPostgresRestoreContainer(
			actual.dormantPostgresContainer,
			spec,
			prepared.ContainerID,
			prepared.ConfigSHA256,
		) {
		return zero, postgresRestoreStartUncertain()
	}
	for _, bindings := range actual.Ports {
		if len(bindings) != 0 {
			return zero, postgresRestoreStartUncertain()
		}
	}
	endpoint := actual.Networks[spec.network]
	address := authority.Transition.After.Upstream.String()
	alias := backingendpoint.New(authority.Transition.ServiceID)
	stableAlias := func(value string) bool { return strings.EqualFold(strings.TrimSuffix(value, "."), alias) }
	if endpoint == nil || endpoint.NetworkID != authority.UpstreamNetwork.DockerID ||
		!validOwnedNetworkID(endpoint.EndpointID) ||
		endpoint.IPAddress != address ||
		endpoint.GlobalIPv6Address != "" ||
		endpoint.IPAMConfig == nil ||
		endpoint.IPAMConfig.IPv4Address != address ||
		endpoint.IPAMConfig.IPv6Address != "" ||
		len(endpoint.IPAMConfig.LinkLocalIPs) != 0 ||
		slices.ContainsFunc(endpoint.Aliases, stableAlias) ||
		slices.ContainsFunc(endpoint.DNSNames, stableAlias) {
		return zero, postgresRestoreStartUncertain()
	}
	observed := StartedPostgresRestore{Prepared: prepared, StartedAt: state.StartedAt.UTC(), Network: spec.network,
		NetworkID: endpoint.NetworkID, EndpointID: endpoint.EndpointID, Address: endpoint.IPAddress}
	if executionplan.ValidateManagedPostgresCandidateNetwork(observed, authority) != nil {
		return zero, postgresRestoreStartUncertain()
	}
	return observed, nil
}
