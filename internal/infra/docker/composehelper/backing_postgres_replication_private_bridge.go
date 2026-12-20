package composehelper

import (
	"context"
	"encoding/json"
	"maps"
	"net/netip"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

// PostgresReplicationPrivateBridge seals a before-Create bridge observation
// to the same seed, physical source, and address assignment as the standby.
type PostgresReplicationPrivateBridge struct {
	Standby PostgresReplicationStandbyInput
	Subnet  netip.Prefix
	Gateway netip.Addr
}

type PostgresReplicationPrivateBridgeObservation struct {
	network          string
	networkID        string
	sourceEndpointID string
	sourceAddress    netip.Addr
	standbyAddress   netip.Addr
	createdAt        time.Time
	observedAt       time.Time
	attemptID        string
	plan             workexecution.Input
	original         backingchange.RuntimeGeneration
}

const postgresPrivateBridgePlanLabel = "com.groundplane.pg-replication-bridge.plan-sha256"
const postgresPrivateBridgeObservationWindow = 10 * time.Second
const postgresPrivateBridgeGatewayMode = "com.docker.network.bridge.gateway_mode_ipv4"

// ObservePostgresReplicationPrivateBridge validates the recorded bridge before
// the standby exists. The exact already-running primary must be its only user.
// No network, socket or runtime state is created or modified.
func ObservePostgresReplicationPrivateBridge(
	ctx context.Context,
	taskRunner runner.Runner,
	input PostgresReplicationPrivateBridge,
) (PostgresReplicationPrivateBridgeObservation, error) {
	var zero PostgresReplicationPrivateBridgeObservation
	name, err := networkname.New(input.Standby.Network)
	if ctx == nil || taskRunner == nil || err != nil || !input.valid() {
		return zero, invalidReplicationProbe()
	}
	ctx, cancel := context.WithDeadline(ctx, input.Standby.Scope.Attempt.Deadline)
	defer cancel()
	ctx, limit := context.WithTimeout(ctx, postgresPrivateBridgeObservationWindow)
	defer limit()
	before, err := inspectPostgresReplicationPrivateBridge(ctx, taskRunner, input, name)
	if err != nil {
		return zero, err
	}
	if err := inspectPrivateReplicationBridgeConsumers(ctx, taskRunner, input.Standby, name, before.SourceName, nil); err != nil {
		return zero, err
	}
	after, err := inspectPostgresReplicationPrivateBridge(ctx, taskRunner, input, name)
	if err != nil {
		return zero, err
	}
	if before != after || ctx.Err() != nil {
		return zero, invalidReplicationProbe()
	}
	return PostgresReplicationPrivateBridgeObservation{
		network:          input.Standby.Network,
		networkID:        input.Standby.NetworkID,
		sourceEndpointID: input.Standby.SourceEndpointID,
		sourceAddress:    input.Standby.SourceAddress,
		standbyAddress:   input.Standby.StandbyAddress,
		createdAt:        before.CreatedAt,
		observedAt:       time.Now().UTC(),
		attemptID:        input.Standby.Scope.Attempt.ID,
		plan:             input.Standby.Scope.Attempt.Input,
		original:         input.Standby.Scope.Source.Generation,
	}, nil
}

func (observation PostgresReplicationPrivateBridgeObservation) matches(
	input PostgresReplicationStandbyInput,
	now time.Time,
) bool {
	return observation.attemptID == input.Scope.Attempt.ID && observation.plan == input.Scope.Attempt.Input &&
		observation.original == input.Scope.Source.Generation && observation.network == input.Network && observation.networkID == input.NetworkID &&
		observation.sourceEndpointID == input.SourceEndpointID && observation.sourceAddress == input.SourceAddress &&
		observation.standbyAddress == input.StandbyAddress && !observation.createdAt.IsZero() &&
		!observation.observedAt.Before(observation.createdAt) && !observation.observedAt.After(now) &&
		now.Sub(
			observation.observedAt,
		) <= postgresPrivateBridgeObservationWindow && now.Before(input.Scope.Attempt.Deadline)
}

func (input PostgresReplicationPrivateBridge) valid() bool {
	return input.Standby.ContainerID == "" && input.Standby.validSeedPlacement() && input.spec().valid()
}

func (input PostgresReplicationPrivateBridge) spec() PostgresReplicationPrivateBridgeSpec {
	standby := input.Standby
	return PostgresReplicationPrivateBridgeSpec{Scope: standby.Scope, Network: standby.Network, Subnet: input.Subnet,
		Gateway: input.Gateway, SourceAddress: standby.SourceAddress, StandbyAddress: standby.StandbyAddress}
}

// PostgresReplicationPrivateBridgeSpec is the reviewed topology before either
// Docker network or source endpoint exists. It contains no credentials.
type PostgresReplicationPrivateBridgeSpec struct {
	Scope                         PostgresReplicationSlotInput
	Network                       string
	Subnet                        netip.Prefix
	Gateway                       netip.Addr
	SourceAddress, StandbyAddress netip.Addr
}

func (spec PostgresReplicationPrivateBridgeSpec) valid() bool {
	subnet := spec.Subnet
	_, err := spec.Scope.intent()
	_, nameErr := networkname.New(spec.Network)
	// An internal bridge needs a gateway, a source and a reserved standby
	// address. Exclude network, gateway and broadcast addresses explicitly.
	return err == nil && nameErr == nil && subnet.IsValid() && subnet == subnet.Masked() &&
		subnet.Addr().Is4() && subnet.Addr().IsPrivate() && subnet.Bits() >= 16 && subnet.Bits() <= 29 &&
		spec.Gateway == subnet.Addr().Next() && spec.SourceAddress != spec.StandbyAddress &&
		usablePostgresPrivateBridgeAddress(
			subnet,
			spec.Gateway,
			spec.SourceAddress,
		) && usablePostgresPrivateBridgeAddress(subnet, spec.Gateway, spec.StandbyAddress)
}

func usablePostgresPrivateBridgeAddress(subnet netip.Prefix, gateway, address netip.Addr) bool {
	return address.Is4() && subnet.Contains(address) && address != subnet.Addr() && address != gateway &&
		subnet.Contains(address.Next())
}

func postgresPrivateBridgeLabels(spec PostgresReplicationPrivateBridgeSpec) map[string]string {
	scope := spec.Scope
	return map[string]string{
		"com.groundplane.managed":        "true",
		"com.groundplane.kind":           "network",
		"com.groundplane.project-id":     scope.Plan.BackingProject,
		"com.groundplane.environment-id": scope.Plan.Environment,
		"com.groundplane.service-id":     scope.Plan.Service,
		"com.groundplane.network-id":     spec.Network,
		"com.groundplane.task-id":        scope.Attempt.TaskID,
		"com.groundplane.attempt-id":     scope.Attempt.ID,
		postgresPrivateBridgePlanLabel:   scope.Attempt.Input.SHA256,
	}
}

type postgresPrivateBridgeDockerView struct {
	inspectedOwnedNetwork
	Created    time.Time
	Scope      string
	Ingress    bool
	ConfigOnly bool
	ConfigFrom struct{ Network string }
	Containers map[string]struct{ Name, EndpointID, IPv4Address, IPv6Address string }
}

type postgresPrivateBridgeCapture struct {
	SourceName string
	CreatedAt  time.Time
}

func inspectPostgresReplicationPrivateBridge(
	ctx context.Context,
	taskRunner runner.Runner,
	input PostgresReplicationPrivateBridge,
	name string,
) (postgresPrivateBridgeCapture, error) {
	result, err := runEntryCommand(ctx, taskRunner, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"network", "inspect", "--format", "{{json .}}", input.Standby.NetworkID}})
	if err != nil {
		return postgresPrivateBridgeCapture{}, err
	}
	defer clear(result.Stdout)
	return matchPostgresReplicationPrivateBridge(result.Stdout, input, name, time.Now())
}

func matchPostgresReplicationPrivateBridge(
	raw []byte,
	input PostgresReplicationPrivateBridge,
	name string,
	now time.Time,
) (postgresPrivateBridgeCapture, error) {
	var zero postgresPrivateBridgeCapture
	actual, err := matchOwnedPostgresPrivateBridge(raw, input.spec(), input.Standby.NetworkID, name, now)
	if err != nil || len(actual.Containers) != 1 {
		return zero, invalidReplicationProbe()
	}
	source := actual.Containers[input.Standby.Scope.Source.Target.ContainerID]
	if source.Name == "" || source.EndpointID != input.Standby.SourceEndpointID || source.IPv6Address != "" ||
		source.IPv4Address != netip.PrefixFrom(input.Standby.SourceAddress, input.Subnet.Bits()).String() {
		return zero, invalidReplicationProbe()
	}
	return postgresPrivateBridgeCapture{SourceName: source.Name, CreatedAt: actual.Created.UTC()}, nil
}

func matchOwnedPostgresPrivateBridge(
	raw []byte,
	spec PostgresReplicationPrivateBridgeSpec,
	id, name string,
	now time.Time,
) (postgresPrivateBridgeDockerView, error) {
	var zero postgresPrivateBridgeDockerView
	var actual postgresPrivateBridgeDockerView
	var options struct {
		IPAM struct{ Options map[string]string }
	}
	if json.Unmarshal(raw, &actual) != nil || json.Unmarshal(raw, &options) != nil || len(options.IPAM.Options) != 0 ||
		actual.ID != id || actual.Scope != "local" || actual.Ingress || actual.ConfigOnly || actual.ConfigFrom.Network != "" ||
		actual.Created.Before(*spec.Scope.Attempt.StartedAt) || actual.Created.After(now) ||
		!isolatedPostgresPrivateBridge(actual.Options) {
		return zero, invalidReplicationProbe()
	}
	wanted := ensuredNetwork{Name: name, Internal: true}
	wanted.IPAM.Config = append(wanted.IPAM.Config, struct {
		Subnet       string            `yaml:"subnet"`
		Gateway      string            `yaml:"gateway"`
		IPRange      string            `yaml:"ip_range"`
		AuxAddresses map[string]string `yaml:"aux_addresses"`
	}{Subnet: spec.Subnet.String(), Gateway: spec.Gateway.String()})
	wanted.Labels = postgresPrivateBridgeLabels(spec)
	owned := actual.inspectedOwnedNetwork
	owned.Options = nil
	if !maps.Equal(actual.Labels, wanted.Labels) || !ownedNetworkMatches(owned, wanted) {
		return zero, invalidReplicationProbe()
	}
	return actual, nil
}

func isolatedPostgresPrivateBridge(options map[string]string) bool {
	return len(options) == 1 && options[postgresPrivateBridgeGatewayMode] == "isolated"
}
