package composehelper

import (
	"context"
	"encoding/json"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

func TestPostgresNativeReplicationPrivateBridgeRejectsAmbiguousTopology(t *testing.T) {
	input := postgresStandbyCreateFixture(t)
	for _, fault := range []string{"", "wrong owner", "extra label", "wrong driver", "wrong scope", "wrong subnet", "wrong gateway", "ipv6",
		"extra live endpoint", "extra dormant endpoint", "namespace sharing", "source restarted", "source address changed", "endpoint changes during census", "broadcast"} {
		t.Run(fault, func(t *testing.T) {
			observed, err := observePostgresPrivateBridgeFixture(t, input, fault)
			if (err == nil) != (fault == "") || fault == "" && observed.sourceEndpointID != input.SourceEndpointID {
				t.Fatalf("bridge crossed replication confinement: %+v %v", observed, err)
			}
		})
	}
}

func observePostgresPrivateBridgeFixture(
	t *testing.T,
	input PostgresReplicationStandbyInput,
	fault string,
) (PostgresReplicationPrivateBridgeObservation, error) {
	t.Helper()
	bridge := PostgresReplicationPrivateBridge{
		Standby: input,
		Subnet:  netip.MustParsePrefix("10.68.33.0/24"),
		Gateway: netip.MustParseAddr("10.68.33.1"),
	}
	if fault == "broadcast" {
		bridge.Standby.StandbyAddress = netip.MustParseAddr("10.68.33.255")
	}
	name, err := networkname.New(input.Network)
	if err != nil {
		t.Fatal(err)
	}
	type fields = map[string]any
	source := input.Scope.Source
	foreign := strings.Repeat("d", 64)
	labels := postgresPrivateBridgeLabels(bridge.spec())
	endpoints := map[string]fields{
		source.Target.ContainerID: {
			"Name":        "test-source",
			"EndpointID":  input.SourceEndpointID,
			"IPv4Address": "10.68.33.2/24",
		},
	}
	pool := fields{"Subnet": bridge.Subnet.String(), "Gateway": bridge.Gateway.String()}
	net := fields{
		"Id":         input.NetworkID,
		"Name":       name,
		"Created":    input.Scope.Attempt.StartedAt.Add(time.Second),
		"Driver":     "bridge",
		"Scope":      "local",
		"EnableIPv4": true,
		"Internal":   true,
		"Labels":     labels,
		"Containers": endpoints,
		"Options": fields{
			postgresPrivateBridgeGatewayMode: "isolated",
		},
		"IPAM": fields{"Driver": "default", "Config": []fields{pool}},
	}
	primary := fields{
		"Id":         source.Target.ContainerID,
		"Name":       "/test-source",
		"Image":      source.Target.ImageID,
		"Mode":       "some-serving-network",
		"Running":    true,
		"StartedAt":  source.Target.StartedAt,
		"ConfigHash": source.ConfigHash,
		"Networks": fields{
			name: fields{
				"NetworkID":  input.NetworkID,
				"EndpointID": input.SourceEndpointID,
				"IPAddress":  input.SourceAddress.String(),
			},
		},
	}
	unrelated := fields{"Id": foreign, "Name": "/unrelated", "Mode": "unrelated-network"}
	switch fault {
	case "wrong owner":
		labels[postgresPrivateBridgePlanLabel] = strings.Repeat("0", 64)
	case "extra label":
		labels["com.docker.compose.project"] = "foreign"
	case "wrong driver":
		net["Driver"] = "macvlan"
	case "wrong scope":
		net["Scope"] = "swarm"
	case "wrong subnet":
		pool["Subnet"] = "10.68.32.0/24"
	case "wrong gateway":
		pool["Gateway"] = "10.68.33.254"
	case "ipv6":
		net["EnableIPv6"] = true
	case "extra live endpoint":
		endpoints[foreign] = fields{"Name": "unrelated", "IPv4Address": "10.68.33.23/24"}
	case "extra dormant endpoint":
		unrelated["Networks"] = fields{name: fields{"NetworkID": input.NetworkID}}
	case "namespace sharing":
		unrelated["Mode"] = "container:test-source"
	case "source restarted":
		primary["StartedAt"] = source.Target.StartedAt.Add(time.Second)
	case "source address changed":
		primary["Networks"] = fields{
			name: fields{"NetworkID": input.NetworkID, "EndpointID": input.SourceEndpointID, "IPAddress": "10.68.33.4"},
		}
	}
	marshal := func(value fields) []byte {
		t.Helper()
		data, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	reads := 0
	docker := runner.NewFake()
	docker.RunFunc = func(_ context.Context, command runner.RunCmdOpts) (runner.Result, error) {
		if command.Name != DockerExecutable || command.CaptureLimitBytes <= 0 {
			t.Fatalf("unbounded bridge probe: %+v", command)
		}
		switch {
		case slices.Equal(command.Args[:2], []string{"network", "inspect"}):
			if command.Args[len(command.Args)-1] != input.NetworkID {
				t.Fatal("bridge inspection did not use the exact Docker ID")
			}
			reads++
			if fault == "endpoint changes during census" && reads == 2 {
				endpoints[source.Target.ContainerID]["EndpointID"] = strings.Repeat("9", 64)
			}
			return runner.Result{Stdout: marshal(net)}, nil
		case slices.Equal(command.Args[:2], []string{"container", "ls"}):
			return runner.Result{Stdout: []byte(foreign + "\n" + source.Target.ContainerID + "\n")}, nil
		case slices.Equal(command.Args[:2], []string{"container", "inspect"}):
			return runner.Result{Stdout: append(append(marshal(primary), '\n'), marshal(unrelated)...)}, nil
		default:
			t.Fatalf("bridge observation attempted a mutation: %v", command.Args)
		}
		return runner.Result{}, nil
	}
	return ObservePostgresReplicationPrivateBridge(t.Context(), docker, bridge)
}
