package composehelper

import (
	"context"
	"errors"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestManagedPostgresStartNeverRedispatchesConsumedAdmission(t *testing.T) {
	candidate := executionplan.DormantBackingCandidate{ContainerID: strings.Repeat("a", 64)}
	confirmed := StartedPostgresRestore{Prepared: candidate, EndpointID: strings.Repeat("b", 64)}
	for _, test := range []struct {
		name        string
		replay      bool
		running     bool
		afterStart  bool
		fenceLost   bool
		changed     bool
		wantSuccess bool
		wantStarts  int
	}{
		{name: "lost reply from exact start", afterStart: true, wantSuccess: true, wantStarts: 1},
		{name: "started candidate on replay", replay: true, running: true, wantSuccess: true},
		{name: "still created on replay", replay: true},
		{name: "original fence lost", fenceLost: true},
		{name: "candidate already running with fresh admission", running: true},
		{name: "lost reply with no running candidate", wantStarts: 1},
		{name: "candidate endpoint changed after boundary inspection", afterStart: true, changed: true, wantStarts: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			running := test.running
			var events []string
			failure := errors.New("injected observation failure")
			commands := runner.NewFake()
			commands.RunFunc = func(_ context.Context, cmd runner.RunCmdOpts) (runner.Result, error) {
				if !slices.Equal(cmd.Args, []string{"container", "start", candidate.ContainerID}) ||
					!slices.Equal(events, []string{"dormant", "boundary"}) || cmd.Dir != "/" || !cmd.ReplaceEnv {
					t.Fatalf("unexpected or unfenced Docker start %v after %v", cmd.Args, events)
				}
				events = append(events, "dispatch")
				running = test.afterStart
				return runner.Result{ExitCode: 1, Stderr: []byte("protected Docker output")}, failure
			}
			reads := 0
			result, err := dispatchManagedPostgresRestoreStart(
				t.Context(),
				postgresRollbackAgentRunner{Runner: commands},
				candidate,
				ManagedPostgresRestoreStartAdmission{Replay: test.replay},
				managedPostgresStartChecks{
					dormant: func(context.Context) error {
						events = append(events, "dormant")
						if running {
							return failure
						}
						return nil
					},
					started: func(context.Context) (StartedPostgresRestore, error) {
						reads++
						if !running {
							return StartedPostgresRestore{}, failure
						}
						read := confirmed
						if test.changed && reads == 2 {
							read.EndpointID = strings.Repeat("c", 64)
						}
						return read, nil
					},
					boundary: func(_ context.Context, started *StartedPostgresRestore) error {
						events = append(events, "boundary")
						if test.fenceLost {
							return failure
						}
						if started != nil && *started != confirmed {
							t.Fatalf("boundary inspected a different started candidate: %+v", started)
						}
						return nil
					},
				},
			)
			if (err == nil) != test.wantSuccess || err == nil && result != confirmed {
				t.Fatalf("unexpected acknowledgement %+v, %v", result, err)
			}
			count := 0
			for _, event := range events {
				if event == "dispatch" {
					count++
				}
			}
			if count != test.wantStarts || test.replay && slices.Contains(events, "dormant") {
				t.Fatalf("unexpected activation events %v", events)
			}
		})
	}
}

func TestManagedPostgresStartReadbackRequiresExactPrivateCandidate(t *testing.T) {
	now := time.Now().UTC()
	admittedAt := now.Add(-time.Minute)
	deadline := now.Add(time.Minute)
	bridgeID, endpointID := strings.Repeat("c", 64), strings.Repeat("d", 64)
	networkID := ids.New(ids.KindNetwork)
	network, err := networkname.New(networkID)
	if err != nil {
		t.Fatal(err)
	}
	address := netip.MustParseAddr("172.29.2.9")
	authority := backingchange.ManagedEndpointAuthority{
		UpstreamNetwork: backingchange.ManagedEndpointNetwork{ID: networkID, DockerID: bridgeID},
		Transition: backingendpoint.ManagedTransition{ServiceID: ids.New(ids.KindService),
			After: backingendpoint.ManagedRoute{Upstream: address}},
	}
	alias := backingendpoint.New(authority.Transition.ServiceID)
	for _, test := range []struct {
		name  string
		alter func(*managedPostgresStartedContainer, *managedPostgresStartedEndpoint)
	}{
		{name: "approved"},
		{name: "old start", alter: func(actual *managedPostgresStartedContainer, _ *managedPostgresStartedEndpoint) {
			actual.State.StartedAt = admittedAt.Add(-time.Second)
		}},
		{name: "wrong retained config", alter: func(actual *managedPostgresStartedContainer, _ *managedPostgresStartedEndpoint) {
			actual.Labels["com.docker.compose.config-hash"] = strings.Repeat("0", 64)
		}},
		{name: "wrong adopted volume", alter: func(actual *managedPostgresStartedContainer, _ *managedPostgresStartedEndpoint) {
			actual.Mounts[0].Name = "another-volume"
		}},
		{name: "wrong bridge", alter: func(_ *managedPostgresStartedContainer, endpoint *managedPostgresStartedEndpoint) {
			endpoint.NetworkID = strings.Repeat("e", 64)
		}},
		{name: "wrong static IP", alter: func(_ *managedPostgresStartedContainer, endpoint *managedPostgresStartedEndpoint) {
			endpoint.IPAMConfig.IPv4Address = "172.29.2.10"
		}},
		{name: "proxy alias shadowed", alter: func(_ *managedPostgresStartedContainer, endpoint *managedPostgresStartedEndpoint) {
			endpoint.DNSNames = []string{strings.ToUpper(alias) + "."}
		}},
		{name: "restart armed", alter: func(actual *managedPostgresStartedContainer, _ *managedPostgresStartedEndpoint) {
			actual.RestartName = "always"
		}},
		{name: "host ports published", alter: func(actual *managedPostgresStartedContainer, _ *managedPostgresStartedEndpoint) {
			actual.PublishAllPorts = true
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			spec, base, hash := dormantPostgresFixture()
			base.Network, spec.network = network, network
			base.SandboxID, base.SandboxKey = strings.Repeat("1", 64), "/var/run/docker/netns/test"
			base.Ports = map[string][]struct{}{"5432/tcp": nil}
			base.State = &dormantPostgresState{
				Status:    "running",
				Running:   true,
				PID:       50,
				StartedAt: now.Add(-time.Second),
			}
			volume := ids.New(ids.KindVolume)
			candidate := executionplan.DormantBackingCandidate{
				Input:          workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("3", 64)},
				ArtifactID:     ids.New(ids.KindConfig),
				ContainerID:    base.ID,
				LocalImageID:   base.Image,
				ConfigSHA256:   hash,
				DataVolumeID:   volume,
				DataDockerName: "gp_vol_" + strings.ToLower(volume),
				DataDevice:     1,
				DataInode:      2,
			}
			spec.data.DockerName = candidate.DataDockerName
			base.Mounts[0].Name = candidate.DataDockerName
			endpoint := &managedPostgresStartedEndpoint{managedRestoreDormantEndpoint: managedRestoreDormantEndpoint{
				dormantPostgresEndpoint: dormantPostgresEndpoint{EndpointID: endpointID, IPAddress: address.String()},
				NetworkID:               bridgeID,
			}}
			endpoint.IPAMConfig = &struct {
				IPv4Address  string
				IPv6Address  string
				LinkLocalIPs []string
			}{IPv4Address: address.String()}
			actual := managedPostgresStartedContainer{
				dormantPostgresContainer: base,
				Created:                  admittedAt.Add(-time.Minute),
				Networks:                 map[string]*managedPostgresStartedEndpoint{network: endpoint},
				RestartName:              "no",
			}
			if test.alter != nil {
				test.alter(&actual, endpoint)
			}
			commands := runner.NewFake()
			commands.RunFunc = func(_ context.Context, cmd runner.RunCmdOpts) (runner.Result, error) {
				if !slices.Equal(
					cmd.Args,
					[]string{"container", "inspect", "--format", dormantManagedContainerFormat, candidate.ContainerID},
				) {
					t.Fatalf("unexpected readback command: %v", cmd.Args)
				}
				return dormantTestJSON(t, actual), nil
			}
			proof, err := inspectManagedPostgresStartedContainer(
				t.Context(),
				commands,
				spec,
				candidate,
				authority,
				admittedAt,
				deadline,
			)
			if test.alter == nil {
				if err != nil || proof.Prepared != candidate || proof.Address != address.String() ||
					proof.EndpointID != endpointID {
					t.Fatalf("wrong readback: %+v %v", proof, err)
				}
			} else if err == nil {
				t.Fatal("foreign or unsafe candidate was acknowledged")
			}
		})
	}
}

func TestManagedPostgresStartBridgeRequiresExactRunningOccupants(t *testing.T) {
	const network = "reviewed-private-bridge"
	bridgeID, proxyID := strings.Repeat("a", 64), strings.Repeat("b", 64)
	proxyEndpointID, candidateID := strings.Repeat("c", 64), strings.Repeat("d", 64)
	candidateEndpointID, originalID := strings.Repeat("e", 64), strings.Repeat("f", 64)
	topology := backingchange.ManagedPostgresTopology{
		Primary: backingchange.FenceTarget{
			ProjectID:     ids.New(ids.KindProject),
			EnvironmentID: ids.New(ids.KindEnvironment),
			ContainerID:   originalID,
		},
		Proxy: backingchange.ManagedEndpointProxy{
			ContainerID: proxyID,
		}, ProxyUpstreamIP: netip.MustParseAddr("172.29.2.3"),
		ProxyUpstreamEndpointID: proxyEndpointID, SpareIP: netip.MustParseAddr("172.29.2.9"),
		UpstreamNetwork: backingchange.ManagedEndpointNetwork{
			DockerID: bridgeID,
		}, UpstreamSubnet: netip.MustParsePrefix("172.29.2.0/28"),
	}
	started := StartedPostgresRestore{
		Prepared:   executionplan.DormantBackingCandidate{ContainerID: candidateID},
		EndpointID: candidateEndpointID,
	}
	for _, test := range []struct {
		name        string
		running     bool
		addOriginal bool
		public      bool
		movedProxy  bool
	}{
		{name: "before start"},
		{name: "after start", running: true},
		{name: "original still attached", running: true, addOriginal: true},
		{name: "public bridge", public: true},
		{name: "proxy changed endpoint", movedProxy: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			observedProxyID := proxyEndpointID
			if test.movedProxy {
				observedProxyID = strings.Repeat("0", 64)
			}
			members := map[string]any{
				proxyID: map[string]string{
					"EndpointID":  observedProxyID,
					"IPv4Address": "172.29.2.3/28",
					"IPv6Address": "",
				},
			}
			var proof *StartedPostgresRestore
			if test.running {
				proof = &started
				members[candidateID] = map[string]string{
					"EndpointID":  candidateEndpointID,
					"IPv4Address": "172.29.2.9/28",
					"IPv6Address": "",
				}
			}
			if test.addOriginal {
				members[originalID] = map[string]string{
					"EndpointID":  strings.Repeat("1", 64),
					"IPv4Address": "172.29.2.7/28",
					"IPv6Address": "",
				}
			}
			commands := runner.NewFake()
			commands.RunFunc = func(_ context.Context, cmd runner.RunCmdOpts) (runner.Result, error) {
				if len(cmd.Args) != 5 || cmd.Args[0] != "network" || cmd.Args[1] != "inspect" ||
					cmd.Args[4] != bridgeID {
					t.Fatalf("unexpected bridge command %v", cmd.Args)
				}
				return dormantTestJSON(t, map[string]any{
					"Id": bridgeID, "Name": network, "Driver": "bridge", "Scope": "local", "Internal": !test.public,
					"Labels": map[string]string{"com.groundplane.managed": "true", "com.groundplane.kind": "network",
						"com.groundplane.project-id": topology.Primary.ProjectID, "com.groundplane.environment-id": topology.Primary.EnvironmentID},
					"Containers": members,
				}), nil
			}
			err := verifyManagedPostgresStartBridge(t.Context(), commands, network, topology, proof)
			if (err != nil) != (test.addOriginal || test.public || test.movedProxy) {
				t.Fatalf("unexpected bridge evidence result: %v", err)
			}
		})
	}
}
