package publicingress

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/netip"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/client"
)

func TestEnvironmentRouterProofRejectsDrift(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(*environmentRouterFake, *environmentRouterCommands)
	}{
		{name: "exact", setup: func(*environmentRouterFake, *environmentRouterCommands) {}},
		{name: "wrong image", setup: func(engine *environmentRouterFake, _ *environmentRouterCommands) {
			engine.actual.Image = "sha256:" + strings.Repeat("a", 64)
		}},
		{name: "process restarted", setup: func(engine *environmentRouterFake, _ *environmentRouterCommands) {
			engine.restart = true
		}},
		{name: "duplicate address", setup: func(engine *environmentRouterFake, _ *environmentRouterCommands) {
			engine.addDuplicateAddress()
		}},
		{name: "shadow mount", setup: func(engine *environmentRouterFake, _ *environmentRouterCommands) {
			engine.actual.Mounts = append(engine.actual.Mounts, container.MountPoint{Destination: "/etc/caddy/Caddyfile"})
		}},
		{name: "wrong source", setup: func(_ *environmentRouterFake, commands *environmentRouterCommands) {
			commands.sha = strings.Repeat("a", 64)
		}},
		{name: "changed source", setup: func(_ *environmentRouterFake, commands *environmentRouterCommands) {
			commands.changeSource = true
		}},
		{name: "staged config only", setup: func(_ *environmentRouterFake, commands *environmentRouterCommands) {
			commands.body = `{"routes":[]}`
		}},
		{name: "loopback redirect", setup: func(_ *environmentRouterFake, commands *environmentRouterCommands) {
			commands.status = "302 Found"
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			target, engine := environmentRouterFixture(t)
			commands := &environmentRouterCommands{
				t: t, sha: hex.EncodeToString(target.capture.ConfigurationSHA256[:]),
				body: `{ "routes": [ "captured" ] }`, status: "200 OK",
			}
			tc.setup(engine, commands)
			probed := 0
			result, err := verifyEnvironmentRouter(t.Context(), target, engine, commands,
				func(_ context.Context, address netip.AddrPort) error {
					probed++
					if address != target.capture.Listener {
						t.Fatalf("uncaptured listener: %s", address)
					}
					return nil
				})
			if tc.name == "exact" {
				want := ingressexecution.EnvironmentRouterWitness{
					ContainerID: engine.actual.ID, NetworkID: engine.bridge.ID, Listener: target.capture.Listener,
				}
				if err != nil || result != want || engine.inspections != 2 || probed != 1 {
					t.Fatalf("witness=%+v err=%v reads=%d probes=%d", result, err, engine.inspections, probed)
				}
				return
			}
			if err == nil || result != (ingressexecution.EnvironmentRouterWitness{}) {
				t.Fatalf("drift produced witness=%+v err=%v", result, err)
			}
		})
	}
}

type environmentRouterFake struct {
	actual      container.InspectResponse
	bridge      network.Inspect
	inspections int
	restart     bool
}

func (fake *environmentRouterFake) ContainerList(
	context.Context, client.ContainerListOptions,
) (client.ContainerListResult, error) {
	return client.ContainerListResult{Items: []container.Summary{{ID: fake.actual.ID}}}, nil
}

func (fake *environmentRouterFake) ContainerInspect(
	context.Context, string, client.ContainerInspectOptions,
) (client.ContainerInspectResult, error) {
	fake.inspections++
	actual := fake.actual
	if fake.restart && fake.inspections == 2 {
		changed := *actual.State
		changed.Pid++
		actual.State = &changed
	}
	return client.ContainerInspectResult{Container: actual}, nil
}

func (fake *environmentRouterFake) NetworkInspect(
	context.Context, string, client.NetworkInspectOptions,
) (client.NetworkInspectResult, error) {
	return client.NetworkInspectResult{Network: fake.bridge}, nil
}

func (fake *environmentRouterFake) addDuplicateAddress() {
	fake.bridge.Containers[strings.Repeat("6", 64)] = fake.bridge.Containers[fake.actual.ID]
}

type environmentRouterCommands struct {
	runner.Runner
	t            *testing.T
	sha          string
	status       string
	body         string
	sourceReads  int
	changeSource bool
}

func (commands *environmentRouterCommands) Run(_ context.Context, opts runner.RunCmdOpts) (runner.Result, error) {
	if len(opts.Args) < 4 || !opts.ReplaceEnv || opts.CaptureLimitBytes <= 0 || opts.Name != "docker" ||
		opts.Args[0] != "container" || opts.Args[1] != "exec" || opts.Args[2] != strings.Repeat("1", 64) {
		commands.t.Fatalf("uncaptured process options: %+v", opts)
	}
	switch strings.Join(opts.Args[3:], " ") {
	case "sha256sum -- /etc/caddy/Caddyfile":
		commands.sourceReads++
		digest := commands.sha
		if commands.sourceReads == 2 && commands.changeSource {
			digest = strings.Repeat("a", 64)
		}
		return runner.Result{Stdout: []byte(digest + "  /etc/caddy/Caddyfile\n")}, nil
	case "caddy adapt --config /etc/caddy/Caddyfile --adapter caddyfile":
		return runner.Result{Stdout: []byte(`{"routes":["captured"]}`)}, nil
	case "sh -ec " + readEnvironmentCaddyConfig:
		return runner.Result{
			Stdout: []byte(
				"HTTP/1.0 " + commands.status + "\r\nContent-Type: application/json\r\n\r\n" + commands.body,
			),
		}, nil
	default:
		commands.t.Fatalf("unexpected process: %v", opts.Args)
		return runner.Result{}, nil
	}
}

func environmentRouterFixture(t *testing.T) (environmentRouterTarget, *environmentRouterFake) {
	t.Helper()
	componentID, serviceID := ids.New(ids.KindComponent), ids.New(ids.KindService)
	environmentID, zoneID := ids.New(ids.KindEnvironment), ids.New(ids.KindNetwork)
	zoneName, err := networkname.New(zoneID)
	if err != nil {
		t.Fatal(err)
	}
	source := []byte("captured renderer output")
	digest := sha256.Sum256(source)
	service := &agentpb.ComposeService{
		ServiceId: serviceID, ComposeName: "caddy", ExpectedReplicas: 1, OwnerComponentId: componentID,
		ImageRepository:  "docker.io/library/caddy",
		ImageChildDigest: bytes.Repeat([]byte{0x22}, 32), ImageConfigDigest: bytes.Repeat([]byte{0x33}, 32),
		ImageIndexDigest: bytes.Repeat([]byte{0x44}, 32), ImageOs: "linux", ImageArchitecture: "amd64",
		ExpectedLabels: []*agentpb.LabelPair{
			{Key: "com.groundplane.plan-id", Value: ids.New(ids.KindPlan)},
			{Key: "com.groundplane.render-generation", Value: "4"},
		},
	}
	service.ImageReference = service.ImageRepository + "@sha256:" + strings.Repeat("2", 64)
	zone := &agentpb.ComposeNetwork{NetworkId: zoneID, ComposeName: "primary", DockerName: zoneName}
	artifact := &agentpb.ComposeArtifact{
		ArtifactId: ids.New(ids.KindConfig), OwnerKind: agentpb.ComposeOwnerKind_COMPOSE_OWNER_KIND_ENVIRONMENT,
		OwnerId: environmentID, ProjectName: "gp-" + strings.ToLower(environmentID),
		CanonicalYaml: source, YamlSha256: digest[:], AuthorizedVolumeDir: "/var/lib/groundplane/vol/" + environmentID,
		Services: []*agentpb.ComposeService{service}, Networks: []*agentpb.ComposeNetwork{zone},
	}
	listener := netip.MustParseAddrPort("10.41.0.9:80")
	target, err := selectEnvironmentRouter(ingressexecution.EnvironmentRouterRuntime{
		ComponentID: componentID, ManagedServiceID: serviceID, PrimaryZoneID: zoneID,
		Listener: listener, Artifact: artifact, ConfigurationSHA256: digest,
	})
	if err != nil {
		t.Fatal(err)
	}
	endpoint := &network.EndpointSettings{
		NetworkID: strings.Repeat("2", 64), EndpointID: strings.Repeat("3", 64), IPAddress: listener.Addr(),
	}
	actual := container.InspectResponse{
		ID: strings.Repeat("1", 64), Image: "sha256:" + strings.Repeat("3", 64),
		State: &container.State{
			Status:    container.StateRunning,
			Running:   true,
			Pid:       99,
			StartedAt: "2026-11-30T12:00:00Z",
		},
		HostConfig: &container.HostConfig{},
		Config: &container.Config{
			Image: service.ImageReference,
			Labels: map[string]string{
				"com.groundplane.managed": "true", "com.groundplane.kind": "service",
				"com.groundplane.environment-id": environmentID, "com.groundplane.component-id": componentID,
				"com.groundplane.service-id": serviceID, "com.docker.compose.project": artifact.ProjectName,
				"com.docker.compose.service": "caddy", "com.docker.compose.container-number": "1",
				"com.docker.compose.oneoff": "False",
			},
		},
		NetworkSettings: &container.NetworkSettings{Networks: map[string]*network.EndpointSettings{zoneName: endpoint}},
		Mounts: []container.MountPoint{
			{Type: mount.TypeBind, Source: target.sourcePath, Destination: "/etc/caddy"},
		},
	}
	for _, label := range service.ExpectedLabels {
		actual.Config.Labels[label.Key] = label.Value
	}
	bridge := network.Inspect{
		Network: network.Network{
			ID: endpoint.NetworkID, Name: zoneName, Driver: "bridge", Scope: "local",
			Labels: map[string]string{
				"com.groundplane.managed": "true", "com.groundplane.kind": "network", "com.groundplane.environment-id": environmentID,
			},
		},
		Containers: map[string]network.EndpointResource{
			actual.ID: {EndpointID: endpoint.EndpointID, IPv4Address: netip.PrefixFrom(endpoint.IPAddress, 24)},
		},
	}
	return target, &environmentRouterFake{actual: actual, bridge: bridge}
}
