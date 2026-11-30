package publicingress

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/netip"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/envoyadmin"
	"github.com/AlanD20/groundplane/internal/common/envoyrouter"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/imageref"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/jcs"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/managedimage"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/client"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"google.golang.org/protobuf/proto"
)

type environmentRouterEngine interface {
	ContainerList(context.Context, client.ContainerListOptions) (client.ContainerListResult, error)
	ContainerInspect(context.Context, string, client.ContainerInspectOptions) (client.ContainerInspectResult, error)
	NetworkInspect(context.Context, string, client.NetworkInspectOptions) (client.NetworkInspectResult, error)
}

type environmentRouterTarget struct {
	capture                ingressexecution.EnvironmentRouterRuntime
	service                *agentpb.ComposeService
	zone                   *agentpb.ComposeNetwork
	sourcePath, targetPath string
	environmentID, project string
}

type environmentRouterIncarnation struct {
	ingressexecution.EnvironmentRouterWitness
	endpointID, startedAt string
	pid                   int
}

// VerifyEnvironmentRouter proves the same Host owns the exact router process,
// primary Zone endpoint and activated managed configuration. It reads only the
// fixed private admin endpoint and makes a TCP-only listener check.
func (local *Local) VerifyEnvironmentRouter(
	ctx context.Context,
	capture ingressexecution.EnvironmentRouterRuntime,
) (ingressexecution.EnvironmentRouterWitness, error) {
	var zero ingressexecution.EnvironmentRouterWitness
	if ctx == nil || capture.HostID != local.config.HostID {
		return zero, conflict("Environment router evidence names the wrong Host")
	}
	target, err := selectEnvironmentRouter(capture)
	if err != nil {
		return zero, err
	}
	engine, err := client.New(client.WithHost(hostDockerSocket))
	if err != nil {
		return zero, provisionError(ctx, "open the local Docker observer", err)
	}
	defer engine.Close()
	bounded, cancel := context.WithTimeout(ctx, dockerTimeout)
	defer cancel()
	return verifyEnvironmentRouter(bounded, target, engine, local.runner, probeTCP)
}

func selectEnvironmentRouter(capture ingressexecution.EnvironmentRouterRuntime) (environmentRouterTarget, error) {
	var zero environmentRouterTarget
	artifact := capture.Artifact
	wantZone, err := networkname.New(capture.PrimaryZoneID)
	if err != nil || !validPrivateOrigin(capture.Listener) || capture.Listener.Port() != 80 ||
		ids.Validate(ids.KindService, capture.ManagedServiceID) != nil ||
		ids.Validate(ids.KindComponent, capture.ComponentID) != nil ||
		capture.ConfigurationSHA256 == [sha256.Size]byte{} || artifact == nil ||
		artifact.OwnerKind != agentpb.ComposeOwnerKind_COMPOSE_OWNER_KIND_ENVIRONMENT ||
		ids.Validate(ids.KindEnvironment, artifact.OwnerId) != nil ||
		ids.Validate(ids.KindConfig, artifact.ArtifactId) != nil ||
		artifact.ProjectName != "gp-"+strings.ToLower(artifact.OwnerId) ||
		!filepath.IsAbs(artifact.AuthorizedVolumeDir) ||
		filepath.Clean(artifact.AuthorizedVolumeDir) != artifact.AuthorizedVolumeDir ||
		filepath.Base(artifact.AuthorizedVolumeDir) != artifact.OwnerId ||
		proto.Size(artifact) > executionplan.MaximumPlanBytes || executionplan.RejectUnknown(artifact) != nil {
		return zero, conflict("Environment router capture is not a sealed Environment artifact")
	}
	yamlDigest := sha256.Sum256(artifact.GetCanonicalYaml())
	if len(artifact.CanonicalYaml) == 0 || len(artifact.CanonicalYaml) > executionplan.MaximumArtifactYAMLBytes ||
		!bytes.Equal(yamlDigest[:], artifact.YamlSha256) {
		return zero, conflict("Environment router Compose digest differs from its captured bytes")
	}
	var target environmentRouterTarget
	for _, service := range artifact.Services {
		if service.GetOwnerComponentId() != capture.ComponentID && service.GetServiceId() != capture.ManagedServiceID {
			continue
		}
		if target.service != nil || service.GetOwnerComponentId() != capture.ComponentID ||
			service.GetServiceId() != capture.ManagedServiceID || service.GetExpectedReplicas() != 1 ||
			service.GetRole() != agentpb.ComposeServiceRole_COMPOSE_SERVICE_ROLE_UNSPECIFIED {
			return zero, conflict("Environment router capture does not identify exactly one managed Service")
		}
		target.service = service
	}
	for _, zone := range artifact.Networks {
		if zone.GetNetworkId() != capture.PrimaryZoneID && zone.GetDockerName() != wantZone {
			continue
		}
		if target.zone != nil || zone.GetNetworkId() != capture.PrimaryZoneID || zone.GetDockerName() != wantZone {
			return zero, conflict("Environment router capture does not identify exactly one primary Zone")
		}
		target.zone = zone
	}
	if target.service == nil || target.zone == nil {
		return zero, conflict("Environment router capture has no exact Service or primary Zone")
	}
	if !sealedEnvironmentRouterLabels(target.service, target.zone) {
		return zero, conflict("Environment router capture lacks immutable labels")
	}
	switch target.service.ComposeName {
	case "caddy":
		target.targetPath = "/etc/caddy/Caddyfile"
	case "envoy":
		target.targetPath = "/etc/envoy/router.input"
	default:
		return zero, conflict("Environment router implementation has no local observation recipe")
	}
	target.capture = capture
	target.environmentID, target.project = artifact.OwnerId, artifact.ProjectName
	target.sourcePath = filepath.Join(artifact.AuthorizedVolumeDir, "components", target.service.ComposeName)
	return target, nil
}

func sealedEnvironmentRouterLabels(service *agentpb.ComposeService, zone *agentpb.ComposeNetwork) bool {
	if len(service.ImageIndexDigest) != sha256.Size || len(service.ImageChildDigest) != sha256.Size ||
		len(service.ImageConfigDigest) != sha256.Size ||
		!imageref.IsDigestPinned(service.ImageReference) ||
		service.ImageReference != service.ImageRepository+"@sha256:"+hex.EncodeToString(service.ImageChildDigest) {
		return false
	}
	labels := make(map[string]string, len(service.ExpectedLabels))
	previous := ""
	for _, label := range service.ExpectedLabels {
		if label.GetKey() <= previous || label.GetValue() == "" {
			return false
		}
		previous = label.Key
		labels[label.Key] = label.Value
	}
	previous = ""
	for _, label := range zone.ExpectedLabels {
		if label.GetKey() <= previous || label.GetValue() == "" {
			return false
		}
		previous = label.Key
	}
	generation, err := strconv.ParseUint(labels["com.groundplane.render-generation"], 10, 64)
	return err == nil && generation > 0 &&
		labels["com.groundplane.render-generation"] == strconv.FormatUint(generation, 10) &&
		ids.Validate(ids.KindPlan, labels["com.groundplane.plan-id"]) == nil
}

func verifyEnvironmentRouter(
	ctx context.Context, target environmentRouterTarget, engine environmentRouterEngine,
	taskRunner runner.Runner, probe func(context.Context, netip.AddrPort) error,
) (ingressexecution.EnvironmentRouterWitness, error) {
	var zero ingressexecution.EnvironmentRouterWitness
	first, err := observeEnvironmentRouter(ctx, target, engine)
	if err != nil {
		return zero, err
	}
	if err := verifyEnvironmentRouterConfig(ctx, target, taskRunner, first.ContainerID); err != nil {
		return zero, err
	}
	if err := probe(ctx, first.Listener); err != nil {
		return zero, conflict("Environment router primary Zone listener is unreachable")
	}
	last, err := observeEnvironmentRouter(ctx, target, engine)
	if err != nil {
		return zero, err
	}
	if first != last || ctx.Err() != nil {
		return zero, conflict("Environment router incarnation changed during observation")
	}
	return last.EnvironmentRouterWitness, nil
}

func observeEnvironmentRouter(
	ctx context.Context, target environmentRouterTarget, engine environmentRouterEngine,
) (environmentRouterIncarnation, error) {
	var zero environmentRouterIncarnation
	capture, service, zone := target.capture, target.service, target.zone
	environmentID := target.environmentID
	listed, err := engine.ContainerList(ctx, client.ContainerListOptions{
		All: true, Limit: 2, Filters: client.Filters{}.
			Add("label", "com.groundplane.environment-id="+environmentID).
			Add("label", "com.groundplane.component-id="+capture.ComponentID),
	})
	if err != nil || len(listed.Items) != 1 || !validRuntimeID(listed.Items[0].ID) {
		return zero, conflict("Environment router must have one exact Docker incarnation")
	}
	id := listed.Items[0].ID
	inspected, err := engine.ContainerInspect(ctx, id, client.ContainerInspectOptions{})
	actual := inspected.Container
	if err != nil || actual.ID != id || !matchesEnvironmentRouterContainer(actual, target) {
		return zero, conflict("Environment router Docker incarnation differs from its capture")
	}
	endpoint := actual.NetworkSettings.Networks[zone.DockerName]
	if endpoint == nil || !validRuntimeID(endpoint.NetworkID) || !validRuntimeID(endpoint.EndpointID) ||
		endpoint.IPAddress != capture.Listener.Addr() {
		return zero, conflict("Environment router socket is outside its captured primary Zone")
	}
	observed, err := engine.NetworkInspect(ctx, endpoint.NetworkID, client.NetworkInspectOptions{})
	bridge := observed.Network
	if err != nil || bridge.ID != endpoint.NetworkID || bridge.Name != zone.DockerName ||
		bridge.Driver != "bridge" || bridge.Scope != "local" || bridge.Ingress || bridge.ConfigOnly ||
		bridge.Labels["com.groundplane.managed"] != "true" || bridge.Labels["com.groundplane.kind"] != "network" ||
		bridge.Labels["com.groundplane.environment-id"] != environmentID ||
		!matchesEnvironmentRouterLabels(bridge.Labels, zone.ExpectedLabels) {
		return zero, conflict("Environment router primary Zone Docker bridge differs from its capture")
	}
	member, exists := bridge.Containers[id]
	if !exists || member.EndpointID != endpoint.EndpointID || member.IPv4Address.Addr() != endpoint.IPAddress {
		return zero, conflict("Environment router primary Zone bridge lacks its exact endpoint")
	}
	for candidate, attached := range bridge.Containers {
		if candidate != id && attached.IPv4Address.Addr() == endpoint.IPAddress {
			return zero, conflict("Environment router primary Zone socket owner is ambiguous")
		}
	}
	platform := ocispec.Platform{
		OS:           service.ImageOs,
		Architecture: service.ImageArchitecture,
		Variant:      service.ImageVariant,
	}
	if err := managedimage.Verify(actual.Image, actual.ImageManifestDescriptor,
		"sha256:"+hex.EncodeToString(service.ImageChildDigest), "sha256:"+hex.EncodeToString(service.ImageConfigDigest),
		platform); err != nil {
		return zero, err
	}
	return environmentRouterIncarnation{
		EnvironmentRouterWitness: ingressexecution.EnvironmentRouterWitness{
			ContainerID: id,
			NetworkID:   bridge.ID,
			Listener:    capture.Listener,
		},
		endpointID: endpoint.EndpointID, startedAt: actual.State.StartedAt, pid: actual.State.Pid,
	}, nil
}

func matchesEnvironmentRouterContainer(actual container.InspectResponse, target environmentRouterTarget) bool {
	state, host, config := actual.State, actual.HostConfig, actual.Config
	if state == nil || !state.Running || state.Status != container.StateRunning || state.Paused ||
		state.Restarting || state.Dead || state.Pid <= 0 || state.StartedAt == "" ||
		host == nil || host.Privileged || host.NetworkMode.IsHost() || host.PublishAllPorts || len(host.PortBindings) != 0 ||
		config == nil || config.Image != target.service.ImageReference || actual.NetworkSettings == nil {
		return false
	}
	labels := config.Labels
	capture := target.capture
	return labels["com.groundplane.managed"] == "true" && labels["com.groundplane.kind"] == "service" &&
		labels["com.groundplane.environment-id"] == target.environmentID &&
		labels["com.groundplane.component-id"] == capture.ComponentID &&
		labels["com.groundplane.service-id"] == capture.ManagedServiceID &&
		labels["com.docker.compose.project"] == target.project &&
		labels["com.docker.compose.service"] == target.service.ComposeName &&
		labels["com.docker.compose.container-number"] == "1" && labels["com.docker.compose.oneoff"] == "False" &&
		matchesEnvironmentRouterLabels(
			labels,
			target.service.ExpectedLabels,
		) && matchesEnvironmentRouterMount(actual.Mounts, target)
}

func matchesEnvironmentRouterLabels(actual map[string]string, expected []*agentpb.LabelPair) bool {
	for _, label := range expected {
		if actual[label.Key] != label.Value {
			return false
		}
	}
	return true
}

func matchesEnvironmentRouterMount(mounts []container.MountPoint, target environmentRouterTarget) bool {
	count := 0
	expected := filepath.Dir(target.targetPath)
	for _, point := range mounts {
		destination := filepath.Clean(point.Destination)
		if destination == expected {
			if point.Type != mount.TypeBind || point.RW || point.Source != target.sourcePath {
				return false
			}
			count++
		} else if destination == "/" || destination == target.targetPath ||
			strings.HasPrefix(target.targetPath, destination+"/") {
			return false
		}
	}
	return count == 1
}

func verifyEnvironmentRouterConfig(
	ctx context.Context, target environmentRouterTarget, taskRunner runner.Runner, id string,
) error {
	run := func(limit int64, args ...string) ([]byte, error) {
		command := append([]string{"container", "exec"}, args...)
		result, err := taskRunner.Run(ctx, runner.RunCmdOpts{
			Name: "docker", Args: command, Env: dockerEnvironment, ReplaceEnv: true,
			Timeout: dockerTimeout, CaptureLimitBytes: limit,
		})
		if err != nil || ctx.Err() != nil || result.ExitCode != 0 ||
			int64(len(result.Stdout)+len(result.Stderr)) >= limit {
			return nil, conflict("Environment router could not return bounded configuration evidence")
		}
		return result.Stdout, nil
	}
	verifySource := func() error {
		raw, err := run(512, id, "sha256sum", "--", target.targetPath)
		if err != nil {
			return err
		}
		want := hex.EncodeToString(target.capture.ConfigurationSHA256[:]) + "  " + target.targetPath + "\n"
		if string(raw) != want {
			return conflict("Environment router managed file differs from its captured digest")
		}
		return nil
	}
	if err := verifySource(); err != nil {
		return err
	}
	if target.service.ComposeName == "envoy" {
		raw, err := run(
			envoyrouter.MaximumObservationBytes+1,
			"--user",
			"envoy",
			id,
			"sh",
			"-ec",
			envoyrouter.ObservationCommand,
		)
		if err != nil {
			return err
		}
		matches, err := envoyrouter.VerifyObservation(raw, target.capture.ConfigurationSHA256[:])
		if err != nil || !matches {
			return conflict("Environment Envoy active listener and routes differ from their captured configuration")
		}
	} else if err := verifyEnvironmentCaddyConfig(run, id, target.targetPath); err != nil {
		return err
	}
	return verifySource()
}

// Read only the exact Caddy loopback admin endpoint without following redirects.
const readEnvironmentCaddyConfig = "printf 'GET /config/ HTTP/1.0\\r\\nHost: localhost\\r\\n\\r\\n' | nc -w 4 127.0.0.1 2019"

func verifyEnvironmentCaddyConfig(run func(int64, ...string) ([]byte, error), id, path string) error {
	expected, err := run(maxOutput, id, "caddy", "adapt", "--config", path, "--adapter", "caddyfile")
	if err != nil {
		return err
	}
	wire, err := run(maxOutput, id, "sh", "-ec", readEnvironmentCaddyConfig)
	if err != nil {
		return err
	}
	actual, err := envoyadmin.ReadResponse(wire, maxOutput)
	if err != nil {
		return conflict("Environment Caddy loopback did not return its active configuration")
	}
	want, wantErr := jcs.Canonicalize(expected)
	got, gotErr := jcs.Canonicalize(actual)
	if wantErr != nil || gotErr != nil || !bytes.Equal(want, got) {
		return conflict("Environment Caddy active routes differ from their captured configuration")
	}
	return nil
}
