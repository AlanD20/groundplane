package ingressexecution

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"net/netip"
	"path"
	"slices"
	"strconv"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/imageref"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// PublicIngressRouter projects one acknowledged router. Compose YAML,
// arbitrary labels, mounted file contents and relay credentials stay local.
func PublicIngressRouter(hostID, environmentID string, capture EnvironmentRouterRuntime) (
	*agentpb.PublicIngressRouterTarget, error,
) {
	artifact := capture.Artifact
	if capture.HostID != hostID || capture.RemoteTarget != nil || artifact == nil ||
		artifact.OwnerKind != agentpb.ComposeOwnerKind_COMPOSE_OWNER_KIND_ENVIRONMENT ||
		artifact.OwnerId != environmentID || artifact.ProjectName != "gp-"+strings.ToLower(environmentID) ||
		ids.Validate(ids.KindConfig, artifact.ArtifactId) != nil ||
		proto.Size(artifact) > executionplan.MaximumPlanBytes || executionplan.RejectUnknown(artifact) != nil ||
		len(artifact.CanonicalYaml) == 0 || len(artifact.CanonicalYaml) > executionplan.MaximumArtifactYAMLBytes {
		return nil, invalidRemoteAuthority()
	}
	digest := sha256.Sum256(artifact.CanonicalYaml)
	if !bytes.Equal(artifact.YamlSha256, digest[:]) {
		return nil, invalidRemoteAuthority()
	}
	service, zone, err := publicIngressRouterOwners(capture)
	if err != nil {
		return nil, err
	}
	scope, err := PublicIngressRouterVolumeScope(environmentID, artifact.AuthorizedVolumeDir)
	if err != nil {
		return nil, err
	}
	labels := fixedRouterLabels(service.ExpectedLabels)
	zoneLabels := fixedRouterLabels(zone.ExpectedLabels)
	ownerLabels := 4
	if scope.TenantID != "" {
		ownerLabels++
	}
	planID := labels["com.groundplane.plan-id"]
	renderGeneration := labels["com.groundplane.render-generation"]
	generation, err := strconv.ParseUint(renderGeneration, 10, 64)
	if err != nil || strconv.FormatUint(generation, 10) != renderGeneration ||
		len(labels) != ownerLabels+8 || len(zoneLabels) != ownerLabels ||
		!matchesRouterOwnerLabels(
			labels,
			scope,
			"service",
		) || !matchesRouterOwnerLabels(zoneLabels, scope, "network") ||
		labels["com.groundplane.component-id"] != capture.ComponentID ||
		labels["com.groundplane.service-id"] != capture.ManagedServiceID ||
		service.ImageOs != "linux" || !matchesRouterImageLabels(labels, service) {
		return nil, invalidRemoteAuthority()
	}
	target := &agentpb.PublicIngressRouterTarget{
		ComponentId: capture.ComponentID, ManagedServiceId: capture.ManagedServiceID,
		PrimaryZoneId: capture.PrimaryZoneID, Listener: capture.Listener.String(),
		ConfigurationSha256: slices.Clone(capture.ConfigurationSHA256[:]), ComposeService: service.ComposeName,
		EnvironmentVolumeDir: artifact.AuthorizedVolumeDir, PlanId: planID, RenderGeneration: generation,
		ImageReference: service.ImageReference, ImageConfigSha256: slices.Clone(service.ImageConfigDigest),
		ImageArchitecture: service.ImageArchitecture, ImageVariant: service.ImageVariant,
		ImageIndexSha256: slices.Clone(service.ImageIndexDigest),
	}
	if _, err := ReadPublicIngressRouter(hostID, environmentID, target); err != nil {
		return nil, err
	}
	return target, nil
}

func publicIngressRouterOwners(
	capture EnvironmentRouterRuntime,
) (*agentpb.ComposeService, *agentpb.ComposeNetwork, error) {
	zoneName, err := networkname.New(capture.PrimaryZoneID)
	if err != nil {
		return nil, nil, err
	}
	var service *agentpb.ComposeService
	var zone *agentpb.ComposeNetwork
	for _, candidate := range capture.Artifact.Services {
		if candidate.GetOwnerComponentId() != capture.ComponentID &&
			candidate.GetServiceId() != capture.ManagedServiceID {
			continue
		}
		if service != nil || candidate.GetOwnerComponentId() != capture.ComponentID ||
			candidate.GetServiceId() != capture.ManagedServiceID || candidate.GetExpectedReplicas() != 1 ||
			candidate.GetRole() != agentpb.ComposeServiceRole_COMPOSE_SERVICE_ROLE_UNSPECIFIED {
			return nil, nil, invalidRemoteAuthority()
		}
		service = candidate
	}
	for _, candidate := range capture.Artifact.Networks {
		if candidate.GetNetworkId() != capture.PrimaryZoneID && candidate.GetDockerName() != zoneName {
			continue
		}
		if zone != nil || candidate.GetNetworkId() != capture.PrimaryZoneID || candidate.GetDockerName() != zoneName {
			return nil, nil, invalidRemoteAuthority()
		}
		zone = candidate
	}
	if service == nil || zone == nil || len(service.ImageIndexDigest) != sha256.Size ||
		len(service.ImageChildDigest) != sha256.Size ||
		service.ImageReference != service.ImageRepository+"@sha256:"+hex.EncodeToString(service.ImageChildDigest) {
		return nil, nil, invalidRemoteAuthority()
	}
	return service, zone, nil
}

func fixedRouterLabels(pairs []*agentpb.LabelPair) map[string]string {
	values := make(map[string]string, len(pairs))
	previous := ""
	for _, pair := range pairs {
		if pair.GetKey() <= previous || pair.GetValue() == "" {
			return nil
		}
		previous = pair.Key
		values[pair.Key] = pair.Value
	}
	return values
}

func matchesRouterOwnerLabels(values map[string]string, scope environmentpath.Scope, kind string) bool {
	return values["com.groundplane.managed"] == "true" && values["com.groundplane.kind"] == kind &&
		values["com.groundplane.environment-id"] == scope.EnvironmentID &&
		values["com.groundplane.project-id"] == scope.ProjectID && values["com.groundplane.tenant-id"] == scope.TenantID
}

func matchesRouterImageLabels(values map[string]string, service *agentpb.ComposeService) bool {
	platform := "linux/" + service.ImageArchitecture
	if service.ImageVariant != "" {
		platform += "/" + service.ImageVariant
	}
	return values["com.groundplane.image-index-digest"] == "sha256:"+hex.EncodeToString(service.ImageIndexDigest) &&
		values["com.groundplane.image-child-digest"] == "sha256:"+hex.EncodeToString(service.ImageChildDigest) &&
		values["com.groundplane.image-config-digest"] == "sha256:"+hex.EncodeToString(service.ImageConfigDigest) &&
		values["com.groundplane.image-platform"] == platform
}

func PublicIngressRouterVolumeScope(environmentID, volumeDir string) (environmentpath.Scope, error) {
	const maximumVolumeDirBytes = 4096
	if len(volumeDir) > maximumVolumeDirBytes {
		return environmentpath.Scope{}, invalidRemoteAuthority()
	}
	root := path.Dir(path.Dir(path.Dir(volumeDir)))
	scope, err := environmentpath.Parse(root, volumeDir)
	if err != nil || scope.EnvironmentID != environmentID {
		return environmentpath.Scope{}, invalidRemoteAuthority()
	}
	return scope, nil
}

func ReadPublicIngressRouter(hostID, environmentID string, target *agentpb.PublicIngressRouterTarget) (
	EnvironmentRouterRuntime, error,
) {
	var zero EnvironmentRouterRuntime
	if target == nil || executionplan.RejectUnknown(target) != nil ||
		ids.Validate(ids.KindHost, hostID) != nil || ids.Validate(ids.KindComponent, target.ComponentId) != nil ||
		ids.Validate(
			ids.KindService,
			target.ManagedServiceId,
		) != nil || ids.Validate(ids.KindPlan, target.PlanId) != nil ||
		target.RenderGeneration == 0 || len(target.ConfigurationSha256) != sha256.Size ||
		[sha256.Size]byte(target.ConfigurationSha256) == [sha256.Size]byte{} ||
		len(
			target.ImageConfigSha256,
		) != sha256.Size || [sha256.Size]byte(target.ImageConfigSha256) == [sha256.Size]byte{} ||
		len(
			target.ImageIndexSha256,
		) != sha256.Size || [sha256.Size]byte(target.ImageIndexSha256) == [sha256.Size]byte{} ||
		target.ComposeService != "caddy" && target.ComposeService != "envoy" ||
		!imageref.IsDigestPinned(target.ImageReference) ||
		target.ImageArchitecture != "amd64" && target.ImageArchitecture != "arm64" ||
		target.ImageVariant != "" && (target.ImageArchitecture != "arm64" || target.ImageVariant != "v8") {
		return zero, invalidRemoteAuthority()
	}
	if _, err := networkname.New(target.PrimaryZoneId); err != nil {
		return zero, err
	}
	if _, err := PublicIngressRouterVolumeScope(environmentID, target.EnvironmentVolumeDir); err != nil {
		return zero, err
	}
	listener, err := netip.ParseAddrPort(target.Listener)
	if err != nil || listener.String() != target.Listener || !listener.Addr().Is4() ||
		!listener.Addr().IsPrivate() || listener.Port() != 80 {
		return zero, invalidRemoteAuthority()
	}
	return EnvironmentRouterRuntime{
		HostID: hostID, ComponentID: target.ComponentId, ManagedServiceID: target.ManagedServiceId,
		PrimaryZoneID: target.PrimaryZoneId, Listener: listener, RemoteTarget: proto.CloneOf(target),
		ConfigurationSHA256: [sha256.Size]byte(target.ConfigurationSha256),
	}, nil
}

// PublicIngressEndpointMatches permits exactly the reviewed router listener
// for routed traffic. Ordinary direct ingress still selects a sealed proxy.
func PublicIngressEndpointMatches(route *agentpb.PublicIngressObservationRoute, endpoint string) bool {
	if route.GetRouter() != nil {
		return route.Router.Listener == endpoint && !slices.Contains(route.Addresses, endpoint)
	}
	return slices.Contains(route.GetAddresses(), endpoint)
}
