package publicingress

import (
	"encoding/hex"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func selectRouteRouter(
	environmentID string,
	capture ingressexecution.EnvironmentRouterRuntime,
) (environmentRouterTarget, error) {
	if capture.RemoteTarget == nil {
		if capture.Artifact.GetOwnerId() != environmentID {
			return environmentRouterTarget{}, conflict(
				"public ingress router evidence is outside the Route's Environment",
			)
		}
		return selectEnvironmentRouter(capture)
	}
	claim := capture.RemoteTarget
	checked, err := ingressexecution.ReadPublicIngressRouter(capture.HostID, environmentID, claim)
	if err != nil || capture.Artifact != nil || checked.ComponentID != capture.ComponentID ||
		checked.ManagedServiceID != capture.ManagedServiceID || checked.PrimaryZoneID != capture.PrimaryZoneID ||
		checked.Listener != capture.Listener || checked.ConfigurationSHA256 != capture.ConfigurationSHA256 {
		return environmentRouterTarget{}, conflict("remote Environment router target differs from its capture")
	}
	scope, _ := ingressexecution.PublicIngressRouterVolumeScope(environmentID, claim.EnvironmentVolumeDir)
	_, child, _ := strings.Cut(claim.ImageReference, "@sha256:")
	childDigest, _ := hex.DecodeString(child)
	zoneName, _ := networkname.New(capture.PrimaryZoneID)
	platform := "linux/" + claim.ImageArchitecture
	if claim.ImageVariant != "" {
		platform += "/" + claim.ImageVariant
	}
	service := &agentpb.ComposeService{
		ServiceId: claim.ManagedServiceId, OwnerComponentId: claim.ComponentId, ComposeName: claim.ComposeService,
		ImageReference: claim.ImageReference, ImageChildDigest: childDigest, ImageConfigDigest: claim.ImageConfigSha256,
		ImageOs: "linux", ImageArchitecture: claim.ImageArchitecture, ImageVariant: claim.ImageVariant,
		ExpectedLabels: append(
			remoteRouterOwnerLabels(scope),
			&agentpb.LabelPair{Key: "com.groundplane.plan-id", Value: claim.PlanId},
			&agentpb.LabelPair{
				Key:   "com.groundplane.render-generation",
				Value: strconv.FormatUint(claim.RenderGeneration, 10),
			},
			&agentpb.LabelPair{
				Key:   "com.groundplane.image-index-digest",
				Value: "sha256:" + hex.EncodeToString(claim.ImageIndexSha256),
			},
			&agentpb.LabelPair{Key: "com.groundplane.image-child-digest", Value: "sha256:" + child},
			&agentpb.LabelPair{
				Key:   "com.groundplane.image-config-digest",
				Value: "sha256:" + hex.EncodeToString(claim.ImageConfigSha256),
			},
			&agentpb.LabelPair{Key: "com.groundplane.image-platform", Value: platform},
		),
	}
	zone := &agentpb.ComposeNetwork{
		NetworkId:      claim.PrimaryZoneId,
		DockerName:     zoneName,
		ExpectedLabels: remoteRouterOwnerLabels(scope),
	}
	result := environmentRouterTarget{
		capture: capture, service: service, zone: zone, environmentID: environmentID,
		project:    "gp-" + strings.ToLower(environmentID),
		sourcePath: filepath.Join(claim.EnvironmentVolumeDir, "components", claim.ComposeService),
		targetPath: "/etc/caddy/Caddyfile",
	}
	if claim.ComposeService == "envoy" {
		result.targetPath = "/etc/envoy/router.input"
	}
	return result, nil
}

func remoteRouterOwnerLabels(scope environmentpath.Scope) []*agentpb.LabelPair {
	labels := []*agentpb.LabelPair{{Key: "com.groundplane.project-id", Value: scope.ProjectID}}
	if scope.TenantID != "" {
		labels = append(labels, &agentpb.LabelPair{Key: "com.groundplane.tenant-id", Value: scope.TenantID})
	}
	return labels
}
