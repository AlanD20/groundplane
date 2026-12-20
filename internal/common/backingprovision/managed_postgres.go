package backingprovision

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/netip"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ipam"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// ManagedPostgresProvision describes fresh placement and the complete sealed
// Compose and environment descriptor bytes. Physical Docker IDs and start
// times belong to installation readback, not to this desired input.
type ManagedPostgresProvision struct {
	PlanID           string                       `json:"plan_id"`
	TaskID           string                       `json:"task_id"`
	WorkItemID       string                       `json:"work_item_id"`
	Placement        workexecution.Placement      `json:"placement"`
	ProjectID        string                       `json:"project_id"`
	EnvironmentID    string                       `json:"environment_id"`
	ServiceID        string                       `json:"service_id"`
	PrimaryID        string                       `json:"primary_id"`
	PrimaryImageID   string                       `json:"primary_image_id"`
	ProxyID          string                       `json:"proxy_id"`
	ProxyImageID     string                       `json:"proxy_image_id"`
	VolumeRoot       string                       `json:"volume_root"`
	DataVolumeID     string                       `json:"data_volume_id"`
	ConsumerID       string                       `json:"consumer_id"`
	ConsumerSubnet   netip.Prefix                 `json:"consumer_subnet"`
	ConsumerInternal bool                         `json:"consumer_internal"`
	UpstreamID       string                       `json:"upstream_id"`
	UpstreamSubnet   netip.Prefix                 `json:"upstream_subnet"`
	ProxyIP          netip.Addr                   `json:"proxy_ip"`
	SpareIP          netip.Addr                   `json:"spare_ip"`
	Route            backingendpoint.ManagedRoute `json:"route"`
	Compose          []byte                       `json:"compose"`
	Environment      []byte                       `json:"environment"`
}

func ManagedPostgresBootstrapConfigurationID(planID string) (string, error) {
	at, err := ids.Timestamp(ids.KindPlan, planID)
	if err != nil {
		return "", err
	}
	return ids.DeriveAt(ids.KindConfig, at, planID, "managed-postgres-bootstrap-configuration"), nil
}

// CaptureManagedPostgresProvision binds the native plan reference to exact
// topology and runtime bytes. No file contains resolved environment values.
func CaptureManagedPostgresProvision(input ManagedPostgresProvision) ([]byte, workexecution.Input, error) {
	if err := input.validate(); err != nil {
		return nil, workexecution.Input{}, err
	}
	raw, err := json.Marshal(input)
	if err != nil {
		return nil, workexecution.Input{}, errs.Wrap(errs.KindInternal, err)
	}
	if len(raw) > MaximumInputBytes {
		return nil, workexecution.Input{}, invalidManagedPostgresProvision()
	}
	digest := sha256.Sum256(append([]byte("groundplane-managed-postgres-provision-v1\n"), raw...))
	return raw, workexecution.Input{ID: input.PlanID, SHA256: hex.EncodeToString(digest[:])}, nil
}

// OpenManagedPostgresProvision gives an active forward attempt only the exact
// installation plan captured for its Task, work item and host.
func OpenManagedPostgresProvision(attempt workexecution.Attempt, identity workexecution.Identity, raw []byte) (
	ManagedPostgresProvision, error,
) {
	var zero ManagedPostgresProvision
	if attempt.Validate() != nil || identity != attempt.Executor || identity.Executor != workexecution.Agent ||
		attempt.Direction != workexecution.Forward || attempt.StartedAt == nil || attempt.FinishedAt != nil {
		return zero, invalidManagedPostgresProvision()
	}
	input, reference, err := DecodeManagedPostgresProvision(raw)
	if err != nil || reference != attempt.Input || input.TaskID != attempt.TaskID ||
		input.WorkItemID != attempt.WorkItemID ||
		input.Placement.HostID != identity.HostID {
		return zero, invalidManagedPostgresProvision()
	}
	return input, nil
}

// DecodeManagedPostgresProvision reopens the sealed provisioning capture.
// Authorization still belongs to the native attempt that owns its reference.
func DecodeManagedPostgresProvision(raw []byte) (ManagedPostgresProvision, workexecution.Input, error) {
	var zero, input ManagedPostgresProvision
	if len(raw) == 0 || len(raw) > MaximumInputBytes || json.Unmarshal(raw, &input) != nil {
		return zero, workexecution.Input{}, invalidManagedPostgresProvision()
	}
	canonical, reference, err := CaptureManagedPostgresProvision(input)
	if err != nil || !bytes.Equal(canonical, raw) {
		return zero, workexecution.Input{}, invalidManagedPostgresProvision()
	}
	return input, reference, nil
}

// Claims holds both logical and physical resources under the same native
// operation, including the two networks and both exact runtime identities.
func (input ManagedPostgresProvision) Claims() []workexecution.Claim {
	scopes := []string{input.EnvironmentID, input.ServiceID, input.PrimaryID, input.ProxyID,
		input.ConsumerID, input.UpstreamID, input.DataVolumeID}
	claims := make([]workexecution.Claim, 0, len(scopes)*2)
	for _, scope := range scopes {
		claims = append(claims, workexecution.Claim{ScopeID: scope},
			workexecution.Claim{HostID: input.Placement.HostID, ScopeID: scope})
	}
	return claims
}

// VerifyInstalledTopology joins the exact planned configuration to the
// observed Docker identities. The installed owner supplies the authoritative
// desired-head revision. This check can also validate the pre-readback input.
func (input ManagedPostgresProvision) VerifyInstalledTopology(topology backingchange.ManagedPostgresTopology) error {
	if err := input.validate(); err != nil {
		return err
	}
	artifact, err := executionplan.OpenNativePredecessorArtifact(input.EnvironmentID, input.Compose)
	if err != nil {
		return err
	}
	artifactDigest := sha256.Sum256(input.Compose)
	primary, proxy := topology.Primary, topology.Proxy
	if topology.Validate() != nil || topology.HostID != input.Placement.HostID ||
		topology.ServiceID != input.ServiceID ||
		topology.RenderGeneration != 1 ||
		primary.RenderGeneration != 1 ||
		proxy.RenderGeneration != 1 ||
		primary.ProjectID != input.ProjectID ||
		primary.EnvironmentID != input.EnvironmentID ||
		primary.AppliedPlanID != input.PlanID ||
		proxy.AppliedPlanID != input.PlanID ||
		primary.ServiceID != input.PrimaryID ||
		primary.ImageID != input.PrimaryImageID ||
		primary.RestartPolicy != (backingchange.RestartPolicy{Name: "unless-stopped"}) ||
		proxy.ServiceID != input.ProxyID ||
		proxy.ImageID != input.ProxyImageID ||
		topology.PrimaryArtifactID != artifact.ArtifactId ||
		topology.PrimaryArtifactSHA256 != hex.EncodeToString(artifactDigest[:]) ||
		primary.DataVolumeID != input.DataVolumeID ||
		primary.DataVolumeKey != artifact.Volumes[0].ComposeName ||
		topology.ConsumerNetwork.ID != input.ConsumerID ||
		ipam.ValidateUsableIPv4(input.ConsumerSubnet, topology.ConsumerIP) != nil ||
		topology.ConsumerIP == input.ConsumerSubnet.Addr().Next() ||
		topology.UpstreamNetwork.ID != input.UpstreamID ||
		topology.UpstreamSubnet != input.UpstreamSubnet ||
		topology.ProxyUpstreamIP != input.ProxyIP ||
		topology.SpareIP != input.SpareIP ||
		topology.Route != input.Route {
		return invalidManagedPostgresProvision()
	}
	return nil
}

func (input ManagedPostgresProvision) validate() error {
	if ids.Validate(ids.KindPlan, input.PlanID) != nil || ids.Validate(ids.KindTask, input.TaskID) != nil ||
		ids.Validate(ids.KindWorkItem, input.WorkItemID) != nil || input.Placement.Executor != workexecution.Agent ||
		input.Placement.Validate() != nil || ids.Validate(ids.KindService, input.ServiceID) != nil ||
		ids.Validate(ids.KindService, input.PrimaryID) != nil || ids.Validate(ids.KindService, input.ProxyID) != nil ||
		input.ServiceID == input.PrimaryID || input.ServiceID == input.ProxyID || input.PrimaryID == input.ProxyID ||
		!workloadimage.LocalIDValid(input.PrimaryImageID) || !workloadimage.LocalIDValid(input.ProxyImageID) ||
		input.PrimaryImageID == input.ProxyImageID || ids.Validate(ids.KindVolume, input.DataVolumeID) != nil ||
		ids.Validate(
			ids.KindNetwork,
			input.ConsumerID,
		) != nil || ids.Validate(ids.KindNetwork, input.UpstreamID) != nil ||
		input.ConsumerID == input.UpstreamID || input.Route.Generation != 1 || !input.ConsumerSubnet.IsValid() ||
		!input.UpstreamSubnet.IsValid() || input.ConsumerSubnet != input.ConsumerSubnet.Masked() ||
		input.UpstreamSubnet != input.UpstreamSubnet.Masked() || !input.ConsumerSubnet.Addr().Is4() ||
		!input.ConsumerSubnet.Addr().IsPrivate() || !input.UpstreamSubnet.Addr().Is4() ||
		!input.UpstreamSubnet.Addr().IsPrivate() || input.ConsumerSubnet.Overlaps(input.UpstreamSubnet) ||
		input.ProxyIP == input.SpareIP || input.ProxyIP == input.Route.Upstream || input.SpareIP == input.Route.Upstream {
		return invalidManagedPostgresProvision()
	}
	for _, ip := range []netip.Addr{input.ProxyIP, input.Route.Upstream, input.SpareIP} {
		if !ip.IsPrivate() || ip == input.UpstreamSubnet.Addr().Next() ||
			ipam.ValidateUsableIPv4(input.UpstreamSubnet, ip) != nil {
			return invalidManagedPostgresProvision()
		}
	}
	return input.validateArtifacts()
}

func (input ManagedPostgresProvision) validateArtifacts() error {
	directory, err := environmentpath.Derive(
		input.VolumeRoot,
		environmentpath.Scope{ProjectKind: environmentpath.ProjectKindBacking,
			ProjectID: input.ProjectID, EnvironmentID: input.EnvironmentID},
	)
	if err != nil {
		return err
	}
	artifact, err := executionplan.OpenNativePredecessorArtifact(input.EnvironmentID, input.Compose)
	if err != nil || artifact.GetAuthorizedVolumeDir() != directory ||
		executionplan.ValidateCapturedArtifact(input.PlanID, 1, artifact) != nil ||
		len(artifact.GetServices()) != 2 || len(artifact.GetNetworks()) != 2 || len(artifact.GetVolumes()) != 1 {
		return invalidManagedPostgresProvision()
	}
	primaryName, proxyName := "gp-db-instance-"+strings.ToLower(
		input.PrimaryID,
	), "gp-db-proxy-"+strings.ToLower(
		input.ProxyID,
	)
	var primary *agentpb.ComposeService
	networks := make(map[string]string, 2)
	for _, network := range artifact.Networks {
		networks[network.NetworkId] = network.ComposeName
	}
	for _, service := range artifact.Services {
		if service.GetExpectedReplicas() != 1 || service.GetOwnerComponentId() != "" ||
			service.GetRole() != agentpb.ComposeServiceRole_COMPOSE_SERVICE_ROLE_UNSPECIFIED {
			return invalidManagedPostgresProvision()
		}
		switch {
		case service.ServiceId == input.PrimaryID && service.ComposeName == primaryName && service.ImageReference == input.PrimaryImageID:
			primary = service
		case service.ServiceId == input.ProxyID && service.ComposeName == proxyName && service.ImageReference == input.ProxyImageID:
		default:
			return invalidManagedPostgresProvision()
		}
	}
	volume := artifact.Volumes[0]
	if primary == nil || !primary.HasHealthcheck || volume.VolumeId != input.DataVolumeID ||
		volume.ComposeName != "db-"+strings.ToLower(input.DataVolumeID) ||
		volume.DockerName != "gp_vol_"+strings.ToLower(input.DataVolumeID) {
		return invalidManagedPostgresProvision()
	}
	if socket, err := postgres16protocol.SelectSocketVolume(artifact, primary); err != nil || socket == nil {
		return invalidManagedPostgresProvision()
	}
	var file agentpb.MaterializeFile
	if len(input.Environment) == 0 || len(input.Environment) > MaximumInputBytes ||
		proto.Unmarshal(input.Environment, &file) != nil ||
		executionplan.ValidateCapturedMaterializations(1, artifact, []*agentpb.MaterializeFile{&file}) != nil ||
		file.ServiceId != input.PrimaryID || file.ServiceName != primaryName || file.EnvironmentId != input.EnvironmentID ||
		file.Mode != 0o600 || file.OutputKind != agentpb.MaterializationOutputKind_MATERIALIZATION_OUTPUT_KIND_GENERATED_ENV {
		return invalidManagedPostgresProvision()
	}
	wire, err := (proto.MarshalOptions{Deterministic: true}).Marshal(&file)
	if err != nil || !bytes.Equal(wire, input.Environment) {
		return invalidManagedPostgresProvision()
	}
	return input.validateComposeTopology(artifact, networks[input.ConsumerID], networks[input.UpstreamID],
		primaryName, proxyName, file.Destination, primary.PostgresToolsImage)
}

func invalidManagedPostgresProvision() error {
	return errs.New(
		errs.KindValidationFailed,
		"Managed PostgreSQL installation requires exact initial placement, two owned networks and sealed runtime settings",
	)
}
