package backingservices

import (
	"net/netip"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/AlanD20/groundplane/internal/adapters"
	"github.com/AlanD20/groundplane/internal/common/backingcatalog"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ipam"
	"github.com/AlanD20/groundplane/internal/common/serviceproxy"
	"github.com/AlanD20/groundplane/internal/controller/composeidentity"
	"github.com/AlanD20/groundplane/internal/controller/environmentfile"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/pkg/errs"
	composetypes "github.com/compose-spec/compose-go/v2/types"
)

type ManagedBackingRuntimeIdentity struct {
	ID         string
	ReleaseID  string
	VolumeID   string
	UpstreamIP netip.Addr
}

// ManagedBackingTopologyInput uses previously reserved addresses and sealed
// runtime inputs. Rendering allocates no address, network, volume, or identity.
type ManagedBackingTopologyInput struct {
	ServiceID            string
	Environment          hierarchy.EnvironmentRecord
	Adapter              string
	Version              string
	CandidateSpec        adapters.CreationSpec
	Candidate            ManagedBackingRuntimeIdentity
	CandidateImageID     string
	PostgresToolsImage   string
	Prior                *ManagedBackingRuntimeIdentity
	PriorVolume          core.Volume
	ConsumerZone         core.Zone
	UpstreamNetworkID    string
	UpstreamSubnet       netip.Prefix
	ProxyID              string
	ProxyImageID         string
	ProxyUpstreamIP      netip.Addr
	ProxyGeneration      uint64
	ProxyTargetRuntimeID string
}

// ManagedBackingTopology describes Compose ownership and the exact proxy
// manifest. It is not a request to start all services: a typed backing change
// starts only the candidate during preparation and publishes the consumer
// alias after checking its exclusive ownership and the write fence.
type ManagedBackingTopology struct {
	Project                  *composetypes.Project
	Identities               composeidentity.Snapshot
	ExternalNetworks         []composeidentity.Resource
	CandidateName            string
	CandidateEnvironmentFile string
	ProxyName                string
	ProxyManifest            []byte
}

func RenderManagedBackingTopology(input ManagedBackingTopologyInput) (ManagedBackingTopology, error) {
	adapter, registered := adapters.Get(input.Adapter)
	if (input.Adapter != "postgres" && input.Adapter != "mysql") || !registered ||
		!backingcatalog.ValidImage(input.Adapter, input.Version, input.CandidateSpec.Image) ||
		(input.Adapter == "postgres") != (input.PostgresToolsImage != "") {
		return ManagedBackingTopology{}, errs.New(
			errs.KindValidationFailed,
			"managed database image or tools selection is invalid",
		)
	}
	port, err := strconv.ParseUint(adapter.Port(), 10, 16)
	if err != nil {
		return ManagedBackingTopology{}, errs.New(errs.KindInternal, "managed database adapter port is invalid")
	}
	target, err := validateManagedBackingTopology(input)
	if err != nil {
		return ManagedBackingTopology{}, err
	}

	manifest, err := backingendpoint.RenderManagedProxy(
		target.ReleaseID,
		input.ProxyGeneration,
		uint16(port),
		target.UpstreamIP,
	)
	if err != nil {
		return ManagedBackingTopology{}, err
	}
	proxySource, err := serviceproxy.PrepareRuntimeSource(serviceproxy.Envoy, manifest)
	if err != nil {
		return ManagedBackingTopology{}, err
	}

	candidateName := "gp-db-instance-" + strings.ToLower(input.Candidate.ID)
	proxyName := "gp-db-proxy-" + strings.ToLower(input.ProxyID)
	upstreamName := managedBackingUpstreamName(input.UpstreamNetworkID)
	volumeKey := managedBackingVolumeKey(input.Candidate.VolumeID)
	volume := core.Volume{ID: input.Candidate.VolumeID, Key: volumeKey, Slug: volumeKey}
	project := backingComposeProject(
		input.CandidateSpec,
		input.ServiceID,
		input.ConsumerZone,
		&volume,
		input.Environment,
	)
	candidate := project.Services[input.CandidateSpec.ServiceName]
	candidate.Name, candidate.Image = candidateName, input.CandidateImageID
	candidate.Restart = "no"
	// The operation materializes this dedicated file from its sealed settings.
	// Preparing the replacement must never rewrite the serving instance's file.
	candidateEnv := environmentfile.ServiceEnvFileName(input.Environment.ID, candidateName)
	candidate.EnvFiles = []composetypes.EnvFile{{
		Path: filepath.Join(input.Environment.VolumeDir, filepath.FromSlash(candidateEnv)), Required: true,
	}}
	candidate.Networks = map[string]*composetypes.ServiceNetworkConfig{
		upstreamName: {Ipv4Address: input.Candidate.UpstreamIP.String()},
	}
	proxy := composetypes.ServiceConfig{
		Name: proxyName, Image: input.ProxyImageID, Restart: "unless-stopped",
		Command: composetypes.ShellCommand{"sh", "-ec", proxySource.Startup},
		Expose:  composetypes.StringOrNumberList{adapter.Port()},
		Networks: map[string]*composetypes.ServiceNetworkConfig{
			input.ConsumerZone.Name: {Aliases: []string{backingendpoint.New(input.ServiceID)}},
			upstreamName:            {Ipv4Address: input.ProxyUpstreamIP.String()},
		},
		Configs: []composetypes.ServiceConfigObjConfig{{Source: proxyName, Target: proxySource.Path}},
	}
	project.Services = composetypes.Services{candidateName: candidate, proxyName: proxy}
	project.Configs = composetypes.Configs{
		proxyName: composetypes.ConfigObjConfig{Content: string(proxySource.Content)},
	}
	project.Networks = composetypes.Networks{
		input.ConsumerZone.Name: {External: true},
		upstreamName: {
			Internal: true,
			Ipam: composetypes.IPAMConfig{Config: []*composetypes.IPAMPool{{
				Subnet: input.UpstreamSubnet.String(), Gateway: input.UpstreamSubnet.Addr().Next().String(),
			}}},
		},
	}
	return ManagedBackingTopology{
		Project: project,
		Identities: composeidentity.Snapshot{
			Services: []composeidentity.Resource{
				{
					ID:                 input.Candidate.ID,
					Name:               candidateName,
					PostgresToolsImage: input.PostgresToolsImage,
					PostgresSocket:     input.Adapter == "postgres",
				},
				{ID: input.ProxyID, Name: proxyName},
			},
			Networks: []composeidentity.Resource{{ID: input.UpstreamNetworkID, Name: upstreamName}},
			Volumes:  []composeidentity.Resource{{ID: input.Candidate.VolumeID, Name: volumeKey}},
		},
		ExternalNetworks: []composeidentity.Resource{
			{ID: input.ConsumerZone.ID, Name: input.ConsumerZone.Name},
		},
		CandidateName:            candidateName,
		CandidateEnvironmentFile: candidateEnv,
		ProxyName:                proxyName,
		ProxyManifest:            manifest,
	}, nil
}

func validateManagedBackingTopology(input ManagedBackingTopologyInput) (ManagedBackingRuntimeIdentity, error) {
	zone, subnet := input.ConsumerZone, input.UpstreamSubnet
	consumerSubnet, err := netip.ParsePrefix(zone.Subnet)
	if err != nil || zone.Name == "" || zone.Name == managedBackingUpstreamName(input.UpstreamNetworkID) ||
		zone.OwnerKind != core.ZoneOwnerBackingProject ||
		zone.OwnerID != input.Environment.ProjectID || ids.Validate(ids.KindProject, zone.OwnerID) != nil ||
		ids.Validate(
			ids.KindEnvironment,
			input.Environment.ID,
		) != nil || ids.Validate(ids.KindNetwork, zone.ID) != nil ||
		ids.Validate(ids.KindNetwork, input.UpstreamNetworkID) != nil || zone.ID == input.UpstreamNetworkID ||
		!consumerSubnet.Addr().Is4() || !subnet.Addr().Is4() || subnet.Masked() != subnet ||
		consumerSubnet.Overlaps(subnet) || !managedUpstreamAddress(subnet, input.ProxyUpstreamIP) {
		return ManagedBackingRuntimeIdentity{}, errs.New(
			errs.KindValidationFailed,
			"managed database requires distinct owned consumer and private upstream networks",
		)
	}
	if ids.Validate(ids.KindService, input.ServiceID) != nil || ids.Validate(ids.KindService, input.ProxyID) != nil ||
		input.ProxyID == input.ServiceID || !validManagedBackingRuntime(input.Candidate, input) ||
		input.CandidateSpec.MountPath == "" || !input.CandidateSpec.HasEnvironment() || !input.CandidateSpec.HasHealthcheck() ||
		!validManagedBackingImageID(input.CandidateImageID) || !validManagedBackingImageID(input.ProxyImageID) {
		return ManagedBackingRuntimeIdentity{}, errs.New(
			errs.KindValidationFailed,
			"managed database runtime, image or volume identity is invalid",
		)
	}
	if priorVolume := input.PriorVolume; priorVolume != (core.Volume{}) {
		if ids.Validate(ids.KindVolume, priorVolume.ID) != nil || priorVolume.ID == input.Candidate.VolumeID ||
			priorVolume.Key == "" || priorVolume.Key == managedBackingVolumeKey(input.Candidate.VolumeID) {
			return ManagedBackingRuntimeIdentity{}, errs.New(
				errs.KindValidationFailed,
				"managed replacement requires a distinct data volume",
			)
		}
	}
	if input.Prior != nil {
		prior := *input.Prior
		if !validManagedBackingRuntime(prior, input) || prior.ID == input.Candidate.ID ||
			prior.ReleaseID == input.Candidate.ReleaseID || prior.UpstreamIP == input.Candidate.UpstreamIP ||
			prior.VolumeID != input.PriorVolume.ID {
			return ManagedBackingRuntimeIdentity{}, errs.New(
				errs.KindValidationFailed,
				"managed replacement requires distinct prior and candidate runtimes and storage",
			)
		}
		if input.ProxyTargetRuntimeID == prior.ID {
			return prior, nil
		}
	}
	if input.ProxyTargetRuntimeID != input.Candidate.ID {
		return ManagedBackingRuntimeIdentity{}, errs.New(
			errs.KindValidationFailed,
			"managed endpoint target is outside the captured runtimes",
		)
	}
	return input.Candidate, nil
}

func validManagedBackingRuntime(runtime ManagedBackingRuntimeIdentity, input ManagedBackingTopologyInput) bool {
	return ids.Validate(ids.KindService, runtime.ID) == nil &&
		runtime.ID != input.ServiceID && runtime.ID != input.ProxyID &&
		ids.Validate(
			ids.KindDeployment,
			runtime.ReleaseID,
		) == nil && ids.Validate(ids.KindVolume, runtime.VolumeID) == nil &&
		runtime.UpstreamIP != input.ProxyUpstreamIP && managedUpstreamAddress(input.UpstreamSubnet, runtime.UpstreamIP)
}

func managedUpstreamAddress(subnet netip.Prefix, address netip.Addr) bool {
	return subnet.Addr().IsPrivate() && address.Is4() && address.IsPrivate() &&
		ipam.ValidateUsableIPv4(subnet, address) == nil
}

func validManagedBackingImageID(image string) bool {
	digest, ok := strings.CutPrefix(image, "sha256:")
	return ok && recordcodec.ValidSHA256(digest)
}

func managedBackingVolumeKey(volumeID string) string { return "db-" + strings.ToLower(volumeID) }

func managedBackingUpstreamName(networkID string) string {
	return "gp-db-upstream-" + strings.ToLower(networkID)
}
