package backingservices

import (
	"encoding/hex"
	"math"
	"net/netip"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/controller/composeidentity"
	"github.com/AlanD20/groundplane/internal/controller/composerender"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	composetypes "github.com/compose-spec/compose-go/v2/types"
	"github.com/docker/go-units"
	"google.golang.org/protobuf/proto"
)

// ManagedPostgresRestoreProfile carries the already isolated private network
// and the observed original listener selected at the same review revision as
// the backing runtime, image preparation and generated candidate file.
type ManagedPostgresRestoreProfile struct {
	Topology             ManagedBackingTopologyInput
	HostID               string
	Proxy                backingchange.ManagedEndpointProxy
	ConsumerDockerID     string
	ConsumerEndpointID   string
	ConsumerIP           netip.Addr
	UpstreamDockerID     string
	CandidateArtifactID  string
	CandidateGeneration  uint64
	CandidateImage       composerender.BackingRuntimeImage
	CandidateEnvironment *agentpb.MaterializeFile
	additionalVolumes    []reviewedPostgresVolumeMount
}

// PrepareManagedPostgresInstanceRestore renders a candidate-only artifact for
// an existing Managed listener. The reused upstream is external to this
// Compose artifact, so applying it never reconciles the proxy or its networks.
func PrepareManagedPostgresInstanceRestore(inputID string, draft backingchange.Plan,
	profile ManagedPostgresRestoreProfile,
) (executionplan.ManagedPostgresPreparation, error) {
	if draft.Operation != backingchange.RestoreInstance {
		return executionplan.ManagedPostgresPreparation{}, invalidManagedPostgresRestoreProfile()
	}
	return prepareManagedPostgresReplacement(inputID, draft, profile)
}

// PrepareManagedPostgresRuntimeChange renders only the reviewed serving
// replacement. The original, stable proxy, and existing upstream network
// remain separately owned while replication and storage transfer prepare it.
func PrepareManagedPostgresRuntimeChange(inputID string, draft backingchange.Plan,
	profile ManagedPostgresRestoreProfile,
) (executionplan.ManagedPostgresPreparation, error) {
	spec := &profile.Topology.CandidateSpec
	cpus := spec.Resources.CPUs
	image := profile.CandidateImage
	tagged, digest, pinned := strings.Cut(spec.Image, "@sha256:")
	if draft.Operation != backingchange.ChangeRuntime || !(cpus >= 0 && cpus <= math.MaxFloat32) ||
		cpus > 0 && float32(cpus) == 0 || spec.MemoryBytes < 0 ||
		!strings.HasSuffix(
			tagged,
			":"+image.SelectedTag,
		) || pinned && digest != image.IndexDigest && digest != image.ChildDigest {
		return executionplan.ManagedPostgresPreparation{}, invalidManagedPostgresRestoreProfile()
	}
	if memory := spec.Resources.Mem; memory != "" {
		bytes, err := units.RAMInBytes(memory)
		if err != nil || bytes <= 0 || memory != strings.TrimSpace(memory) ||
			spec.MemoryBytes != 0 && spec.MemoryBytes != bytes {
			return executionplan.ManagedPostgresPreparation{}, invalidManagedPostgresRestoreProfile()
		}
		spec.MemoryBytes = bytes
	}
	return prepareManagedPostgresReplacement(inputID, draft, profile)
}

func prepareManagedPostgresReplacement(inputID string, draft backingchange.Plan,
	profile ManagedPostgresRestoreProfile,
) (executionplan.ManagedPostgresPreparation, error) {
	var zero executionplan.ManagedPostgresPreparation
	topology := profile.Topology
	if draft.Mode != backingchange.Managed || (draft.PriorRuntime == nil) == (draft.PriorAbsence == nil) ||
		draft.PriorAbsence != nil && draft.Operation != backingchange.RestoreInstance ||
		topology.Adapter != "postgres" || topology.Version != "16" || topology.Prior == nil ||
		topology.PriorVolume.ID != draft.PriorVolume || topology.Prior.ID != topology.ProxyTargetRuntimeID ||
		topology.ProxyGeneration != draft.EndpointEpoch || topology.ServiceID != draft.Service ||
		topology.Environment.ProjectID != draft.BackingProject || topology.Environment.ID != draft.Environment ||
		topology.Candidate.VolumeID != draft.CandidateVolume || topology.ProxyID != profile.Proxy.ServiceID ||
		topology.ProxyImageID != profile.Proxy.ImageID || profile.CandidateImage.ServiceID != topology.Candidate.ID ||
		(topology.CandidateImageID != "sha256:"+profile.CandidateImage.ConfigDigest &&
			topology.CandidateImageID != "sha256:"+profile.CandidateImage.ChildDigest) {
		return zero, invalidManagedPostgresRestoreProfile()
	}
	rendered, err := RenderManagedBackingTopology(topology)
	if err != nil {
		return zero, err
	}
	if profile.Proxy.ComposeName != rendered.ProxyName ||
		profile.CandidateEnvironment.GetDestination() != rendered.CandidateEnvironmentFile {
		return zero, invalidManagedPostgresRestoreProfile()
	}
	artifact, err := renderManagedPostgresCandidate(draft, profile, rendered)
	if err != nil {
		return zero, err
	}
	image, err := hex.DecodeString(strings.TrimPrefix(topology.CandidateImageID, "sha256:"))
	if err != nil {
		return zero, invalidManagedPostgresRestoreProfile()
	}
	runtime := &agentpb.BackingInstanceRuntime{RenderGeneration: profile.CandidateGeneration,
		ImageReference: profile.CandidateImage.SelectedReference(), LocalImageIdSha256: image, Compose: artifact,
		Files: []*agentpb.MaterializeFile{proto.CloneOf(profile.CandidateEnvironment)},
	}
	authority := backingchange.ManagedEndpointAuthority{
		HostID: profile.HostID, Original: backingchange.RuntimeGeneration{VolumeID: draft.PriorVolume},
		OriginalVolumeKey: topology.PriorVolume.Key,
		CandidateVolumeID: draft.CandidateVolume, CandidateServiceID: topology.Candidate.ID, CandidateComposeName: rendered.CandidateName,
		CandidateRenderGeneration: profile.CandidateGeneration, Proxy: profile.Proxy,
		ConsumerNetwork: backingchange.ManagedEndpointNetwork{
			ID:       topology.ConsumerZone.ID,
			DockerID: profile.ConsumerDockerID,
		},
		ConsumerEndpointID: profile.ConsumerEndpointID, ConsumerIP: profile.ConsumerIP,
		UpstreamNetwork: backingchange.ManagedEndpointNetwork{
			ID:       topology.UpstreamNetworkID,
			DockerID: profile.UpstreamDockerID,
		},
		Transition: backingendpoint.ManagedTransition{ServiceID: draft.Service, Port: 5432,
			Before: backingendpoint.ManagedRoute{
				ReleaseID:  topology.Prior.ReleaseID,
				Generation: draft.EndpointEpoch,
				Upstream:   topology.Prior.UpstreamIP,
			},
			After: backingendpoint.ManagedRoute{
				ReleaseID:  topology.Candidate.ReleaseID,
				Generation: draft.EndpointEpoch + 1,
				Upstream:   topology.Candidate.UpstreamIP,
			}},
	}
	if draft.PriorRuntime != nil {
		authority.Original.Runtime = *draft.PriorRuntime
	} else {
		authority.OriginalAbsence = *draft.PriorAbsence
	}
	return executionplan.CaptureManagedPostgresPreparation(inputID, draft, authority, runtime)
}

func renderManagedPostgresCandidate(
	draft backingchange.Plan,
	profile ManagedPostgresRestoreProfile,
	rendered ManagedBackingTopology,
) (
	*agentpb.ComposeArtifact, error,
) {
	project := rendered.Project
	candidate := project.Services[rendered.CandidateName]
	candidate.Image, candidate.PullPolicy = profile.CandidateImage.Reference(), "never"
	candidate.Volumes[0].Volume = &composetypes.ServiceVolumeVolume{NoCopy: true}
	volumeIdentities := slices.Clone(rendered.Identities.Volumes)
	for _, mount := range profile.additionalVolumes {
		candidate.Volumes = append(candidate.Volumes, composetypes.ServiceVolumeConfig{
			Type: "volume", Source: mount.key, Target: mount.Target, ReadOnly: mount.ReadOnly,
			Volume: &composetypes.ServiceVolumeVolume{NoCopy: true},
		})
		project.Volumes[mount.key] = composetypes.VolumeConfig{}
		volumeIdentities = append(volumeIdentities, composeidentity.Resource{Name: mount.key, ID: mount.VolumeID})
	}
	slices.SortFunc(volumeIdentities, func(left, right composeidentity.Resource) int {
		return strings.Compare(left.Name, right.Name)
	})
	upstream := managedBackingUpstreamName(profile.Topology.UpstreamNetworkID)
	project.Configs = nil
	spec := profile.Topology.CandidateSpec
	if spec.Healthcheck.Enabled() {
		candidate.HealthCheck = instanceRestoreHealthcheck(spec.Healthcheck)
	}
	setPostgresTuning(project, &candidate, spec.ShmSizeMiB, spec.PostgresConfig)
	project.Services = composetypes.Services{rendered.CandidateName: candidate}
	project.Networks = composetypes.Networks{upstream: {External: true}}
	return composerender.RenderCompose(composerender.ComposeRenderInput{
		Project: project, ArtifactID: profile.CandidateArtifactID, ProjectOwnerKind: composerender.ComposeProjectOwnerBacking,
		ProjectID: draft.BackingProject, EnvironmentID: draft.Environment, PlanID: draft.ID,
		RenderGeneration: profile.CandidateGeneration, AuthorizedVolumeDir: profile.Topology.Environment.VolumeDir,
		BackingRuntimeImage: &profile.CandidateImage,
		ExternalNetworks:    []composeidentity.Resource{{Name: upstream, ID: profile.Topology.UpstreamNetworkID}},
		Identities: composeidentity.Snapshot{
			Services: []composeidentity.Resource{
				{Name: rendered.CandidateName, ID: profile.Topology.Candidate.ID, PostgresSocket: true,
					PostgresToolsImage: profile.Topology.PostgresToolsImage},
			},
			Volumes: volumeIdentities,
		},
	})
}

func invalidManagedPostgresRestoreProfile() error {
	return errs.New(
		errs.KindValidationFailed,
		"Managed PostgreSQL replacement does not match the reviewed private runtime and stable proxy",
	)
}
