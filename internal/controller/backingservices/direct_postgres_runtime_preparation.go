package backingservices

import (
	"crypto/sha256"
	"math"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/backingcatalog"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/composerender"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	dockerreference "github.com/distribution/reference"
)

// PrepareDirectPostgresRuntimeChange seals the dormant Compose artifact for a
// PostgreSQL runtime change. The caller supplies the incumbent artifact from
// the approved runtime read and joins that read's guards to Work publication.
// The artifact itself grants no authority to create, start, or expose a writer.
func PrepareDirectPostgresRuntimeChange(inputID string, draft backingchange.Plan, request InstanceRestoreRuntimeRequest,
	profile InstanceRestoreDirectProfile, incumbent *agentpb.ComposeArtifact,
) ([]byte, workexecution.Input, error) {
	owner, desired := request.Owner, profile.Service
	cpus := desired.Resources.CPUs
	if draft.Operation != backingchange.ChangeRuntime || draft.Mode != backingchange.Direct ||
		draft.ID != request.ReviewID || draft.CandidateVolume != request.CandidateVolumeID ||
		draft.BackingProject != owner.ProjectID || draft.Environment != owner.EnvironmentID || draft.Service != owner.ServiceID ||
		owner.Adapter != "postgres" || owner.AdapterVersion != "16" || owner.ReadRevision <= 0 ||
		owner.RenderGeneration == 0 || owner.RenderGeneration == math.MaxUint64 || profile.RenderGeneration != owner.RenderGeneration+1 ||
		!slices.ContainsFunc(desired.Mounts, func(mount core.Mount) bool {
			return mount.Volume == draft.PriorVolume && mount.File == "" &&
				mount.Mount == backingchange.Postgres.DataPath() &&
				!mount.RO
		}) ||
		!(cpus >= 0 && cpus <= math.MaxFloat32) || cpus > 0 && float32(cpus) == 0 ||
		!matchesDirectPostgresChangeImage(desired.Image, profile.Image) ||
		incumbent.GetOwnerKind() != agentpb.ComposeOwnerKind_COMPOSE_OWNER_KIND_ENVIRONMENT ||
		incumbent.GetOwnerId() != owner.EnvironmentID || incumbent.GetAuthorizedVolumeDir() != owner.Environment.VolumeDir ||
		len(incumbent.GetServices()) != 1 || ids.Validate(ids.KindConfig, incumbent.GetArtifactId()) != nil ||
		incumbent.GetArtifactId() == request.CandidateArtifactID ||
		!directPostgresRuntimeChangeMountsMatch(draft, request, incumbent) {
		return nil, workexecution.Input{}, invalidDirectPostgresRuntimeChange()
	}
	old := incumbent.GetServices()[0]
	if old.GetComposeName() == "" || old.GetExpectedReplicas() != 1 || old.GetServiceId() != draft.Service ||
		old.GetImageOs() != "linux" || old.GetImageArchitecture() != profile.Image.Architecture ||
		old.GetImageVariant() != profile.Image.Variant {
		return nil, workexecution.Input{}, invalidDirectPostgresRuntimeChange()
	}
	profile.Service.Restart = "no"
	runtime, err := RenderDirectInstanceRestoreCompose(request, profile)
	if err != nil {
		return nil, workexecution.Input{}, err
	}
	artifact := runtime.GetCompose()
	service := artifact.GetServices()[0]
	socket, err := postgres16protocol.SelectSocketVolume(artifact, service)
	if err != nil || socket == nil || socket.DataVolumeID != draft.CandidateVolume ||
		service.GetComposeName() == old.GetComposeName() ||
		runtime.GetCompose().GetProjectName() != incumbent.GetProjectName() {
		return nil, workexecution.Input{}, invalidDirectPostgresRuntimeChange()
	}
	encoded, reference, err := executionplan.CaptureBackingInstanceRuntime(inputID, draft, runtime)
	if err != nil {
		return nil, workexecution.Input{}, err
	}
	if draft.CandidateInput != (workexecution.Input{}) && draft.CandidateInput != reference {
		clear(encoded)
		return nil, workexecution.Input{}, invalidDirectPostgresRuntimeChange()
	}
	draft.CandidateInput = reference
	if err := draft.Validate(); err != nil {
		clear(encoded)
		return nil, workexecution.Input{}, err
	}
	return encoded, reference, nil
}

func directPostgresRuntimeChangeMountsMatch(
	draft backingchange.Plan,
	request InstanceRestoreRuntimeRequest,
	incumbent *agentpb.ComposeArtifact,
) bool {
	digest := incumbent.GetYamlSha256()
	if len(digest) != sha256.Size || sha256.Sum256(incumbent.GetCanonicalYaml()) != [sha256.Size]byte(digest) {
		return false
	}
	seen := false
	for _, volume := range incumbent.GetVolumes() {
		switch volume.GetVolumeId() {
		case draft.CandidateVolume:
			return false
		case draft.PriorVolume:
			if seen || !request.Owner.OwnsRetainedVolume(draft.PriorVolume, volume.GetComposeName()) {
				return false
			}
			seen = true
		}
	}
	return seen
}

func matchesDirectPostgresChangeImage(authored string, selected composerender.BackingRuntimeImage) bool {
	parsed, err := dockerreference.ParseNormalizedNamed(authored)
	tag, tagged := parsed.(dockerreference.NamedTagged)
	if err != nil || !tagged || !backingcatalog.ValidImage("postgres", "16", authored) ||
		tag.Tag() != selected.SelectedTag || dockerreference.TrimNamed(parsed).String() != selected.Repository {
		return false
	}
	if pinned, ok := parsed.(dockerreference.Digested); ok {
		digest := pinned.Digest().String()
		return digest == "sha256:"+selected.IndexDigest || digest == "sha256:"+selected.ChildDigest
	}
	return true
}

func invalidDirectPostgresRuntimeChange() error {
	return errs.New(
		errs.KindValidationFailed,
		"Direct PostgreSQL runtime change requires a distinct reviewed candidate with its own data Volume",
	)
}
