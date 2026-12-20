package backingchange

import (
	"path"

	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// DirectPredecessorAbsence seals the scope the Agent must census before a
// missing-primary restore. It carries no exemptions for an existing candidate
// or proxy. A sealed scope does not itself establish current runtime absence.
type DirectPredecessorAbsence struct {
	HostID                    string                     `json:"host_id"`
	ProjectID                 string                     `json:"project_id"`
	EnvironmentID             string                     `json:"environment_id"`
	ServiceID                 string                     `json:"service_id"`
	ConsumerNetworkID         string                     `json:"consumer_network_id"`
	ConsumerDockerID          string                     `json:"consumer_docker_id,omitempty"`
	AuthorizedVolumeDirectory string                     `json:"authorized_volume_directory"`
	PriorRuntime              *AbsentRuntimeLineage      `json:"prior_runtime,omitempty"`
	RetainedVolume            *RetainedPredecessorVolume `json:"retained_volume,omitempty"`
}

// AbsentRuntimeLineage names the last recorded runtime when one is known.
// Keeping the whole lineage prevents an ID from standing in for another
// generation of the same stable service.
type AbsentRuntimeLineage struct {
	ContainerID      string `json:"container_id"`
	AppliedPlanID    string `json:"applied_plan_id"`
	RenderGeneration uint64 `json:"render_generation"`
}

type RetainedPredecessorVolume struct {
	ID  string `json:"id"`
	Key string `json:"key"`
}

func (proof DirectPredecessorAbsence) Validate(volumeRoot string) error {
	if ids.Validate(ids.KindHost, proof.HostID) != nil || ids.Validate(ids.KindService, proof.ServiceID) != nil ||
		ids.Validate(ids.KindNetwork, proof.ConsumerNetworkID) != nil ||
		(proof.ConsumerDockerID != "" && !validFenceDigest(proof.ConsumerDockerID)) {
		return invalidDirectPredecessorAbsence()
	}
	if runtime := proof.PriorRuntime; runtime != nil && (!validFenceDigest(runtime.ContainerID) ||
		ids.Validate(ids.KindPlan, runtime.AppliedPlanID) != nil || runtime.RenderGeneration == 0 || runtime.RenderGeneration > maxExactEndpointEpoch) {
		return invalidDirectPredecessorAbsence()
	}
	if volume := proof.RetainedVolume; volume != nil && volume.Validate() != nil {
		return invalidDirectPredecessorAbsence()
	}
	directory, err := environmentpath.Derive(
		volumeRoot,
		environmentpath.Scope{ProjectKind: environmentpath.ProjectKindBacking,
			ProjectID: proof.ProjectID, EnvironmentID: proof.EnvironmentID},
	)
	if err != nil {
		return err
	}
	if proof.AuthorizedVolumeDirectory != directory {
		return invalidDirectPredecessorAbsence()
	}
	return nil
}

func (volume RetainedPredecessorVolume) Validate() error {
	if ids.Validate(ids.KindVolume, volume.ID) != nil || !validFenceComposeKey(volume.Key) {
		return invalidDirectPredecessorAbsence()
	}
	return nil
}

// DataDirectory returns an exact retained volume path. An empty path denotes
// a reviewed missing primary with no retained data volume.
func (proof DirectPredecessorAbsence) DataDirectory(volumeRoot string) (string, error) {
	if err := proof.Validate(volumeRoot); err != nil {
		return "", err
	}
	if proof.RetainedVolume == nil {
		return "", nil
	}
	return path.Join(proof.AuthorizedVolumeDirectory, proof.RetainedVolume.Key), nil
}

func invalidDirectPredecessorAbsence() error {
	return errs.New(
		errs.KindValidationFailed,
		"Direct restore absence proof requires exact Backing Service, network and retained storage authority",
	)
}
