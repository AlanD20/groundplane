package backingchange

import (
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// ManagedPostgresPredecessorAbsence keeps the installed endpoint topology as
// authority for recovery while withholding any authority to start its primary.
// The Controller seals it only after the Agent positively observes absence,
// which the Agent must prove again before the candidate can accept writes.
type ManagedPostgresPredecessorAbsence struct {
	Installation              workexecution.Input            `json:"installation"`
	Topology                  ManagedPostgresTopology        `json:"topology"`
	AuthorizedVolumeDirectory string                         `json:"authorized_volume_directory"`
	AdditionalVolumes         []RetainedPredecessorVolume    `json:"additional_volumes,omitempty"`
	AdoptionHolder            *ManagedPostgresAdoptionHolder `json:"adoption_holder,omitempty"`
}

// ManagedPostgresAdoptionHolder binds the old Direct container to the
// successful adoption fence. The Agent rechecks whether the holder is absent
// or still fenced before any candidate can accept writes.
type ManagedPostgresAdoptionHolder struct {
	Target        FenceTarget             `json:"target"`
	Storage       PostgresStorageIdentity `json:"storage"`
	FinishedAt    time.Time               `json:"finished_at"`
	FenceRevision int64                   `json:"fence_revision"`
	FenceEvidence workexecution.Input     `json:"fence_evidence"`
}

func (holder ManagedPostgresAdoptionHolder) MatchesPrimary(topology ManagedPostgresTopology) bool {
	target, primary := holder.Target, topology.Primary
	return target.Validate() == nil && target.Engine == Postgres && target.ContainerID != primary.ContainerID &&
		target.ProjectID == primary.ProjectID && target.EnvironmentID == primary.EnvironmentID &&
		target.DataVolumeID == primary.DataVolumeID && target.DataVolumeKey == primary.DataVolumeKey &&
		holder.Storage.Valid() && holder.Storage == topology.PrimaryStorage &&
		managedPostgresInstant(holder.FinishedAt) && holder.FinishedAt.After(target.StartedAt) &&
		!holder.FinishedAt.After(
			topology.ObservedAt,
		) && holder.FenceRevision > 0 && holder.FenceEvidence.Validate() == nil
}

func (scope ManagedPostgresPredecessorAbsence) Validate(volumeRoot string) error {
	topology := scope.Topology
	reference, err := topology.Reference(scope.Installation.ID)
	if err != nil || reference != scope.Installation {
		return invalidManagedPostgresPredecessorAbsence()
	}
	dir, err := environmentpath.Derive(
		volumeRoot,
		environmentpath.Scope{ProjectKind: environmentpath.ProjectKindBacking,
			ProjectID: topology.Primary.ProjectID, EnvironmentID: topology.Primary.EnvironmentID},
	)
	if err != nil || dir != scope.AuthorizedVolumeDirectory {
		return invalidManagedPostgresPredecessorAbsence()
	}
	if len(scope.AdditionalVolumes) > 512 ||
		scope.AdoptionHolder != nil && !scope.AdoptionHolder.MatchesPrimary(topology) {
		return invalidManagedPostgresPredecessorAbsence()
	}
	keys := map[string]bool{topology.Primary.DataVolumeKey: true}
	previous := ""
	for _, volume := range scope.AdditionalVolumes {
		if volume.Validate() != nil || volume.ID <= previous || volume.ID == topology.Primary.DataVolumeID ||
			keys[volume.Key] {
			return invalidManagedPostgresPredecessorAbsence()
		}
		previous, keys[volume.Key] = volume.ID, true
	}
	return nil
}

// ManagedPostgresAbsenceObservation is the review census of the missing
// primary before any replacement exists. The proxy remains on its original
// route and the owned data Volume may be retained or missing.
type ManagedPostgresAbsenceObservation struct {
	PriorContainerID  string    `json:"prior_container_id"`
	ConsumerDockerID  string    `json:"consumer_docker_id"`
	PrivateDockerID   string    `json:"private_docker_id"`
	ProxyContainerID  string    `json:"proxy_container_id"`
	ProxyEpoch        uint64    `json:"proxy_epoch"`
	ObservedVolumeIDs []string  `json:"observed_volume_ids"`
	ObservedAt        time.Time `json:"observed_at"`
}

func (observed ManagedPostgresAbsenceObservation) Validate(scope ManagedPostgresPredecessorAbsence) error {
	topology := scope.Topology
	if observed.PriorContainerID != topology.Primary.ContainerID ||
		observed.ConsumerDockerID != topology.ConsumerNetwork.DockerID ||
		observed.PrivateDockerID != topology.UpstreamNetwork.DockerID ||
		observed.ProxyContainerID != topology.Proxy.ContainerID || observed.ProxyEpoch != topology.Route.Generation ||
		!scope.MatchesObservedVolumeIDs(observed.ObservedVolumeIDs, "") ||
		!managedPostgresInstant(observed.ObservedAt) || observed.ObservedAt.Before(topology.ObservedAt) {
		return invalidManagedPostgresPredecessorAbsence()
	}
	return nil
}

// MatchesObservedVolumeIDs checks the closed census inventory. Owned Volumes
// may be absent, but a named candidate's data Volume must be present.
func (scope ManagedPostgresPredecessorAbsence) MatchesObservedVolumeIDs(observed []string, candidate string) bool {
	if observed == nil || candidate != "" && (!slices.Contains(observed, candidate) || scope.ownsVolumeID(candidate)) {
		return false
	}
	previous := ""
	for _, id := range observed {
		if ids.Validate(ids.KindVolume, id) != nil || id <= previous || id != candidate && !scope.ownsVolumeID(id) {
			return false
		}
		previous = id
	}
	return true
}

// OwnsAdditionalVolume matches the exact stable identity and immutable key
// without treating a retained data Volume as additional candidate storage.
func (scope ManagedPostgresPredecessorAbsence) OwnsAdditionalVolume(volume RetainedPredecessorVolume) bool {
	return slices.Contains(scope.AdditionalVolumes, volume)
}

func (scope ManagedPostgresPredecessorAbsence) ownsVolumeID(id string) bool {
	return id == scope.Topology.Primary.DataVolumeID ||
		slices.ContainsFunc(scope.AdditionalVolumes, func(volume RetainedPredecessorVolume) bool {
			return volume.ID == id
		})
}

func invalidManagedPostgresPredecessorAbsence() error {
	return errs.New(
		errs.KindStateConflict,
		"Managed PostgreSQL predecessor absence differs from the installed listener and owned storage",
	)
}
