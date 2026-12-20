package executionplan

import (
	"slices"

	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// ManagedPostgresAdoptionAdditionalVolumes opens the exact read-only mounts
// of the authenticated incumbent artifact. The Controller separately proves
// ownership for every declared Volume against the reviewed Blueprint.
func ManagedPostgresAdoptionAdditionalVolumes(incumbent *agentpb.ComposeArtifact, dataVolumeID string) (
	[]BackingPostgresVolumeMount, error,
) {
	if len(incumbent.GetServices()) != 1 {
		return nil, invalidManagedPostgresAdoptionPlan()
	}
	owned := make(map[string]string, len(incumbent.GetVolumes()))
	for _, volume := range incumbent.GetVolumes() {
		if volume.GetVolumeId() == "" || owned[volume.GetVolumeId()] != "" {
			return nil, invalidManagedPostgresAdoptionPlan()
		}
		owned[volume.GetVolumeId()] = volume.GetComposeName()
	}
	mounts, err := BackingPostgresPriorAdditionalVolumes(incumbent, incumbent.GetServices()[0], dataVolumeID, owned)
	if err != nil ||
		slices.ContainsFunc(mounts, func(mount BackingPostgresVolumeMount) bool { return !mount.ReadOnly }) {
		return nil, invalidManagedPostgresAdoptionPlan()
	}
	return mounts, nil
}

// ValidateManagedPostgresAdoptionVolumeMounts permits the replacement to
// retain only the incumbent's exact data Volume and read-only additional mounts.
func ValidateManagedPostgresAdoptionVolumeMounts(
	incumbent, primary *agentpb.ComposeArtifact,
	dataVolumeID string,
) error {
	prior, err := ManagedPostgresAdoptionAdditionalVolumes(incumbent, dataVolumeID)
	if err != nil || len(primary.GetServices()) != 1 {
		return invalidManagedPostgresAdoptionPlan()
	}
	current, err := BackingPostgresAdditionalVolumes(primary, primary.GetServices()[0], dataVolumeID)
	if err != nil || len(current) != len(prior) {
		return invalidManagedPostgresAdoptionPlan()
	}
	for _, mount := range prior {
		if !slices.ContainsFunc(current, func(candidate BackingPostgresVolumeMount) bool {
			return candidate.PostgresAdditionalVolumeMount == mount.PostgresAdditionalVolumeMount &&
				proto.Equal(candidate.Volume, mount.Volume)
		}) {
			return invalidManagedPostgresAdoptionPlan()
		}
	}
	data := slices.IndexFunc(
		incumbent.GetVolumes(),
		func(volume *agentpb.ComposeVolume) bool { return volume.GetVolumeId() == dataVolumeID },
	)
	if data < 0 || !slices.ContainsFunc(primary.GetVolumes(), func(volume *agentpb.ComposeVolume) bool {
		return proto.Equal(volume, incumbent.GetVolumes()[data])
	}) {
		return invalidManagedPostgresAdoptionPlan()
	}
	return nil
}
