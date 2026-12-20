package environmentprojection

import (
	"slices"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// ValidateDirectPostgresVolumeProjection joins a reviewed PostgreSQL artifact
// to the logical data mount and every additional mount. A Volume declaration
// can remain owned without being mounted in this runtime.
func ValidateDirectPostgresVolumeProjection(projection EnvironmentComposeProjection, artifact *agentpb.ComposeArtifact,
	dataID, dataKey string,
) error {
	return validatePostgresVolumeProjection(projection, artifact, "", dataID, dataKey, false)
}

// ValidatePriorDirectPostgresVolumeProjection also accepts unused declarations
// in an immutable prior artifact when they match the exact owned projection.
func ValidatePriorDirectPostgresVolumeProjection(
	projection EnvironmentComposeProjection,
	artifact *agentpb.ComposeArtifact,
	dataID, dataKey string,
) error {
	return validatePostgresVolumeProjection(projection, artifact, "", dataID, dataKey, true)
}

// ValidateManagedPostgresVolumeProjection selects the exact physical primary
// while checking the logical Backing Service's declared mount identities.
func ValidateManagedPostgresVolumeProjection(projection EnvironmentComposeProjection, artifact *agentpb.ComposeArtifact,
	primaryID, dataID, dataKey string, prior bool,
) error {
	if primaryID == "" {
		return invalidPostgresVolumeProjection()
	}
	return validatePostgresVolumeProjection(projection, artifact, primaryID, dataID, dataKey, prior)
}

func validateManagedPostgresCandidateVolumeProjection(projection EnvironmentComposeProjection,
	artifact *agentpb.ComposeArtifact, primaryID string,
) error {
	for _, mount := range projection.VolumeMounts {
		if mount.Target == backingchange.Postgres.DataPath() && !mount.ReadOnly {
			for _, volume := range projection.Volumes {
				if volume.ID == mount.VolumeID {
					return ValidateManagedPostgresVolumeProjection(
						projection,
						artifact,
						primaryID,
						mount.VolumeID,
						volume.Key,
						false,
					)
				}
			}
			break
		}
	}
	return invalidPostgresVolumeProjection()
}

func validatePostgresVolumeProjection(projection EnvironmentComposeProjection, artifact *agentpb.ComposeArtifact,
	primaryID, dataID, dataKey string, prior bool,
) error {
	if len(projection.DesiredServices) != 1 || dataID == "" || dataKey == "" {
		return invalidPostgresVolumeProjection()
	}
	service := projection.DesiredServices[0]
	if service.BackingNetworkID == "" || service.Desired.Adapter != "postgres" ||
		service.Desired.AdapterVersion != "16" {
		return invalidPostgresVolumeProjection()
	}
	if primaryID == "" {
		if len(artifact.GetServices()) != 1 {
			return invalidPostgresVolumeProjection()
		}
		primaryID = service.Desired.ID
	}
	workloads := artifact.GetServices()
	index := slices.IndexFunc(
		workloads,
		func(workload *agentpb.ComposeService) bool { return workload.GetServiceId() == primaryID },
	)
	if index < 0 {
		return invalidPostgresVolumeProjection()
	}
	workload := workloads[index]
	declared := make(map[string]string, len(projection.Volumes))
	for _, volume := range projection.Volumes {
		declared[volume.ID] = volume.Key
	}
	if declared[dataID] != dataKey ||
		!slices.ContainsFunc(artifact.GetVolumes(), func(volume *agentpb.ComposeVolume) bool {
			return volume.GetVolumeId() == dataID && volume.GetComposeName() == dataKey
		}) {
		return invalidPostgresVolumeProjection()
	}
	var mounts []executionplan.BackingPostgresVolumeMount
	var err error
	if prior {
		mounts, err = executionplan.BackingPostgresPriorAdditionalVolumes(artifact, workload, dataID, declared)
	} else {
		mounts, err = executionplan.BackingPostgresAdditionalVolumes(artifact, workload, dataID)
	}
	if err != nil {
		return err
	}
	if len(service.Desired.Mounts) != len(mounts)+1 || len(projection.VolumeMounts) != len(mounts)+1 ||
		!matchesPostgresVolumeProjectionMount(projection, dataID, backingchange.Postgres.DataPath(), false) {
		return invalidPostgresVolumeProjection()
	}
	for _, mount := range mounts {
		if declared[mount.VolumeID] != mount.Volume.GetComposeName() ||
			!matchesPostgresVolumeProjectionMount(projection, mount.VolumeID, mount.Target, mount.ReadOnly) {
			return invalidPostgresVolumeProjection()
		}
	}
	return nil
}

func matchesPostgresVolumeProjectionMount(
	projection EnvironmentComposeProjection,
	id, target string,
	readOnly bool,
) bool {
	service := projection.DesiredServices[0].Desired
	return slices.Contains(service.Mounts, core.Mount{Volume: id, Mount: target, RO: readOnly}) &&
		slices.Contains(projection.VolumeMounts, EnvironmentServiceVolumeMount{
			ServiceID: service.ID, VolumeID: id, Target: target, ReadOnly: readOnly,
		})
}

func invalidPostgresVolumeProjection() error {
	return errs.New(errs.KindValidationFailed, "PostgreSQL Volume projection differs from its reviewed runtime mounts")
}
