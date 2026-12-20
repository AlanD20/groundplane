package backingservices

import (
	"context"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type reviewedPostgresVolumeMount struct {
	backingchange.PostgresAdditionalVolumeMount
	key string
}

func reviewPostgresAdditionalVolumes(
	request InstanceRestoreRuntimeRequest,
	projection environmentprojection.EnvironmentComposeProjection,
	owned environmentprojection.EnvironmentOwnedIdentities,
	applied *agentpb.ComposeArtifact,
	workload *agentpb.ComposeService,
	dataVolumeID string,
) ([]reviewedPostgresVolumeMount, error) {
	current, err := currentPostgresAdditionalVolumes(
		request.Owner,
		projection,
		owned,
		applied,
		workload,
		dataVolumeID,
	)
	if err != nil {
		return nil, err
	}
	requested := current
	if request.Settings != nil && request.Settings.AdditionalVolumes != nil {
		requested = *request.Settings.AdditionalVolumes
	}
	if err := backingchange.ValidatePostgresAdditionalVolumes(requested); err != nil {
		return nil, err
	}
	result := make([]reviewedPostgresVolumeMount, 0, len(requested))
	for _, mount := range requested {
		if mount.VolumeID == dataVolumeID || mount.VolumeID == request.CandidateVolumeID {
			return nil, invalidDirectPostgresRestore()
		}
		if slices.ContainsFunc(current, func(prior backingchange.PostgresAdditionalVolumeMount) bool {
			return prior.VolumeID == mount.VolumeID && (!mount.ReadOnly || !prior.ReadOnly)
		}) {
			return nil, errs.New(
				errs.KindStateConflict,
				"the current PostgreSQL runtime and its replacement cannot share a writable Volume",
			)
		}
		key, found := exactOwnedPostgresVolumeKey(projection.Volumes, owned.Volumes, mount.VolumeID)
		if !found || !request.Owner.OwnsRetainedVolume(mount.VolumeID, key) {
			return nil, errs.New(
				errs.KindValidationFailed,
				"PostgreSQL replacement mount requires a Volume owned by this Backing Service",
			)
		}
		result = append(result, reviewedPostgresVolumeMount{PostgresAdditionalVolumeMount: mount, key: key})
	}
	slices.SortFunc(result, func(left, right reviewedPostgresVolumeMount) int {
		return strings.Compare(left.Target, right.Target)
	})
	return result, nil
}

func currentPostgresAdditionalVolumes(
	owner backingrecords.BackupOwner,
	projection environmentprojection.EnvironmentComposeProjection,
	owned environmentprojection.EnvironmentOwnedIdentities,
	applied *agentpb.ComposeArtifact,
	workload *agentpb.ComposeService,
	dataVolumeID string,
) ([]backingchange.PostgresAdditionalVolumeMount, error) {
	if len(projection.DesiredServices) != 1 || projection.DesiredServices[0].Desired.ID != owner.ServiceID {
		return nil, invalidDirectPostgresRestore()
	}
	priorOwned := make(map[string]string, len(owned.Volumes))
	for _, identity := range owned.Volumes {
		if !owner.OwnsRetainedVolume(identity.ID, identity.Name) {
			return nil, invalidDirectPostgresRestore()
		}
		priorOwned[identity.ID] = identity.Name
	}
	appliedMounts, err := executionplan.BackingPostgresPriorAdditionalVolumes(
		applied,
		workload,
		dataVolumeID,
		priorOwned,
	)
	if err != nil {
		return nil, err
	}
	service := projection.DesiredServices[0].Desired
	var current []backingchange.PostgresAdditionalVolumeMount
	data := false
	for _, mount := range service.Mounts {
		if mount.Mount == backingchange.Postgres.DataPath() {
			if data || mount.Volume != dataVolumeID || mount.File != "" || mount.RO {
				return nil, invalidDirectPostgresRestore()
			}
			data = true
			continue
		}
		if mount.File != "" {
			return nil, invalidDirectPostgresRestore()
		}
		current = append(
			current,
			backingchange.PostgresAdditionalVolumeMount{
				VolumeID: mount.Volume,
				Target:   mount.Mount,
				ReadOnly: mount.RO,
			},
		)
	}
	if !data || len(current) != len(appliedMounts) || len(projection.VolumeMounts) != len(service.Mounts) ||
		backingchange.ValidatePostgresAdditionalVolumes(current) != nil {
		return nil, invalidDirectPostgresRestore()
	}
	for _, prior := range appliedMounts {
		key, found := exactOwnedPostgresVolumeKey(projection.Volumes, owned.Volumes, prior.VolumeID)
		if !found || key != prior.Volume.GetComposeName() ||
			!slices.Contains(current, prior.PostgresAdditionalVolumeMount) ||
			!slices.ContainsFunc(
				projection.VolumeMounts,
				func(mount environmentprojection.EnvironmentServiceVolumeMount) bool {
					return mount.ServiceID == service.ID && mount.VolumeID == prior.VolumeID &&
						mount.Target == prior.Target && mount.ReadOnly == prior.ReadOnly
				},
			) {
			return nil, invalidDirectPostgresRestore()
		}
	}
	return current, nil
}

func exactOwnedPostgresVolumeKey(volumes []environmentprojection.EnvironmentVolumeIdentity,
	owned []environmentprojection.OwnedIdentity, volumeID string,
) (string, bool) {
	for _, volume := range volumes {
		if volume.ID == volumeID {
			found := slices.ContainsFunc(owned, func(identity environmentprojection.OwnedIdentity) bool {
				return identity.ID == volumeID && identity.Name == volume.Key && identity.Slug == volume.Slug
			})
			return volume.Key, found
		}
	}
	return "", false
}

func readPostgresDataVolume(ctx context.Context, store directRestoreSnapshotReader,
	owner backingrecords.BackupOwner, applied *agentpb.ComposeArtifact, workload *agentpb.ComposeService,
) (environmentprojection.EnvironmentVolumeIdentity, error) {
	var zero environmentprojection.EnvironmentVolumeIdentity
	desired, found, err := blueprints.ReadCurrentProjection(ctx, store, owner.EnvironmentID, owner.ReadRevision)
	if err != nil {
		return zero, err
	}
	projection := desired.Record
	if !found || desired.ReadRevision != owner.ReadRevision || desired.Revision <= 0 ||
		desired.Revision > owner.ReadRevision ||
		projection.EnvironmentID != owner.EnvironmentID ||
		projection.RenderGeneration != owner.RenderGeneration {
		return zero, invalidDirectPostgresRestore()
	}
	dataMount, ok := selectInstanceRestoreDataMount(projection, owner.ServiceID, "")
	if !ok {
		return zero, invalidDirectPostgresRestore()
	}
	owned, found, err := blueprints.ReadOwnedIdentitiesRevision(ctx, store, owner.EnvironmentID,
		projection.RevisionID, owner.ReadRevision)
	if err != nil {
		return zero, err
	}
	if !found || owned.ReadRevision != owner.ReadRevision || owned.Revision <= 0 ||
		owned.Revision > owner.ReadRevision ||
		owned.Record.RenderGeneration != projection.RenderGeneration {
		return zero, invalidDirectPostgresRestore()
	}
	volume := projection.Volumes[dataMount.volume]
	if key, found := exactOwnedPostgresVolumeKey(projection.Volumes, owned.Record.Volumes, volume.ID); !found ||
		key != volume.Key || !owner.OwnsRetainedVolume(volume.ID, key) {
		return zero, invalidDirectPostgresRestore()
	}
	if _, err := currentPostgresAdditionalVolumes(owner, projection, owned.Record, applied, workload, volume.ID); err != nil {
		return zero, err
	}
	return volume, nil
}
