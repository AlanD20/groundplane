package backingchange

import (
	"context"
	"encoding/json"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentfence"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type PostgresRetainedCleanupSelector struct {
	ProjectID      string
	VolumeID       string
	RetiringWorkID string
	ReviewID       string
}

// PostgresRetainedCleanupReview is fixed-revision planning evidence only.
// Admission must join Conditions to a native cleanup Task and acquire the
// lifecycle fence before an Agent can re-inspect and remove exact assets.
type PostgresRetainedCleanupReview struct {
	Retained     PostgresRetainedPhysical
	Approval     workexecution.Input
	ReadRevision int64
	Conditions   []keyvalue.Condition
}

type PostgresRetainedCleanupOwnerReader interface {
	ReadBackupOwner(context.Context, string, int64) (backingservices.BackupOwner, error)
}

func (repository *Repository) ReviewPostgresRetainedCleanup(
	ctx context.Context,
	owners PostgresRetainedCleanupOwnerReader,
	selector PostgresRetainedCleanupSelector,
	at time.Time,
) (PostgresRetainedCleanupReview, error) {
	var zero PostgresRetainedCleanupReview
	if owners == nil || ids.Validate(ids.KindProject, selector.ProjectID) != nil ||
		ids.Validate(ids.KindVolume, selector.VolumeID) != nil ||
		ids.Validate(ids.KindWorkItem, selector.RetiringWorkID) != nil ||
		ids.Validate(ids.KindPlan, selector.ReviewID) != nil ||
		!backupruntime.ValidBackupRuntimeInstant(at) {
		return zero, conflict(
			"PostgreSQL retained cleanup requires exact Backing Service, volume, operation and review identities",
		)
	}
	owner, err := owners.ReadBackupOwner(ctx, selector.ProjectID, 0)
	if err != nil {
		return zero, err
	}
	if owner.Adapter != "postgres" || owner.AdapterVersion != "16" {
		return zero, conflict("PostgreSQL retained cleanup requires its current managed PostgreSQL 16 owner")
	}
	revision := owner.ReadRevision
	key := PostgresRetainedPhysicalKey(owner.Environment.ID, selector.VolumeID, selector.RetiringWorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	retained, err := decode[PostgresRetainedPhysical](postgresRetainedPhysicalKind, rows[0], key, revision)
	if err != nil || rows[0].Version != 2 || retained.validate() != nil ||
		retained.RetiredBy.WorkID != selector.RetiringWorkID ||
		retained.ProjectID != selector.ProjectID ||
		retained.EnvironmentID != owner.Environment.ID ||
		retained.ServiceID != owner.ServiceID ||
		retained.Volume.ID != selector.VolumeID ||
		retained.VolumeDirectory != owner.Environment.VolumeDir ||
		retained.Runtime == nil ||
		retained.ReactivatedBy != nil ||
		retained.RetainUntil == nil ||
		at.Before(*retained.RetainUntil) {
		return zero, conflict("PostgreSQL retained cleanup requires expired, independently fenced storage")
	}
	if slices.ContainsFunc(owner.Volumes, func(volume environmentprojection.EnvironmentVolumeIdentity) bool {
		return volume.ID == retained.Volume.ID || volume.Key == retained.Volume.Key
	}) {
		return zero, conflict("PostgreSQL retained storage is still selected by desired configuration")
	}
	runtimeKey := backingpostgresruntime.Key(retained.EnvironmentID, retained.ServiceID)
	appliedKey := environmentprojection.EnvironmentComposeProjectionStorageKey(retained.EnvironmentID)
	retiringTaskKey := workqueue.TaskKey(retained.RetiredBy.TaskID)
	values, err := repository.readExact(ctx, revision, runtimeKey, appliedKey, retiringTaskKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(values)
	if values[0] == nil || values[1] == nil || values[2] != nil {
		return zero, conflict(
			"PostgreSQL retained cleanup requires current runtime and collection of the original Task",
		)
	}
	// An age marker proves BeginCollection already excluded live rollback
	// pins. A missing original Task cannot be pinned by another rollback.
	if err := validatePostgresRetainedInactive(retained, values[0].Value, values[1].Value); err != nil {
		return zero, err
	}
	fence, err := environmentfence.LoadOrdinary(ctx, repository.store, retained.EnvironmentID, revision)
	if err != nil {
		return zero, err
	}
	guards, err := keyvalue.MergeExactGuards(owner.Conditions, []keyvalue.Condition{
		{Key: key, ModRevision: rows[0].ModRevision}, {Key: runtimeKey, ModRevision: values[0].ModRevision},
		{Key: appliedKey, ModRevision: values[1].ModRevision}, {Key: retiringTaskKey},
	})
	if err != nil {
		return zero, err
	}
	guards, err = environmentfence.AppendConditions(guards, fence)
	if err != nil {
		return zero, err
	}
	encoded, err := json.Marshal(struct {
		Retained   PostgresRetainedPhysical `json:"retained"`
		Conditions []keyvalue.Condition     `json:"conditions"`
	}{Retained: retained, Conditions: guards})
	if err != nil {
		return zero, err
	}
	defer clear(encoded)
	approval := evidence(encoded, workexecution.Input{ID: selector.ReviewID})
	return PostgresRetainedCleanupReview{
		Retained:     retained,
		Approval:     approval,
		ReadRevision: revision,
		Conditions:   guards,
	}, nil
}

func validatePostgresRetainedInactive(retained PostgresRetainedPhysical, runtime, applied []byte) error {
	if retained.Runtime == nil {
		return conflict("PostgreSQL retained cleanup requires the exact retired container and storage inode")
	}
	current, err := backingpostgresruntime.Decode(runtime)
	if err != nil || current.EnvironmentID != retained.EnvironmentID || current.ServiceID != retained.ServiceID {
		return conflict("PostgreSQL current serving authority is unavailable")
	}
	artifact, _, err := backingpostgresruntime.Select(current)
	if err != nil || artifact.GetAuthorizedVolumeDir() != retained.VolumeDirectory ||
		slices.ContainsFunc(artifact.GetVolumes(), func(volume *agentpb.ComposeVolume) bool {
			return volume.GetVolumeId() == retained.Volume.ID || volume.GetComposeName() == retained.Volume.Key
		}) {
		return conflict("PostgreSQL retained storage is still referenced by the active runtime")
	}
	projection, err := environmentprojection.DecodeEnvironmentComposeProjectionStorage(applied)
	if err != nil || projection.EnvironmentID != retained.EnvironmentID || len(projection.DesiredServices) != 1 ||
		projection.DesiredServices[0].Desired.ID != retained.ServiceID || slices.ContainsFunc(projection.Volumes, func(volume environmentprojection.EnvironmentVolumeIdentity) bool {
		return volume.ID == retained.Volume.ID || volume.Key == retained.Volume.Key
	}) {
		return conflict("PostgreSQL retained storage is still referenced by the applied configuration")
	}
	var active string
	switch {
	case current.RuntimeChange != nil && current.RuntimeChange.RuntimeChange != nil:
		active = current.RuntimeChange.RuntimeChange.Restarted.Serving.Candidate.Prepared.ContainerID
	case current.Restore != nil && current.Restore.Restore != nil:
		active = current.Restore.Restore.Witness.Observation.Candidate.Prepared.ContainerID
	case current.Rollback != nil && current.Rollback.Rollback != nil:
		active = current.Rollback.Rollback.Witness.Request.Original.ContainerID
	case current.ManagedRollback != nil && current.ManagedRollback.ManagedRollback != nil:
		active = current.ManagedRollback.ManagedRollback.Assignment.Started.OriginalContainerID
	case current.Provisioning != nil && current.Provisioning.ManagedProvision != nil:
		active = current.Provisioning.ManagedProvision.Topology.Primary.ContainerID
	case current.Provisioning != nil:
		active = current.Provisioning.Observation.ContainerID
	}
	if !recordcodec.ValidNonZeroSHA256(active) || active == retained.Runtime.ContainerID {
		return conflict("PostgreSQL retained cleanup cannot exclude the active container generation")
	}
	return nil
}
