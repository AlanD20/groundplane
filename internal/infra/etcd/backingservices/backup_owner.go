package backingservices

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/deletions"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// BackupOwner binds a whole-instance policy or operation to the managed Service
// in the Backing Project's main Environment. Conditions guard ownership and
// desired state. The operation must separately capture its runtime authority.
type BackupOwner struct {
	Record
	Project          hierarchy.ProjectRecord
	Environment      hierarchy.EnvironmentRecord
	Adapter          string
	AdapterVersion   string
	Volumes          []environmentprojection.EnvironmentVolumeIdentity
	RenderGeneration uint64
	ReadRevision     int64
	Conditions       []keyvalue.Condition
}

// OwnsRetainedVolume checks both storage identifiers from the same desired
// projection already covered by the owner's Blueprint head comparison.
func (owner BackupOwner) OwnsRetainedVolume(id, key string) bool {
	return id != "" && key != "" &&
		slices.ContainsFunc(owner.Volumes, func(volume environmentprojection.EnvironmentVolumeIdentity) bool {
			return volume.ID == id && volume.Key == key
		})
}

// ReadBackupOwner selects a fixed MVCC view when revision is zero. It does not
// require a live primary, so the same owner can be used to recover one.
func (repository *Repository) ReadBackupOwner(
	ctx context.Context, projectID string, revision int64,
) (BackupOwner, error) {
	return repository.readBackupOwner(ctx, projectID, revision, "")
}

// ReadManagedPostgresProvisionOwner selects the original creation owner for
// native completion, including an explicit retry of that creation Task.
// Ordinary backup and restore require readiness.
func (repository *Repository) ReadManagedPostgresProvisionOwner(
	ctx context.Context,
	projectID, taskID string,
	revision int64,
) (BackupOwner, error) {
	if ids.Validate(ids.KindTask, taskID) != nil || revision <= 0 {
		return BackupOwner{}, invalidManagedPostgresInstallation()
	}
	return repository.readBackupOwner(ctx, projectID, revision, taskID)
}

func (repository *Repository) readBackupOwner(
	ctx context.Context,
	projectID string,
	revision int64,
	provisioningTask string,
) (BackupOwner, error) {
	if err := keyvalue.ValidateContext(ctx); err != nil {
		return BackupOwner{}, err
	}
	if err := recordcodec.ValidateID(ids.KindProject, projectID); err != nil {
		return BackupOwner{}, err
	}
	if revision < 0 {
		return BackupOwner{}, errs.New(errs.KindValidationFailed, "backup owner revision is invalid")
	}
	projectKey := hierarchy.ProjectKey(projectID)
	projectOwnerKey := hierarchy.ProjectPlatformOwnerPrefix + projectID
	projectDeletionKey := deletions.TombstoneKey(deletions.BackingServiceTombstoneKind, projectID)
	projectKeys := []string{projectKey, projectOwnerKey, projectDeletionKey}
	projectRead, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: projectKeys, Revision: revision})
	if err != nil {
		return BackupOwner{}, err
	}
	if projectRead == nil || projectRead.ReadRevision <= 0 || len(projectRead.Values) != len(projectKeys) ||
		revision > 0 && projectRead.ReadRevision != revision {
		return BackupOwner{}, recordcodec.CorruptRecord()
	}
	defer keyvalue.ClearValues(projectRead.Values)
	projectValue, projectOwnerValue, projectDeletion := projectRead.Values[0], projectRead.Values[1], projectRead.Values[2]
	if projectValue == nil {
		return BackupOwner{}, backingServiceNotFound()
	}
	project, err := hierarchy.DecodeProject(projectValue.Value)
	if err != nil || project.ID != projectID {
		return BackupOwner{}, recordcodec.CorruptRecord()
	}
	if project.Kind != hierarchy.ProjectKindBacking || project.TenantID != "" {
		return BackupOwner{}, backingServiceNotFound()
	}
	if project.DeletionTaskID != "" || projectDeletion != nil {
		return BackupOwner{}, errs.New(errs.KindResourceInUse, "Backing Service deletion is in progress")
	}
	if projectOwnerValue == nil || string(projectOwnerValue.Value) != projectID {
		return BackupOwner{}, recordcodec.CorruptRecord()
	}
	revision = projectRead.ReadRevision
	backing, err := repository.GetBackingServiceAtRevision(ctx, projectID, revision)
	if err != nil {
		return BackupOwner{}, err
	}
	environmentID := backing.Record.EnvironmentID
	environmentKey := hierarchy.EnvironmentKey(environmentID)
	environmentOwnerKey := hierarchy.EnvironmentOwnerKey(projectID, environmentID)
	environmentDeletionKey := deletions.TombstoneKey(string(deletions.DeletionTargetEnvironment), environmentID)
	environmentKeys := []string{environmentKey, environmentOwnerKey, environmentDeletionKey}
	environmentRead, err := repository.store.GetMany(
		ctx,
		keyvalue.GetManyRequest{Keys: environmentKeys, Revision: revision},
	)
	if err != nil {
		return BackupOwner{}, err
	}
	if environmentRead == nil || environmentRead.ReadRevision != revision ||
		len(environmentRead.Values) != len(environmentKeys) {
		return BackupOwner{}, recordcodec.CorruptRecord()
	}
	defer keyvalue.ClearValues(environmentRead.Values)
	environmentValue, environmentOwnerValue, environmentDeletion := environmentRead.Values[0], environmentRead.Values[1], environmentRead.Values[2]
	if environmentValue == nil || environmentOwnerValue == nil || string(environmentOwnerValue.Value) != environmentID {
		return BackupOwner{}, recordcodec.CorruptRecord()
	}
	environment, err := hierarchy.DecodeEnvironment(environmentValue.Value)
	if err != nil || environment.ID != environmentID || environment.ProjectID != projectID ||
		environment.Name != "main" {
		return BackupOwner{}, recordcodec.CorruptRecord()
	}
	if environment.DeletionTaskID != "" || environmentDeletion != nil {
		return BackupOwner{}, errs.New(errs.KindResourceInUse, "Backing Service Environment deletion is in progress")
	}
	if provisioningTask == "" && environment.ProvisioningState != hierarchy.EnvironmentProvisioningReady {
		return BackupOwner{}, errs.New(errs.KindStateConflict, "Backing Service Environment is not ready")
	}
	if provisioningTask != "" && (environment.CreateTaskID != provisioningTask ||
		environment.ProvisioningState != hierarchy.EnvironmentProvisioningProvisioning &&
			environment.ProvisioningState != hierarchy.EnvironmentProvisioningFailed) {
		return BackupOwner{}, invalidManagedPostgresInstallation()
	}
	projection, found, err := blueprints.ReadCurrentProjection(ctx, repository.store, environmentID, revision)
	if err != nil {
		return BackupOwner{}, err
	}
	if !found || projection.ReadRevision != revision || projection.Revision <= 0 ||
		len(projection.Record.DesiredServices) != 1 {
		return BackupOwner{}, recordcodec.CorruptRecord()
	}
	service := projection.Record.DesiredServices[0]
	if service.EnvironmentID != environmentID || service.Desired.ID != backing.Record.ServiceID {
		return BackupOwner{}, recordcodec.CorruptRecord()
	}
	adapter, version := service.Desired.Adapter, service.Desired.AdapterVersion
	if provisioningTask != "" {
		plan := projection.Record.ManagedPostgresProvision
		if plan == nil || projection.Record.RevisionID != provisioningTask || plan.TaskID != provisioningTask ||
			plan.ProjectID != projectID || plan.ServiceID != backing.Record.ServiceID || plan.ConsumerID != backing.Record.BackingNetworkID {
			return BackupOwner{}, invalidManagedPostgresInstallation()
		}
	}
	if (adapter != "postgres" || version != "16") && (adapter != "mysql" || version != "8.4") {
		return BackupOwner{}, errs.New(
			errs.KindStrategyNotImplemented,
			"instance backup requires managed PostgreSQL 16 or MySQL 8.4",
		)
	}
	return BackupOwner{
		Record: backing.Record, Project: project, Environment: environment, Adapter: adapter, AdapterVersion: version,
		Volumes:          projection.Record.Volumes,
		RenderGeneration: projection.Record.RenderGeneration,
		ReadRevision:     revision,
		Conditions: []keyvalue.Condition{
			{Key: projectKey, ModRevision: projectValue.ModRevision},
			{Key: projectOwnerKey, ModRevision: projectOwnerValue.ModRevision},
			{Key: projectDeletionKey},
			{Key: environmentKey, ModRevision: environmentValue.ModRevision},
			{Key: environmentOwnerKey, ModRevision: environmentOwnerValue.ModRevision},
			{Key: environmentDeletionKey},
			{Key: blueprints.EnvironmentBlueprintHeadKey(environmentID), ModRevision: projection.Revision},
		},
	}, nil
}
