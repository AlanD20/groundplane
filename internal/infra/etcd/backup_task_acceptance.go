package etcd

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/deletions"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/taskjournal"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// BackupTaskAcceptance contains ancestry only. Accepting a queued action must
// not read the current policy, key material, Connector, Point or runtime.
type BackupTaskAcceptance struct {
	Owner  taskjournal.TaskOwner
	Name   string
	Guards []keyvalue.Condition
}

func (repository *BackupRuntimeRepository) ReadBackupTaskAcceptance(
	ctx context.Context,
	environmentID string,
) (BackupTaskAcceptance, error) {
	return readBackupTaskAcceptance(ctx, repository.store, environmentID)
}

func (repository *BackupPolicyRepository) ReadBackupTaskAcceptance(
	ctx context.Context,
	environmentID string,
) (BackupTaskAcceptance, error) {
	return readBackupTaskAcceptance(ctx, repository.store, environmentID)
}

func (repository *BackupRuntimeRepository) ReadBackingBackupTaskAcceptance(
	ctx context.Context,
	projectID string,
) (BackupTaskAcceptance, error) {
	if err := keyvalue.ValidateContext(ctx); err != nil {
		return BackupTaskAcceptance{}, err
	}
	if ids.Validate(ids.KindProject, projectID) != nil {
		return BackupTaskAcceptance{}, errs.New(errs.KindValidationFailed, "Backing Service id is invalid")
	}
	store := repository.store
	projectKey := hierarchy.ProjectKey(projectID)
	platformOwnerKey := hierarchy.ProjectPlatformOwnerPrefix + projectID
	mainKey := hierarchy.EnvironmentNameKey(projectID, "main")
	projectDeletionKey := deletions.TombstoneKey(deletions.BackingServiceTombstoneKind, projectID)
	projectKeys := []string{projectKey, platformOwnerKey, mainKey, projectDeletionKey}
	read, err := store.GetMany(ctx, keyvalue.GetManyRequest{Keys: projectKeys})
	if err != nil {
		return BackupTaskAcceptance{}, err
	}
	if read == nil || read.ReadRevision <= 0 || len(read.Values) != len(projectKeys) {
		return BackupTaskAcceptance{}, recordcodec.CorruptRecord()
	}
	defer keyvalue.ClearValues(read.Values)
	projectValue, projectOwner, mainIndex, deletion := read.Values[0], read.Values[1], read.Values[2], read.Values[3]
	if projectValue == nil {
		return BackupTaskAcceptance{}, errs.New(errs.KindBackingServiceNotFound, "Backing Service was not found")
	}
	project, err := hierarchy.DecodeProject(projectValue.Value)
	if err != nil || project.ID != projectID {
		return BackupTaskAcceptance{}, recordcodec.CorruptRecord()
	}
	if project.Kind != hierarchy.ProjectKindBacking || project.TenantID != "" {
		return BackupTaskAcceptance{}, errs.New(errs.KindBackingServiceNotFound, "Backing Service was not found")
	}
	if project.DeletionTaskID != "" || deletion != nil {
		return BackupTaskAcceptance{}, errs.New(errs.KindResourceInUse, "Backing Service deletion is in progress")
	}
	if projectOwner == nil || string(projectOwner.Value) != projectID || mainIndex == nil ||
		ids.Validate(ids.KindEnvironment, string(mainIndex.Value)) != nil {
		return BackupTaskAcceptance{}, recordcodec.CorruptRecord()
	}
	environmentID := string(mainIndex.Value)
	environmentKey := hierarchy.EnvironmentKey(environmentID)
	environmentOwnerKey := hierarchy.EnvironmentOwnerKey(projectID, environmentID)
	environmentDeletionKey := deletions.TombstoneKey(string(deletions.DeletionTargetEnvironment), environmentID)
	environmentKeys := []string{environmentKey, environmentOwnerKey, environmentDeletionKey}
	environmentRead, err := store.GetMany(
		ctx,
		keyvalue.GetManyRequest{Keys: environmentKeys, Revision: read.ReadRevision},
	)
	if err != nil {
		return BackupTaskAcceptance{}, err
	}
	if environmentRead == nil || environmentRead.ReadRevision != read.ReadRevision ||
		len(environmentRead.Values) != len(environmentKeys) {
		return BackupTaskAcceptance{}, recordcodec.CorruptRecord()
	}
	defer keyvalue.ClearValues(environmentRead.Values)
	environmentValue, environmentOwner, environmentDeletion := environmentRead.Values[0], environmentRead.Values[1], environmentRead.Values[2]
	if environmentValue == nil || environmentOwner == nil || string(environmentOwner.Value) != environmentID {
		return BackupTaskAcceptance{}, recordcodec.CorruptRecord()
	}
	environment, err := hierarchy.DecodeEnvironment(environmentValue.Value)
	if err != nil || environment.ID != environmentID || environment.ProjectID != projectID ||
		environment.Name != "main" {
		return BackupTaskAcceptance{}, recordcodec.CorruptRecord()
	}
	if environment.DeletionTaskID != "" || environmentDeletion != nil {
		return BackupTaskAcceptance{}, errs.New(
			errs.KindResourceInUse,
			"Backing Service Environment deletion is in progress",
		)
	}
	owner, err := taskjournal.EnvironmentTaskOwner(project, environment)
	if err != nil {
		return BackupTaskAcceptance{}, err
	}
	return BackupTaskAcceptance{
		Owner: owner, Name: project.Name,
		Guards: []keyvalue.Condition{
			{Key: projectKey, ModRevision: projectValue.ModRevision},
			{Key: platformOwnerKey, ModRevision: projectOwner.ModRevision},
			{Key: mainKey, ModRevision: mainIndex.ModRevision},
			{Key: projectDeletionKey},
			{Key: environmentKey, ModRevision: environmentValue.ModRevision},
			{Key: environmentOwnerKey, ModRevision: environmentOwner.ModRevision},
			{Key: environmentDeletionKey},
		},
	}, nil
}

func readBackupTaskAcceptance(
	ctx context.Context,
	store hierarchyStore,
	environmentID string,
) (BackupTaskAcceptance, error) {
	if ids.Validate(ids.KindEnvironment, environmentID) != nil {
		return BackupTaskAcceptance{}, errs.New(errs.KindValidationFailed, "Backup Environment id is invalid")
	}
	read, err := store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{hierarchy.EnvironmentKey(environmentID)}})
	if err != nil {
		return BackupTaskAcceptance{}, err
	}
	if read == nil || read.ReadRevision <= 0 || len(read.Values) != 1 || read.Values[0] == nil {
		return BackupTaskAcceptance{}, errs.New(errs.KindEnvironmentNotFound, "Backup Environment was not found")
	}
	defer keyvalue.ClearValues(read.Values)
	environment, err := hierarchy.DecodeEnvironment(read.Values[0].Value)
	if err != nil || environment.ID != environmentID {
		return BackupTaskAcceptance{}, errs.New(errs.KindInternal, "Backup Environment identity is corrupt")
	}
	projectRead, err := store.GetMany(
		ctx,
		keyvalue.GetManyRequest{
			Keys:     []string{hierarchy.ProjectKey(environment.ProjectID)},
			Revision: read.ReadRevision,
		},
	)
	if err != nil {
		return BackupTaskAcceptance{}, err
	}
	if projectRead == nil || projectRead.ReadRevision != read.ReadRevision || len(projectRead.Values) != 1 ||
		projectRead.Values[0] == nil {
		return BackupTaskAcceptance{}, errs.New(errs.KindProjectNotFound, "Backup Project was not found")
	}
	defer keyvalue.ClearValues(projectRead.Values)
	project, err := hierarchy.DecodeProject(projectRead.Values[0].Value)
	if err != nil || project.ID != environment.ProjectID || project.Kind != hierarchy.ProjectKindTenant {
		return BackupTaskAcceptance{}, errs.New(
			errs.KindValidationFailed,
			"Backing Environments cannot own Backup actions",
		)
	}
	owner, err := taskjournal.EnvironmentTaskOwner(project, environment)
	return BackupTaskAcceptance{Owner: owner, Name: environment.Name}, err
}
