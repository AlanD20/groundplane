package etcd

import (
	"context"

	"github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupsources"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func (repository *BackupRuntimeRepository) ListVerifiedBackingRecoveryPoints(
	ctx context.Context,
	projectID string,
	request backupruntime.BackupRecoveryPointPageRequest,
) (backupruntime.BackupRecoveryPointPage, error) {
	backings, err := backingservices.NewRepository(repository.store)
	if err != nil {
		return backupruntime.BackupRecoveryPointPage{}, err
	}
	currentOwner, err := backings.ReadBackupOwner(ctx, projectID, 0)
	if err != nil {
		return backupruntime.BackupRecoveryPointPage{}, err
	}
	owner := currentOwner
	if request.Revision != 0 && request.Revision != currentOwner.ReadRevision {
		// A historical cursor does not bypass current ownership or deletion.
		owner, err = backings.ReadBackupOwner(ctx, projectID, request.Revision)
		if err != nil {
			return backupruntime.BackupRecoveryPointPage{}, err
		}
		if owner.EnvironmentID != currentOwner.EnvironmentID || owner.ServiceID != currentOwner.ServiceID {
			return backupruntime.BackupRecoveryPointPage{}, errs.New(
				errs.KindMalformedRequest,
				"recovery point cursor belongs to a prior Backing Service owner",
			)
		}
	}
	request.Revision = owner.ReadRevision
	source, err := backupsources.ReadInstanceSource(ctx, repository.store, owner)
	if err != nil {
		return backupruntime.BackupRecoveryPointPage{}, err
	}
	format := backupruntime.BackupRuntimeFormatPostgresInstance
	if owner.Adapter == "mysql" {
		format = backupruntime.BackupRuntimeFormatMySQLInstance
	}
	return repository.Writer.ListVerifiedRecoveryPointsForBackingService(ctx, backupruntime.BackingRecoveryPointScope{
		ProjectID: owner.ProjectID, EnvironmentID: owner.EnvironmentID, ServiceID: owner.ServiceID,
		SourceID: source.ID, Format: format,
	}, request)
}
