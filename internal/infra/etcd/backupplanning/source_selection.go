package backupplanning

import (
	"context"
	"github.com/AlanD20/groundplane/internal/common/ids"
	backuppolicy "github.com/AlanD20/groundplane/internal/infra/etcd/backuppolicy"
	backupruntime "github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	hierarchyrecord "github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	etcdstore "github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func (repository *Planner) prepareManualBackupSource(
	ctx context.Context,
	run backupruntime.BackupRunRecord,
	source backuppolicy.BackupSourceRecord,
	sourceRevision int64,
	ordinal uint32,
	fixedRevision int64,
	resolveDatabase BackupDatabaseIdentityResolver,
) (backupruntime.BackupRunSourceAttemptRecord, error) {
	attempt, err := newBackupSourceAttempt(run, source, sourceRevision, ordinal)
	if err != nil {
		return backupruntime.BackupRunSourceAttemptRecord{}, err
	}
	switch attempt.Kind {
	case backupruntime.BackupRuntimeSourceAttach:
		return repository.prepareManualDatabaseSource(ctx, attempt, run.EnvironmentID, fixedRevision, resolveDatabase)
	case backupruntime.BackupRuntimeSourceVolume:
		return repository.prepareManualVolumeSource(ctx, attempt, run.EnvironmentID, fixedRevision)
	case backupruntime.BackupRuntimeSourceConfig:
		return repository.prepareManualConfigSource(ctx, run, source, attempt, fixedRevision)
	default:
		return backupruntime.BackupRunSourceAttemptRecord{}, errs.New(
			errs.KindStrategyNotImplemented, "backup source strategy is not implemented",
		)
	}
}

func newBackupSourceAttempt(
	run backupruntime.BackupRunRecord,
	source backuppolicy.BackupSourceRecord,
	sourceRevision int64,
	ordinal uint32,
) (backupruntime.BackupRunSourceAttemptRecord, error) {
	pointID := ids.New(ids.KindRecoveryPoint)
	pointCreatedAt, err := ids.Timestamp(ids.KindRecoveryPoint, pointID)
	if err != nil {
		return backupruntime.BackupRunSourceAttemptRecord{}, errs.Wrap(errs.KindInternal, err)
	}
	return backupruntime.BackupRunSourceAttemptRecord{
		Ordinal:                ordinal,
		SourceID:               source.ID,
		Kind:                   backupruntime.BackupRuntimeSourceKind(source.Kind),
		TargetID:               source.TargetID,
		SourceRevision:         sourceRevision,
		RecoveryPointID:        pointID,
		RecoveryPointCreatedAt: pointCreatedAt,
		ObjectKey:              run.ConnectorPrefix + run.EnvironmentID + "/" + source.ID + "/" + pointID + "/artifact.bin",
		State:                  backupruntime.BackupSourceAttemptPending,
		Phase:                  backupruntime.BackupSourcePhaseCapture,
	}, nil
}

func (repository *Planner) prepareManualConfigSource(ctx context.Context, run backupruntime.BackupRunRecord,
	source backuppolicy.BackupSourceRecord, attempt backupruntime.BackupRunSourceAttemptRecord, fixedRevision int64,
) (backupruntime.BackupRunSourceAttemptRecord, error) {
	if run.Encryption != backupruntime.BackupRuntimeEncryptionAge || source.TargetID != run.EnvironmentID {
		return backupruntime.BackupRunSourceAttemptRecord{}, errs.New(
			errs.KindStateConflict, "config backup source requires age encryption",
		)
	}
	read, readErr := repository.reader.ReadFixedKeys(
		ctx,
		[]string{hierarchyrecord.EnvironmentKey(run.EnvironmentID)},
		fixedRevision,
	)
	if readErr != nil {
		return backupruntime.BackupRunSourceAttemptRecord{}, readErr
	}
	defer etcdstore.ClearValues(read.Values)
	if read.Values[0] == nil {
		return backupruntime.BackupRunSourceAttemptRecord{}, errs.New(
			errs.KindStateConflict,
			"config target is unavailable",
		)
	}
	attempt.TargetRevision = read.Values[0].ModRevision
	attempt.Format = backupruntime.BackupRuntimeFormatConfig
	attempt.Snapshot.Config = &backupruntime.BackupConfigSourceSnapshot{
		ConfigSnapshotID: run.TaskID, ReadRevision: fixedRevision,
	}
	return attempt, nil
}
