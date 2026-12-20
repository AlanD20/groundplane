package hostplatform

import (
	"github.com/AlanD20/groundplane/internal/controller/backingservices"
	"github.com/AlanD20/groundplane/internal/controller/backup"
	"github.com/AlanD20/groundplane/internal/controller/backupkey"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupvolumemanifest"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupwork"
	"github.com/AlanD20/groundplane/internal/infra/etcd/executiondiagnostics"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// Wire the native Backup owners and their captured-input transfer boundaries.
func (platform *Platform) newBackupWork(
	queue *workqueue.Repository,
	dependencies ExecutionDependencies,
	diagnostics *executiondiagnostics.Repository,
) (*backup.AgentWork, *backupkey.Work, *backingservices.InstanceRestoreWork, error) {
	inputs, err := backupwork.NewInputRepository(platform.dependencies.Store)
	if err != nil {
		return nil, nil, nil, err
	}
	manifests := backupvolumemanifest.NewRepository(platform.dependencies.Store, inputs.VolumeTransferGuard(queue))
	snapshots, err := backup.NewConfigSnapshotProducer(platform.dependencies.Store, platform.dependencies.Protector)
	if err != nil {
		return nil, nil, nil, err
	}
	runtime, err := etcd.NewBackupRuntimeRepository(platform.dependencies.Store)
	if err != nil {
		return nil, nil, nil, err
	}
	rotations, err := backupkey.NewWork(dependencies.Keys, queue)
	if err != nil {
		return nil, nil, nil, err
	}
	restores, err := backup.NewConfigRestoreProducer(
		platform.dependencies.Store,
		runtime,
		platform.dependencies.Protector,
	)
	if err != nil {
		return nil, nil, nil, err
	}
	reports, err := backup.NewAgentWork(inputs, queue, manifests, snapshots, runtime, restores, diagnostics)
	if err != nil {
		return nil, nil, nil, err
	}
	backingChanges, err := backingchange.NewRepository(platform.dependencies.Store)
	if err != nil {
		return nil, nil, nil, err
	}
	backingChanges.SetPostgresReplacementFactSealer(dependencies.AttachFacts.SealPostgresReplacementFacts)
	if err := reports.ConfigureInstanceRestoreSourceRecovery(backingChanges); err != nil {
		return nil, nil, nil, err
	}
	instanceRestore, err := backingservices.NewInstanceRestoreWork(queue, backingChanges)
	if err != nil {
		return nil, nil, nil, err
	}
	backings, err := backingrecords.NewRepository(platform.dependencies.Store)
	if err != nil {
		return nil, nil, nil, err
	}
	if err := instanceRestore.ConfigurePostgresReplicationWriterFenceAuthority(backings); err != nil {
		return nil, nil, nil, err
	}
	if err := instanceRestore.ConfigureManagedPostgresAdoption(backings, platform.dependencies.Config.Storage.VolumeRoot); err != nil {
		return nil, nil, nil, err
	}
	restoreDesired, err := backingservices.NewInstanceRestoreDesiredCompiler(platform.dependencies.Store, queue)
	if err != nil {
		return nil, nil, nil, err
	}
	if err := instanceRestore.ConfigureInstanceRestoreDesired(restoreDesired.Compile); err != nil {
		return nil, nil, nil, err
	}
	if err := instanceRestore.ConfigurePostgresRollbackDesired(restoreDesired.CompileRollback); err != nil {
		return nil, nil, nil, err
	}
	if err := instanceRestore.ConfigureManagedPostgresRollbackDesired(restoreDesired.CompileManagedRollbackPublication); err != nil {
		return nil, nil, nil, err
	}
	if err := instanceRestore.ConfigureManagedPostgresAdoptionDesired(restoreDesired.CompileManagedPostgresAdoptionPublication); err != nil {
		return nil, nil, nil, err
	}
	if err := platform.dependencies.Channel.ConfigureBackingChangeGrants(instanceRestore); err != nil {
		return nil, nil, nil, err
	}
	if err := platform.dependencies.Channel.ConfigureBackupWork(reports); err != nil {
		return nil, nil, nil, err
	}
	credentials, err := backup.NewWorkSecretDelivery(dependencies.BackupSecrets, queue)
	if err != nil {
		return nil, nil, nil, err
	}
	if err := credentials.ConfigureBackingInstanceRestore(backingChanges); err != nil {
		return nil, nil, nil, err
	}
	if err := platform.dependencies.Channel.ConfigureBackupWorkSecrets(credentials); err != nil {
		return nil, nil, nil, err
	}
	selector, err := backup.NewPostgresCandidateCredentialSelector(queue, backingChanges, dependencies.AttachFacts)
	if err != nil {
		return nil, nil, nil, err
	}
	postgresCandidate, err := backup.NewPostgresCandidateCredentialDelivery(selector, dependencies.AttachFacts)
	if err != nil {
		return nil, nil, nil, err
	}
	if err := platform.dependencies.Channel.ConfigurePostgresCandidateCredentials(postgresCandidate); err != nil {
		return nil, nil, nil, err
	}
	mysqlPrivateAccess, err := backup.NewMySQLPrivateAccessDelivery(queue, backingChanges, dependencies.AttachFacts)
	if err != nil {
		return nil, nil, nil, err
	}
	if err := platform.dependencies.Channel.ConfigureMySQLPrivateAccess(mysqlPrivateAccess); err != nil {
		return nil, nil, nil, err
	}
	return reports, rotations, instanceRestore, nil
}
