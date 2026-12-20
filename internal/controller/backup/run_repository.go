package backup

import (
	"context"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/secretvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	backupplanning "github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	backupruntime "github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	idempotencyrecord "github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	etcdstore "github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	taskjournal "github.com/AlanD20/groundplane/internal/infra/etcd/taskjournal"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"time"
)

// BackupRunPrepareInput contains only identities and the selected fixed
// revision. The repository fills it with immutable policy, hierarchy, source,
// target, connector, credential, key, and config evidence after idempotency
// replay has been resolved.
type BackupRunPrepareInput struct {
	EnvironmentID    string
	BackingProjectID string
	TaskID           string
	OperationID      string
	PlanID           string
	StepIDs          []string
	FixedRevision    int64
	CreatedAt        time.Time
	Initiator        backupruntime.BackupRunInitiator
	ScheduledAt      *time.Time
}

// BackupRunPrepared is returned by the repository only after all fixed-
// revision evidence has been validated. Publication remains opaque and
// one-shot.
type BackupRunPrepared struct {
	EnvironmentName string
	HostID          string
	Scope           *agentpb.BackupPlanScope
	Authority       []*agentpb.BackupStepAuthority
	Artifacts       []*agentpb.ComposeArtifact
	Run             backupruntime.BackupRunRecord
	Owner           taskjournal.TaskOwner
	Publication     backupRunPublication
}

type backupRunPublication interface {
	PrepareWorkAuthority(
		context.Context,
		workexecution.Task,
		workexecution.Item,
		*agentpb.BackupWorkInput,
	) (workqueue.Change, error)
	PublishWork(context.Context, workexecution.Task, workexecution.Item, *agentpb.BackupWorkInput,
		idempotencyrecord.IdempotencyMarker) (etcd.IdempotencyTransactionResult, error)
	Clear()
}

// BackupRunRepository is the narrow durable seam needed by the bodyless
// manual backup service. Implementations must not read state until after the
// idempotency coordinator has completed ResolveExisting.
type BackupRunRepository interface {
	ReadBackupTaskAcceptance(context.Context, string) (etcd.BackupTaskAcceptance, error)
	ReadBackingBackupTaskAcceptance(context.Context, string) (etcd.BackupTaskAcceptance, error)
	PrepareBackupRun(context.Context, BackupRunPrepareInput) (BackupRunPrepared, error)
}

type durableBackupRunRepository struct {
	runtime         *etcd.BackupRuntimeRepository
	resolveDatabase backupplanning.BackupDatabaseIdentityResolver
	serviceFacts    backupplanning.BackupServiceFactResolver
	configSnapshots *ConfigSnapshotProducer
	instanceSources backupplanning.BackupInstanceSourceResolver
}

func NewDurableBackupRunRepository(
	runtime *etcd.BackupRuntimeRepository,
	facts backupplanning.BackupDatabaseIdentityResolver,
	store etcdstore.Store, protector *secretvalue.Protector,
	mysqlTools MySQLInstanceToolSelector,
) (*durableBackupRunRepository, error) {
	if runtime == nil || facts == nil {
		return nil, errs.New(errs.KindInternal, "backup run repository dependencies are required")
	}
	configSnapshots, err := NewConfigSnapshotProducer(store, protector)
	if err != nil {
		return nil, err
	}
	return &durableBackupRunRepository{
		runtime: runtime, resolveDatabase: facts,
		serviceFacts: NewBackupServiceFactResolver(store), configSnapshots: configSnapshots,
		instanceSources: NewBackupInstanceSourceResolverWithMySQLTools(store, mysqlTools),
	}, nil
}

func (repository *durableBackupRunRepository) PrepareBackupRun(
	ctx context.Context,
	input BackupRunPrepareInput,
) (BackupRunPrepared, error) {
	prepared, err := repository.runtime.PrepareManualBackupRun(ctx, backupplanning.ManualBackupRunInput{
		EnvironmentID: input.EnvironmentID, BackingProjectID: input.BackingProjectID,
		TaskID: input.TaskID, OperationID: input.OperationID, PlanID: input.PlanID,
		FixedRevision: input.FixedRevision, CreatedAt: input.CreatedAt,
		Initiator: input.Initiator, ScheduledAt: input.ScheduledAt,
		ResolveConfig:      repository.configSnapshots.ResolveConfigSnapshot,
		ResolveServiceFact: repository.serviceFacts,
		ResolveInstance:    repository.instanceSources,
	}, repository.resolveDatabase)
	if err != nil {
		return BackupRunPrepared{}, err
	}
	return BackupRunPrepared{
		EnvironmentName: prepared.EnvironmentName,
		HostID:          prepared.HostID,
		Scope:           prepared.Scope, Authority: prepared.Authority,
		Artifacts: prepared.Artifacts,
		Run:       prepared.Run, Owner: prepared.Owner, Publication: prepared.Publication,
	}, nil
}

func (repository *durableBackupRunRepository) ReadBackupTaskAcceptance(
	ctx context.Context,
	environmentID string,
) (etcd.BackupTaskAcceptance, error) {
	return repository.runtime.ReadBackupTaskAcceptance(ctx, environmentID)
}

func (repository *durableBackupRunRepository) ReadBackingBackupTaskAcceptance(
	ctx context.Context,
	projectID string,
) (etcd.BackupTaskAcceptance, error) {
	return repository.runtime.ReadBackingBackupTaskAcceptance(ctx, projectID)
}
