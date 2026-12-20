package workqueue

import (
	"bytes"
	"context"
	"net/http"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/acceptedactions"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const (
	BackingInstanceRestorePreparationKind       = "backing-instance-restore"
	BackingDatabaseReplacementPreparationKind   = "backing-database-replacement"
	BackingInstanceRollbackPreparationKind      = "backing-instance-rollback"
	BackingPostgresRuntimeChangePreparationKind = "backing-postgres-runtime-change"
)

var ErrBackingRecoveryPublicationBudget = errs.New(errs.KindValidationFailed,
	"Backing recovery exceeds its atomic publication limit")

type BackingRecoveryStore interface {
	MeasureTransaction(context.Context, []keyvalue.Condition, []keyvalue.Mutation) (keyvalue.TransactionBudget, error)
	TransactBackingRecovery(
		context.Context,
		[]keyvalue.Condition,
		[]keyvalue.Mutation,
	) (keyvalue.TransactionResult, error)
}

type DirectPostgresRestoreStore interface {
	TransactDirectPostgresRestore(
		context.Context,
		[]keyvalue.Condition,
		[]keyvalue.Mutation,
	) (keyvalue.TransactionResult, error)
}

// BackingPublicationStore groups the closed Backing transaction ports used by
// Controller composition while each publication owner accepts only its own port.
type BackingPublicationStore interface {
	BackingCreationStore
	BackingRecoveryStore
}

// BackingRecoveryPublisher gives accepted instance recovery a bounded atomic
// publication for the exact Backing and consumer fences. Other Task creation
// and all later Work transitions keep the ordinary transaction limits.
type BackingRecoveryPublisher struct{ store BackingRecoveryStore }

func NewBackingRecoveryPublisher(store BackingRecoveryStore) (*BackingRecoveryPublisher, error) {
	if store == nil {
		return nil, errs.New(errs.KindInternal, "Backing recovery publication storage is required")
	}
	return &BackingRecoveryPublisher{store: store}, nil
}

func (publisher *BackingRecoveryPublisher) Commit(ctx context.Context, kind string, snapshot TaskSnapshot,
	task workexecution.Task, item workexecution.Item, at time.Time, changes ...Change,
) (keyvalue.TransactionResult, error) {
	return publisher.commit(ctx, kind, snapshot, task, item, at, false, changes...)
}

func (publisher *BackingRecoveryPublisher) CommitDirectPostgresRestore(ctx context.Context, snapshot TaskSnapshot,
	task workexecution.Task, item workexecution.Item, at time.Time, changes ...Change,
) (keyvalue.TransactionResult, error) {
	return publisher.commit(ctx, BackingInstanceRestorePreparationKind, snapshot, task, item, at, true, changes...)
}

func (publisher *BackingRecoveryPublisher) CommitPostgresDatabaseReplacement(ctx context.Context, snapshot TaskSnapshot,
	task workexecution.Task, item workexecution.Item, at time.Time, changes ...Change,
) (keyvalue.TransactionResult, error) {
	return publisher.commit(ctx, BackingDatabaseReplacementPreparationKind, snapshot, task, item, at, true, changes...)
}

// CommitPostgresRuntimeChange promotes the exact accepted operator request
// and reviewed BackingChange Work in the same bounded publication.
func (publisher *BackingRecoveryPublisher) CommitPostgresRuntimeChange(ctx context.Context, snapshot TaskSnapshot,
	task workexecution.Task, item workexecution.Item, at time.Time, changes ...Change,
) (keyvalue.TransactionResult, error) {
	return publisher.commit(
		ctx,
		BackingPostgresRuntimeChangePreparationKind,
		snapshot,
		task,
		item,
		at,
		false,
		changes...)
}

func (publisher *BackingRecoveryPublisher) commit(ctx context.Context, kind string, snapshot TaskSnapshot,
	task workexecution.Task, item workexecution.Item, at time.Time, directPostgres bool, changes ...Change,
) (keyvalue.TransactionResult, error) {
	var zero keyvalue.TransactionResult
	if err := keyvalue.ValidateContext(ctx); err != nil {
		return zero, err
	}
	accepted := snapshot.Task
	if publisher == nil || publisher.store == nil || !exactBackingRecoveryOperation(kind, accepted, item) ||
		snapshot.Revision <= 0 || !accepted.PendingPreparation() || accepted.Validate() != nil || accepted.Stop != nil ||
		accepted.Actor != workexecution.OperatorActor ||
		accepted.Scope.TenantID != "" || accepted.Scope.ProjectID != accepted.TargetID ||
		ids.Validate(
			ids.KindProject,
			task.TargetID,
		) != nil || ids.Validate(ids.KindEnvironment, task.Scope.EnvironmentID) != nil ||
		task.ID != accepted.ID || task.Scope != accepted.Scope || task.Actor != accepted.Actor || task.Action != accepted.Action ||
		task.TargetID != accepted.TargetID || task.TargetName != accepted.TargetName || task.AcceptedIntent == nil ||
		*task.AcceptedIntent != *accepted.AcceptedIntent || !slices.Equal(task.After, accepted.After) ||
		!task.CreatedAt.Equal(accepted.CreatedAt) || !task.Deadline.Equal(accepted.Deadline) ||
		task.ExpectedItems != 1 || task.PublicationComplete || task.Progress.Total() != 0 || task.Validate() != nil ||
		item.Operation != workexecution.BackingChange || item.TaskID != task.ID || item.AttemptNumber != 0 ||
		item.Placement.Executor != workexecution.Agent || item.Phase != workexecution.Ready ||
		ids.Validate(ids.KindService, item.TargetID) != nil || item.Input == nil || *item.Input != task.Intent ||
		!slices.Contains(item.Claims, workexecution.Claim{ScopeID: task.Scope.EnvironmentID}) ||
		!slices.Contains(item.Claims, workexecution.Claim{ScopeID: item.TargetID}) {
		return zero, invalid(
			"only an exact accepted Backing restore, rollback or PostgreSQL runtime change may use recovery publication",
		)
	}
	joined, err := JoinChanges(changes...)
	if err != nil {
		return zero, err
	}
	publishedTask, err := workexecution.CountPublication(task, []workexecution.Item{item}, at)
	if err != nil {
		return zero, err
	}
	publishedTask.PublicationComplete = true
	taskBytes, err := EncodeTask(publishedTask)
	if err != nil {
		return zero, err
	}
	defer clear(taskBytes)
	itemBytes, err := EncodeItem(item)
	if err != nil {
		return zero, err
	}
	defer clear(itemBytes)
	if !slices.Contains(joined.Conditions, keyvalue.Condition{Key: TaskKey(task.ID), ModRevision: snapshot.Revision}) ||
		!slices.Contains(joined.Conditions, keyvalue.Condition{Key: ItemKey(item.ID)}) ||
		!hasExactRecoveryPublication(joined.Mutations, TaskKey(task.ID), taskBytes) ||
		!hasExactRecoveryPublication(joined.Mutations, ItemKey(item.ID), itemBytes) {
		return zero, invalid("Backing recovery publication must promote the exact Task and native Work")
	}
	var protectedRoute string
	switch kind {
	case BackingPostgresRuntimeChangePreparationKind:
		protectedRoute = backingchange.PostgresRuntimeChangeApplyRoute
	case BackingDatabaseReplacementPreparationKind:
		protectedRoute = backingchange.DatabaseReplacementApplyRoute
	}
	if protectedRoute != "" {
		if !at.Before(accepted.Deadline) || at.Before(accepted.UpdatedAt) || at.Before(task.UpdatedAt) ||
			item.TargetName != task.TargetName || item.Validate() != nil {
			return zero, invalid("PostgreSQL recovery must publish its exact eligible Backing Work")
		}
		guards, err := publisher.readAcceptedBackingRecovery(ctx, snapshot, kind, protectedRoute)
		if err != nil {
			return zero, err
		}
		joined.Conditions, err = keyvalue.MergeExactGuards(joined.Conditions, guards)
		if err != nil {
			return zero, err
		}
	}
	budget, err := publisher.store.MeasureTransaction(ctx, joined.Conditions, joined.Mutations)
	if err != nil {
		return zero, err
	}
	imageFailureReads := len(keyvalue.ImageSelectionConditions(ctx, nil))
	if budget.Operations < 0 || budget.Bytes < 0 || budget.Bytes > keyvalue.MaximumBytes {
		return zero, ErrBackingRecoveryPublicationBudget
	}
	if directPostgres {
		if max(
			len(joined.Conditions)+imageFailureReads,
			len(joined.Mutations),
			imageFailureReads,
		) > keyvalue.MaximumDirectPostgresRestoreOperationsPerArm {
			return zero, ErrBackingRecoveryPublicationBudget
		}
		storage, ok := publisher.store.(DirectPostgresRestoreStore)
		if !ok {
			return zero, errs.New(errs.KindInternal, "Direct PostgreSQL restore publication storage is unavailable")
		}
		return storage.TransactDirectPostgresRestore(ctx, joined.Conditions, joined.Mutations)
	}
	if budget.Operations > 128-imageFailureReads {
		return zero, ErrBackingRecoveryPublicationBudget
	}
	return publisher.store.TransactBackingRecovery(ctx, joined.Conditions, joined.Mutations)
}

func exactBackingRecoveryOperation(kind string, task workexecution.Task, item workexecution.Item) bool {
	switch kind {
	case BackingInstanceRestorePreparationKind:
		return task.Action == workexecution.ActionRestore
	case BackingDatabaseReplacementPreparationKind:
		return task.Action == workexecution.ActionRestore &&
			item.ID == ids.DeriveAt(
				ids.KindWorkItem,
				task.CreatedAt,
				task.ID,
				BackingDatabaseReplacementPreparationKind,
			)
	case BackingInstanceRollbackPreparationKind:
		return task.Action == workexecution.ActionRollback &&
			item.ID == ids.DeriveAt(ids.KindWorkItem, task.CreatedAt, task.ID, BackingInstanceRollbackPreparationKind)
	case BackingPostgresRuntimeChangePreparationKind:
		return task.Action == workexecution.ActionUpdate &&
			item.ID == ids.DeriveAt(
				ids.KindWorkItem,
				task.CreatedAt,
				task.ID,
				BackingPostgresRuntimeChangePreparationKind,
			)
	default:
		return false
	}
}

func (publisher *BackingRecoveryPublisher) readAcceptedBackingRecovery(ctx context.Context, task TaskSnapshot,
	preparationKind, route string,
) ([]keyvalue.Condition, error) {
	store, ok := publisher.store.(Store)
	if !ok {
		return nil, errs.New(errs.KindInternal, "PostgreSQL recovery publication requires accepted action storage")
	}
	accepted, err := acceptedactions.NewRepository(store)
	if err != nil {
		return nil, err
	}
	native, revision := task.Task, task.Revision
	manifest, err := accepted.ReadManifest(ctx, native.ID, *native.AcceptedIntent, revision)
	if err != nil {
		return nil, err
	}
	kind, err := accepted.ReadKind(ctx, native.ID, *native.AcceptedIntent, revision)
	if err != nil {
		return nil, err
	}
	queue := &Repository{store: store}
	marker, guards, err := queue.ReadAcceptedTaskReplay(ctx, task, revision)
	if err != nil {
		return nil, err
	}
	defer clear(marker.Intent.Ciphertext)
	defer clear(marker.Response.Body)
	if manifest.Record.Kind != preparationKind || kind.Record.Kind != manifest.Record.Kind ||
		kind.Revision != manifest.Revision ||
		!slices.Contains(
			guards,
			keyvalue.Condition{Key: replayBindingKey(native.ID), ModRevision: manifest.Revision},
		) ||
		marker.Locator.Method != http.MethodPost || marker.Locator.Route != route ||
		marker.Locator.ScopeKind != idempotency.IdempotencyScopeProject || marker.Locator.ScopeID != native.TargetID ||
		marker.Response.Status != http.StatusAccepted {
		return nil, invalid("PostgreSQL recovery publication differs from its protected accepted request")
	}
	return append(guards, keyvalue.Condition{Key: acceptedactions.Key(native.ID), ModRevision: manifest.Revision},
		keyvalue.Condition{Key: acceptedactions.KindKey(native.ID), ModRevision: kind.Revision}), nil
}

func hasExactRecoveryPublication(mutations []keyvalue.Mutation, key string, want []byte) bool {
	return slices.ContainsFunc(mutations, func(mutation keyvalue.Mutation) bool {
		return mutation.Key == key && mutation.Type == keyvalue.MutationPut && bytes.Equal(mutation.Value, want)
	})
}
