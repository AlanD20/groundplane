package backingchange

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// PublishSuccessfulPostgresRollback commits the exact reviewed original
// runtime, serving proof, Blueprint, and release of every owned Environment
// fence. Only this verified terminal result can use Backing recovery storage.
func (repository *Repository) PublishSuccessfulPostgresRollback(ctx context.Context, authority workqueue.ResumeView,
	proof workexecution.Input, compiled environmentprojection.EnvironmentComposeProjection, desired workqueue.Change,
	session []keyvalue.Condition, at time.Time,
) (keyvalue.TransactionResult, error) {
	var zero keyvalue.TransactionResult
	var logicalAccess bool
	publication, err := repository.prepareSuccessfulPostgresRollback(
		ctx,
		authority,
		proof,
		compiled,
		desired,
		at,
		&logicalAccess,
	)
	if err != nil {
		return zero, err
	}
	if logicalAccess {
		return repository.commitPostgresServingPublication(ctx, publication, session)
	}
	return repository.commitBoundedPostgresRollback(ctx, publication, session)
}

func (repository *Repository) commitBoundedPostgresRollback(ctx context.Context, decision workqueue.Change,
	session []keyvalue.Condition,
) (keyvalue.TransactionResult, error) {
	var zero keyvalue.TransactionResult
	defer keyvalue.ClearMutationValues(decision.Mutations)
	var err error
	decision.Conditions, err = keyvalue.MergeExactGuards(decision.Conditions, session)
	if err != nil {
		return zero, err
	}
	budget, err := repository.work.Measure(ctx, decision)
	if err != nil {
		return zero, err
	}
	if budget.Fits() {
		return repository.work.Commit(ctx, decision)
	}
	if budget.Operations < 0 || budget.Operations > 128-len(keyvalue.ImageSelectionConditions(ctx, nil)) ||
		budget.Bytes < 0 || budget.Bytes > keyvalue.MaximumBytes {
		return zero, errs.Newf(errs.KindValidationFailed,
			"PostgreSQL rollback exceeds its atomic storage limit: %d operations, %d/%d bytes",
			budget.Operations, budget.Bytes, keyvalue.MaximumBytes)
	}
	storage, ok := repository.store.(workqueue.BackingRecoveryStore)
	if !ok {
		return zero, errs.New(errs.KindInternal, "atomic PostgreSQL rollback storage is unavailable")
	}
	return storage.TransactBackingRecovery(ctx, decision.Conditions, decision.Mutations)
}
