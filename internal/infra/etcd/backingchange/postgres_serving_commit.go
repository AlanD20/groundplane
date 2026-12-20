package backingchange

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// PublishSuccessfulPostgresRestore commits only the already verified PostgreSQL
// restore's terminal settlement. The larger bounded lane is never available
// for general work mutations or an unverified effect.
func (repository *Repository) PublishSuccessfulPostgresRestore(
	ctx context.Context,
	authority workqueue.ResumeView,
	compiled environmentprojection.EnvironmentComposeProjection,
	desired workqueue.Change,
	session []keyvalue.Condition,
	at time.Time,
) (keyvalue.TransactionResult, error) {
	var zero keyvalue.TransactionResult
	publication, err := repository.PrepareSuccessfulPostgresRestore(ctx, authority, compiled, desired, at)
	if err != nil {
		return zero, err
	}
	return repository.commitPostgresServingPublication(ctx, publication, session)
}

func (repository *Repository) commitPostgresServingPublication(ctx context.Context, publication workqueue.Change,
	session []keyvalue.Condition,
) (keyvalue.TransactionResult, error) {
	var zero keyvalue.TransactionResult
	var err error
	defer keyvalue.ClearMutationValues(publication.Mutations)
	publication.Conditions, err = keyvalue.MergeExactGuards(publication.Conditions, session)
	if err != nil {
		return zero, err
	}
	budget, err := repository.work.Measure(ctx, publication)
	if err != nil {
		return zero, err
	}
	if budget.Fits() {
		return repository.work.Commit(ctx, publication)
	}
	compares := len(keyvalue.ImageSelectionConditions(ctx, publication.Conditions))
	if max(compares, len(publication.Mutations)) > keyvalue.MaximumDirectPostgresRestoreOperationsPerArm ||
		budget.Bytes > keyvalue.MaximumBytes {
		return zero, errs.Newf(errs.KindValidationFailed,
			"PostgreSQL restore settlement exceeds its atomic storage limit: %d comparisons, %d writes, %d/%d bytes",
			compares, len(publication.Mutations), budget.Bytes, keyvalue.MaximumBytes)
	}
	storage, ok := repository.store.(workqueue.DirectPostgresRestoreStore)
	if !ok {
		return zero, errs.New(errs.KindInternal, "atomic PostgreSQL restore settlement storage is unavailable")
	}
	return storage.TransactDirectPostgresRestore(ctx, publication.Conditions, publication.Mutations)
}
