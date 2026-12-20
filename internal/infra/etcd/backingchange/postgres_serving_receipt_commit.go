package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func (repository *Repository) PublishPostgresServingReceipt(ctx context.Context, ref AttemptRef, revision int64,
	request PostgresServingRequest, session []keyvalue.Condition, at time.Time,
) (change.Receipt, int64, error) {
	prepared, err := repository.PreparePostgresServingReceipt(ctx, ref, revision, request, at)
	if err != nil {
		return change.Receipt{}, 0, err
	}
	return repository.commitPostgresServingReceipt(ctx, request.GrantRevision, prepared, session)
}

func (repository *Repository) PublishInterruptedPostgresServingReceipt(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	executor workexecution.Identity,
	dispatchRevision int64,
	request PostgresServingRequest,
	session []keyvalue.Condition,
	at time.Time,
) (change.Receipt, int64, error) {
	prepared, err := repository.PrepareInterruptedPostgresServingReceipt(
		ctx,
		ref,
		revision,
		executor,
		dispatchRevision,
		request,
		at,
	)
	if err != nil {
		return change.Receipt{}, 0, err
	}
	return repository.commitPostgresServingReceipt(ctx, request.GrantRevision, prepared, session)
}

func (repository *Repository) commitPostgresServingReceipt(ctx context.Context, grantRevision int64,
	prepared PreparedPostgresServingReceipt, session []keyvalue.Condition,
) (change.Receipt, int64, error) {
	var zero change.Receipt
	defer keyvalue.ClearMutationValues(prepared.Change.Mutations)
	conditions, err := keyvalue.MergeExactGuards(prepared.Change.Conditions, session)
	if err != nil {
		return zero, 0, err
	}
	if len(prepared.Change.Mutations) == 0 {
		if err := repository.confirmGrantReplay(ctx, conditions, keyvalue.MaximumDirectPostgresRestoreOperationsPerArm); err != nil {
			return zero, 0, err
		}
		return prepared.Receipt, prepared.ReplayRevision, nil
	}
	store, ok := repository.store.(workqueue.DirectPostgresRestoreStore)
	if !ok {
		return zero, 0, errs.New(errs.KindInternal, "Direct PostgreSQL serving receipt storage is unavailable")
	}
	result, err := store.TransactDirectPostgresRestore(ctx, conditions, prepared.Change.Mutations)
	keyvalue.ClearValues(result.FailureReads)
	if err != nil {
		return zero, 0, err
	}
	if !result.Succeeded || result.Revision <= grantRevision {
		return zero, 0, conflict("PostgreSQL serving authority changed before its receipt committed")
	}
	return prepared.Receipt, result.Revision, nil
}
