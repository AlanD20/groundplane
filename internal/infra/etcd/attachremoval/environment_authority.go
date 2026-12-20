package attachremoval

import (
	"context"

	"github.com/AlanD20/groundplane/internal/infra/etcd/attachments"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentfence"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

// detachEnvironmentConditions joins the two Environment fences to a Detach
// transaction. Hierarchy-owned removal uses only the Backing fence here and
// supplies its own consumer hierarchy deletion authority.
func detachEnvironmentConditions(ctx context.Context, store Reader, attach attachments.Record,
	revision int64, conditions []keyvalue.Condition, includeConsumer bool,
) ([]keyvalue.Condition, error) {
	backing, err := environmentfence.LoadOrdinary(ctx, store, attach.BackingEnvironmentID, revision)
	if err != nil {
		return nil, err
	}
	conditions, err = keyvalue.MergeExactGuards(conditions, backing.TransactionConditions())
	if err != nil || !includeConsumer || attach.EnvironmentID == attach.BackingEnvironmentID {
		return conditions, err
	}
	consumer, err := environmentfence.LoadOrdinary(ctx, store, attach.EnvironmentID, revision)
	if err != nil {
		return nil, err
	}
	return keyvalue.MergeExactGuards(conditions, consumer.TransactionConditions())
}
