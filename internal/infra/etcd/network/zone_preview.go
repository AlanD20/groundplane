package network

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func (repository *Repository) InitializeEnvironmentDesiredStateGuarded(
	ctx context.Context,
	environmentID string,
	locator idempotency.IdempotencyLocator,
	intent idempotency.ProtectedIntentRecord,
	now time.Time,
	guards []keyvalue.Condition,
) (int64, error) {
	return repository.hierarchy.InitializeEnvironmentDesiredStateGuarded(
		ctx,
		environmentID,
		locator,
		intent,
		now,
		guards,
	)
}
