package etcd

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/infra/etcd/desiredauthoring"
	idempotencyrecord "github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	etcdstore "github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

// InitializeEnvironmentDesiredState durably initializes first Entry/Zone authoring without host work.
func (repository *HierarchyRepository) InitializeEnvironmentDesiredState(ctx context.Context, environmentID string,
	locator idempotencyrecord.IdempotencyLocator, intent idempotencyrecord.ProtectedIntentRecord, now time.Time,
) error {
	return desiredauthoring.Initialize(ctx, repository.store, environmentID, locator, intent, now)
}

func (repository *HierarchyRepository) InitializeEnvironmentDesiredStateGuarded(
	ctx context.Context,
	environmentID string,
	locator idempotencyrecord.IdempotencyLocator,
	intent idempotencyrecord.ProtectedIntentRecord,
	now time.Time,
	guards []etcdstore.Condition,
) (int64, error) {
	return desiredauthoring.InitializeGuarded(ctx, repository.store, environmentID, locator, intent, now, guards)
}
