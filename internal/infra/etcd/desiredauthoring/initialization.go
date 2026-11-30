package desiredauthoring

import (
	"context"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentfence"
	idempotencyrecord "github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	etcdstore "github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"time"
)

func Initialize(ctx context.Context, store Store, environmentID string,
	locator idempotencyrecord.IdempotencyLocator, intent idempotencyrecord.ProtectedIntentRecord, now time.Time,
) error {
	_, err := initialize(ctx, store, environmentID, locator, intent, now, nil)
	return err
}

// InitializeGuarded owns the transition from an absent desired head to the
// exact empty head selected by a generation-scoped writer.
func InitializeGuarded(ctx context.Context, store Store, environmentID string,
	locator idempotencyrecord.IdempotencyLocator, intent idempotencyrecord.ProtectedIntentRecord, now time.Time,
	guards []etcdstore.Condition,
) (int64, error) {
	if len(guards) == 0 {
		return 0, errs.New(errs.KindValidationFailed, "Environment initialization authority is required")
	}
	return initialize(ctx, store, environmentID, locator, intent, now, guards)
}

func initialize(ctx context.Context, store Store, environmentID string,
	locator idempotencyrecord.IdempotencyLocator, intent idempotencyrecord.ProtectedIntentRecord, now time.Time,
	guards []etcdstore.Condition,
) (int64, error) {
	head, found, err := blueprints.ReadCurrentDesiredInput(ctx, store, environmentID, 0)
	if err != nil {
		return 0, err
	}
	if found {
		if len(guards) > 0 {
			return 0, errs.New(errs.KindStateConflict, "Environment desired state already exists")
		}
		return head.Revision, nil
	}
	fence, err := environmentfence.LoadOrdinary(ctx, store, environmentID, head.ReadRevision)
	if err != nil {
		return 0, err
	}
	snapshot, err := loadSnapshot(ctx, store, environmentID)
	if err != nil {
		return 0, err
	}
	if snapshot.headRevision != 0 || snapshot.projection == nil {
		return 0, errs.New(errs.KindStateConflict, "Environment desired initialization changed; retry the action")
	}
	if len(guards) > 0 {
		guards, err = etcdstore.MergeExactGuards(
			guards,
			[]etcdstore.Condition{{Key: blueprints.EnvironmentBlueprintHeadKey(environmentID)}},
		)
		if err != nil {
			return 0, err
		}
	}
	publication, err := snapshot.stage(ctx, store,
		idempotencyrecord.IdempotencyMarker{Locator: locator, Intent: intent, CreatedAt: now}, guards...)
	if err != nil {
		return 0, err
	}
	defer etcdstore.ClearMutationValues(publication.Mutations)
	conditions, mutations, _, err := Bind(publication, fence.TransactionConditions(), nil,
		func(_ int64, _ []*etcdstore.KeyValue) error {
			return errs.New(errs.KindStateConflict, "Environment initialization changed")
		})
	if err != nil {
		return 0, err
	}
	result, err := metadataTransaction(ctx, store, guards, conditions, mutations)
	if err != nil {
		return 0, err
	}
	if !result.Succeeded {
		return 0, errs.New(errs.KindStateConflict, "Environment desired initialization changed; retry the action")
	}
	return result.Revision, nil
}
