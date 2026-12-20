package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	native "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func (owner *InstanceRestoreWork) preparePostgresReplicationEffectGrant(
	ctx context.Context,
	ref native.AttemptRef,
	revision int64,
	plan backingchange.Plan,
	sequence uint64,
	at time.Time,
) (native.PreparedInstanceGrant, error) {
	var zero native.PreparedInstanceGrant
	if sequence == 0 || sequence > 6 {
		return zero, invalidPostgresReplicationStandbyCheckpoint()
	}
	if sequence == 6 {
		grant, err := owner.changes.PreparePostgresReplicationVerifyServingGrant(ctx, ref, revision, at)
		return native.PreparedInstanceGrant{PreparedGrant: grant}, err
	}
	if sequence == 5 && plan.Mode == backingchange.Direct {
		grant, err := owner.changes.PreparePostgresReplicationDirectEndpointGrant(ctx, ref, revision, at)
		return native.PreparedInstanceGrant{PreparedGrant: grant}, err
	}
	_, guards, err := owner.changes.ReadPostgresReplicationRuntimeInput(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	grant, err := owner.changes.PrepareGrant(ctx, ref, revision, sequence, at)
	if err != nil {
		return zero, err
	}
	grant.Change.Conditions, err = keyvalue.MergeExactGuards(grant.Change.Conditions, guards)
	if err != nil {
		keyvalue.ClearMutationValues(grant.Change.Mutations)
		return zero, err
	}
	return native.PreparedInstanceGrant{PreparedGrant: grant}, nil
}
