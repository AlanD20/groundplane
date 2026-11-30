package etcd

import (
	"context"

	"github.com/AlanD20/groundplane/internal/infra/etcd/hostbindings"
	"github.com/AlanD20/groundplane/internal/infra/etcd/imageoperations"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

// ReadGroupReleaseFetch supplies the durable image-effect record at the same
// revision as the Group planner and its Fetch Task reads.
func (ledger *ReleaseLedger) ReadGroupReleaseFetch(ctx context.Context, id string,
	revision int64,
) (keyvalue.Versioned[imageoperations.Record], error) {
	operations, err := imageoperations.NewRepository(ledger.store)
	if err != nil {
		return keyvalue.Versioned[imageoperations.Record]{}, err
	}
	return operations.LoadAt(ctx, id, revision)
}

func (ledger *ReleaseLedger) ReadGroupReleaseHost(ctx context.Context, revision int64) (hostbindings.Snapshot, error) {
	return hostbindings.ReadLocal(ctx, ledger.store, revision)
}
