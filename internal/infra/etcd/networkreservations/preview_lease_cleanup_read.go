package networkreservations

import (
	"context"

	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

// ReadPreviewLeaseForCleanup checks generation-owned allocation independently
// of the mutable Environment root, which native deletion removes first.
func (planner *Planner) ReadPreviewLeaseForCleanup(ctx context.Context, identity PreviewLeaseIdentity,
	dedicatedPool string, revision int64,
) (PreviewEnvironmentLease, keyvalue.Condition, bool, error) {
	if !identity.valid() || !ValidPreviewPoolCIDR(dedicatedPool) {
		return PreviewEnvironmentLease{}, keyvalue.Condition{}, false, previewEnvironmentOwnershipChanged()
	}
	read, err := planner.readPreviewPools(ctx, revision)
	if err != nil {
		return PreviewEnvironmentLease{}, keyvalue.Condition{}, false, err
	}
	guard := previewPoolGuard(read.Revision)
	lease, found := read.Record.Leases[identity.EnvironmentID]
	if !found {
		for _, other := range read.Record.Leases {
			if other.previewGeneration() == identity.previewGeneration() {
				return PreviewEnvironmentLease{}, keyvalue.Condition{}, false, previewEnvironmentOwnershipChanged()
			}
		}
		return PreviewEnvironmentLease{}, guard, false, nil
	}
	if lease.PreviewLeaseIdentity != identity || read.Record.Pools[identity.ProjectID].CIDR != dedicatedPool {
		return PreviewEnvironmentLease{}, keyvalue.Condition{}, false, previewEnvironmentOwnershipChanged()
	}
	return lease, guard, true, nil
}
