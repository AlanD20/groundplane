package etcd

import (
	"context"
	"net/netip"

	componentrecord "github.com/AlanD20/groundplane/internal/infra/etcd/components"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprovision"
	hierarchyrecord "github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/networkreservations"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func (repository *HierarchyRepository) PreparePreviewEnvironmentAllocation(
	ctx context.Context, root netip.Prefix, lease networkreservations.PreviewLeaseIdentity, pool string, revision int64,
) (networkreservations.PreviewEnvironmentAllocation, error) {
	return networkreservations.NewPlanner(repository.store).PreparePreviewEnvironment(ctx, root, lease, pool, revision)
}

func (repository *HierarchyRepository) PreparePreviewEnvironmentCreation(
	ctx context.Context, volumeRoot string, project keyvalue.Versioned[hierarchyrecord.ProjectRecord],
	allocation networkreservations.PreviewEnvironmentAllocation, record hierarchyrecord.EnvironmentRecord,
	components []componentrecord.Record, input environmentprovision.Input, guards []keyvalue.Condition,
) (workqueue.Change, error) {
	lease := allocation.Lease
	matchesEnvironment := lease.EnvironmentID == record.ID && lease.NetworkPool == record.NetworkPool
	if !matchesEnvironment || lease.CreateTaskID != record.CreateTaskID ||
		lease.ProjectID != project.Record.ID ||
		lease.TenantID != project.Record.TenantID ||
		len(guards) == 0 {
		return workqueue.Change{}, errs.New(
			errs.KindValidationFailed,
			"preview Environment creation lost its allocation authority",
		)
	}
	poolAuthority := allocation.Authority
	poolAuthority.Conditions = append(append([]keyvalue.Condition(nil), poolAuthority.Conditions...), guards...)
	return repository.prepareEnvironmentCreation(
		ctx, volumeRoot, project, allocation.Environments, record, components, input, poolAuthority,
	)
}

func (repository *HierarchyRepository) ReadPreviewEnvironmentOwnership(
	ctx context.Context, environmentID, previewID string, generation uint64, dedicatedPool string,
) ([]keyvalue.Condition, error) {
	return networkreservations.NewPlanner(repository.store).
		ReadPreviewEnvironmentOwnership(ctx, environmentID, previewID, generation, dedicatedPool)
}
