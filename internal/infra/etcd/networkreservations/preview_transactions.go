package networkreservations

import (
	"context"
	"net/netip"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ipam"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// GuardOrdinaryEnvironmentPool protects creation and pool replacement against a
// concurrently claimed policy pool and forbids ordinary editing of live leases.
func (planner *Planner) GuardOrdinaryEnvironmentPool(
	ctx context.Context, environmentID, cidr string, revision int64,
) (keyvalue.Condition, error) {
	candidate, err := ipam.ParseIPv4Prefix(cidr)
	if ids.Validate(ids.KindEnvironment, environmentID) != nil || err != nil || candidate.String() != cidr {
		return keyvalue.Condition{}, errs.New(
			errs.KindValidationFailed,
			"ordinary Environment CIDR authority is invalid",
		)
	}
	read, err := planner.readPreviewPools(ctx, revision)
	if err != nil {
		return keyvalue.Condition{}, err
	}
	if _, leased := read.Record.Leases[environmentID]; leased {
		return keyvalue.Condition{}, errs.New(
			errs.KindStateConflict,
			"preview Environment CIDR is fixed until deletion",
		)
	}
	for _, pool := range read.Record.Pools {
		prefix, _ := pool.prefix() // Read validates every reservation.
		if prefix.Overlaps(candidate) {
			return keyvalue.Condition{}, errs.New(
				errs.KindStateConflict,
				"Environment CIDR overlaps a dedicated preview pool",
			)
		}
	}
	return previewPoolGuard(read.Revision), nil
}

// PreparePreviewPool must join the exact policy write in the same transaction.
// A live lease keeps its pool in place, including after native reservation cleanup.
func (planner *Planner) PreparePreviewPool(
	ctx context.Context, root netip.Prefix, pool PreviewPoolReservation, revision int64,
) (workqueue.Change, error) {
	if pool.Withdrawn {
		return workqueue.Change{}, errs.New(errs.KindValidationFailed, "reviewed preview pool must enable allocation")
	}
	candidate, err := pool.prefix()
	if err != nil {
		return workqueue.Change{}, err
	}
	if err := validatePreviewPoolRoot(root, candidate); err != nil {
		return workqueue.Change{}, err
	}
	environments, previews, err := planner.readAllocationPools(ctx, revision)
	if err != nil {
		return workqueue.Change{}, err
	}
	registry := previews.Record
	if previous, ok := registry.Pools[pool.ProjectID]; ok && previous.TenantID != pool.TenantID {
		return workqueue.Change{}, errs.New(errs.KindStateConflict, "preview pool belongs to another tenant")
	}
	for id, other := range registry.Pools {
		prefix, _ := other.prefix()
		if id != pool.ProjectID && prefix.Overlaps(candidate) {
			return workqueue.Change{}, errs.New(errs.KindStateConflict, "preview pool overlaps another preview pool")
		}
	}
	retained := 0
	for _, lease := range registry.Leases {
		if lease.ProjectID != pool.ProjectID {
			continue
		}
		if registry.Pools[pool.ProjectID].CIDR != pool.CIDR {
			return workqueue.Change{}, errs.New(errs.KindStateConflict, "preview pool cannot move while it has a lease")
		}
		retained++
	}
	if retained > pool.Quota {
		return workqueue.Change{}, errs.New(
			errs.KindStateConflict,
			"preview pool quota is below the retained lease count",
		)
	}
	for environmentID, cidr := range environments.Record.Reservations {
		lease, preview := registry.Leases[environmentID]
		if preview && lease.ProjectID == pool.ProjectID && lease.NetworkPool == cidr {
			continue
		}
		prefix, _ := ipam.ParseIPv4Prefix(cidr) // Read validates every reservation.
		if prefix.Overlaps(candidate) {
			return workqueue.Change{}, errs.New(
				errs.KindStateConflict,
				"preview pool overlaps an Environment reservation",
			)
		}
	}
	if environments.Record.overlapsPostgresReplication(candidate) {
		return workqueue.Change{}, errs.New(
			errs.KindStateConflict,
			"preview pool overlaps a PostgreSQL replication bridge reservation",
		)
	}
	registry.Pools[pool.ProjectID] = pool
	change, err := previewPoolWrite(previews.Revision, registry)
	if err != nil {
		return workqueue.Change{}, err
	}
	change.Conditions = append(
		change.Conditions,
		keyvalue.Condition{Key: EnvironmentPoolRegistryKey, ModRevision: environments.Revision},
	)
	return change, nil
}

func (planner *Planner) PreparePreviewPoolRemoval(
	ctx context.Context, tenantID, projectID string, revision int64,
) (workqueue.Change, error) {
	previews, err := planner.readPreviewPools(ctx, revision)
	if err != nil {
		return workqueue.Change{}, err
	}
	registry := previews.Record
	pool, found := registry.Pools[projectID]
	if !found || tenantID != pool.TenantID {
		return workqueue.Change{}, errs.New(errs.KindStateConflict, "preview pool owner does not match its policy")
	}
	for _, lease := range registry.Leases {
		if lease.ProjectID == projectID {
			return workqueue.Change{}, errs.New(errs.KindStateConflict, "preview pool still has an Environment lease")
		}
	}
	delete(registry.Pools, projectID)
	return previewPoolWrite(previews.Revision, registry)
}

// PreparePreviewPoolDisable releases an unleased pool or withdraws
// allocation while exact live cleanup still owns its addresses.
func (planner *Planner) PreparePreviewPoolDisable(
	ctx context.Context, tenantID, projectID, cidr string, revision int64,
) (workqueue.Change, error) {
	previews, err := planner.readPreviewPools(ctx, revision)
	if err != nil {
		return workqueue.Change{}, err
	}
	pool, found := previews.Record.Pools[projectID]
	if !found || pool.TenantID != tenantID || pool.CIDR != cidr {
		return workqueue.Change{}, errs.New(errs.KindStateConflict, "preview pool owner or CIDR changed")
	}
	for _, lease := range previews.Record.Leases {
		if lease.ProjectID == projectID {
			pool.Withdrawn = true
			previews.Record.Pools[projectID] = pool
			return previewPoolWrite(previews.Revision, previews.Record)
		}
	}
	delete(previews.Record.Pools, projectID)
	return previewPoolWrite(previews.Revision, previews.Record)
}

type PreviewEnvironmentAllocation struct {
	Environments keyvalue.Versioned[EnvironmentPoolRegistry]
	Lease        PreviewEnvironmentLease
	Authority    workqueue.Change
}

// PreparePreviewEnvironment allocates one child from the exact current policy
// pool. Its Authority belongs in native creation with the updated Environments
// reservation and the captured policy and generation guards.
func (planner *Planner) PreparePreviewEnvironment(
	ctx context.Context, root netip.Prefix, identity PreviewLeaseIdentity, policyCIDR string, revision int64,
) (PreviewEnvironmentAllocation, error) {
	if !identity.valid() || !ValidPreviewPoolCIDR(policyCIDR) {
		return PreviewEnvironmentAllocation{}, errs.New(
			errs.KindValidationFailed,
			"preview Environment CIDR authority is invalid",
		)
	}
	environments, previews, err := planner.readAllocationPools(ctx, revision)
	if err != nil {
		return PreviewEnvironmentAllocation{}, err
	}
	registry := previews.Record
	pool := registry.Pools[identity.ProjectID]
	if pool.Withdrawn || pool.TenantID != identity.TenantID || pool.CIDR != policyCIDR {
		return PreviewEnvironmentAllocation{}, errs.New(
			errs.KindStateConflict,
			"preview policy CIDR reservation changed",
		)
	}
	parent, _ := pool.prefix()
	if err := validatePreviewPoolRoot(root, parent); err != nil {
		return PreviewEnvironmentAllocation{}, err
	}
	if environments.Record.overlapsPostgresReplication(parent) {
		return PreviewEnvironmentAllocation{}, corruptPreviewPools()
	}
	reserved := make([]netip.Prefix, 0, pool.Quota)
	for _, lease := range registry.Leases {
		if lease.EnvironmentID == identity.EnvironmentID || lease.previewGeneration() == identity.previewGeneration() {
			return PreviewEnvironmentAllocation{}, errs.New(
				errs.KindStateConflict,
				"preview generation already holds a CIDR lease",
			)
		}
		if lease.ProjectID == identity.ProjectID {
			prefix, _ := ipam.ParseIPv4Prefix(lease.NetworkPool)
			reserved = append(reserved, prefix)
		}
	}
	if len(reserved) >= pool.Quota || environments.Record.Reservations[identity.EnvironmentID] != "" {
		return PreviewEnvironmentAllocation{}, errs.New(
			errs.KindStateConflict,
			"preview Environment quota or identity is already reserved",
		)
	}
	for environmentID, cidr := range environments.Record.Reservations {
		prefix, _ := ipam.ParseIPv4Prefix(cidr)
		if parent.Overlaps(prefix) && registry.Leases[environmentID].NetworkPool != cidr {
			return PreviewEnvironmentAllocation{}, corruptPreviewPools()
		}
	}
	child, err := ipam.FirstAvailableChild(parent, previewChildBits, reserved)
	if err != nil {
		return PreviewEnvironmentAllocation{}, err
	}
	next, cidr, err := environments.Record.Reserve(root, identity.EnvironmentID, child.String())
	if err != nil {
		return PreviewEnvironmentAllocation{}, err
	}
	lease := PreviewEnvironmentLease{PreviewLeaseIdentity: identity, NetworkPool: cidr}
	registry.Leases[identity.EnvironmentID] = lease
	change, err := previewPoolWrite(previews.Revision, registry)
	if err != nil {
		return PreviewEnvironmentAllocation{}, err
	}
	environments.Record = next
	return PreviewEnvironmentAllocation{Environments: environments, Lease: lease, Authority: change}, nil
}

func validatePreviewPoolRoot(root, child netip.Prefix) error {
	if !root.IsValid() || !root.Addr().Is4() || root != root.Masked() {
		return errs.New(errs.KindValidationFailed, "Environment pool root must be a canonical IPv4 CIDR")
	}
	return ipam.ValidateChild(root, child, nil)
}

func previewPoolGuard(revision int64) keyvalue.Condition {
	return keyvalue.Condition{Key: previewPoolRegistryKey, ModRevision: revision}
}

func previewPoolWrite(revision int64, registry previewPoolRegistry) (workqueue.Change, error) {
	change := workqueue.Change{Conditions: []keyvalue.Condition{previewPoolGuard(revision)}}
	mutation := keyvalue.Mutation{Key: previewPoolRegistryKey, Type: keyvalue.MutationDelete}
	if len(registry.Pools) != 0 || len(registry.Leases) != 0 {
		value, err := recordcodec.Encode(previewPoolRegistryKind, registry)
		if err != nil {
			return workqueue.Change{}, err
		}
		mutation.Type, mutation.Value = keyvalue.MutationPut, value
	}
	change.Mutations = []keyvalue.Mutation{mutation}
	return change, nil
}
