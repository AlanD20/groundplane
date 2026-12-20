package networkreservations

import (
	"context"
	"net/netip"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ipam"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/zones"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// PrepareManagedPostgresAdoptionUpstream allocates the least free private /29
// in this ready Environment at the reviewed revision. The caller must commit
// the returned change with the durable adoption plan and native Work claim.
func (planner *Planner) PrepareManagedPostgresAdoptionUpstream(ctx context.Context,
	environment hierarchy.EnvironmentRecord, consumer zones.Record, upstreamID string, revision int64,
) (ManagedPostgresNetworkPreparation, error) {
	var zero ManagedPostgresNetworkPreparation
	if planner == nil || planner.store == nil || keyvalue.ValidateContext(ctx) != nil || revision <= 0 ||
		hierarchy.ValidateEnvironment(
			environment,
		) != nil || environment.ProvisioningState != hierarchy.EnvironmentProvisioningReady ||
		environment.DeletionTaskID != "" || zones.ValidateRecord(consumer) != nil || consumer.EnvironmentID != environment.ID ||
		consumer.Desired.OwnerKind != core.ZoneOwnerBackingProject || consumer.Desired.OwnerID != environment.ProjectID ||
		consumer.Desired.AllowGPDNS || ids.Validate(ids.KindNetwork, upstreamID) != nil || upstreamID == consumer.Desired.ID {
		return zero, invalidManagedPostgresNetworkPlacement()
	}
	parent, err := ipam.ParseIPv4Prefix(environment.NetworkPool)
	if err != nil || !privateManagedPostgresPrefix(parent) || parent.String() != environment.NetworkPool {
		return zero, invalidManagedPostgresNetworkPlacement()
	}
	current, err := planner.getEnvironmentBlueprintZoneRegistryAtRevision(ctx, environment.ID, revision)
	if err != nil {
		return zero, err
	}
	if current.Revision <= 0 || current.Revision > revision ||
		current.Record.Reservations[consumer.Desired.ID] != consumer.Desired.Subnet {
		return zero, errs.New(
			errs.KindStateConflict,
			"Managed PostgreSQL adoption requires the reviewed consumer Zone reservation",
		)
	}
	if _, exists := current.Record.Reservations[upstreamID]; exists {
		return zero, errs.New(
			errs.KindStateConflict,
			"Managed PostgreSQL adoption upstream Zone already has a reservation",
		)
	}
	reserved, err := current.Record.Prefixes()
	if err != nil {
		return zero, err
	}
	prefix, err := ipam.FirstAvailableChild(parent, managedPostgresUpstreamBits, reserved)
	if err != nil {
		return zero, errs.New(
			errs.KindStateConflict,
			"Managed PostgreSQL adoption requires an unused private /29 in the Environment pool",
		)
	}
	upstream, err := zones.NewRecord(environment.ID, core.Zone{
		ID: upstreamID, Name: "gp-db-upstream-" + strings.ToLower(upstreamID), Subnet: prefix.String(),
		Internal: true, OwnerKind: core.ZoneOwnerBackingProject, OwnerID: environment.ProjectID,
	})
	if err != nil || upstream.Desired.Name == consumer.Desired.Name {
		return zero, invalidManagedPostgresNetworkPlacement()
	}
	next, err := current.Record.Reserve(environment, upstream)
	if err != nil {
		return zero, err
	}
	value, err := recordcodec.Encode("zone_pool_registry", next)
	if err != nil {
		return zero, err
	}
	primary := prefix.Addr().Next().Next()
	proxy := primary.Next()
	key := ZonePoolRegistryKey(environment.ID)
	return ManagedPostgresNetworkPreparation{
		Networks: ManagedPostgresNetworks{
			Consumer:  consumer,
			Upstream:  upstream,
			PrimaryIP: primary,
			ProxyIP:   proxy,
			SpareIP:   proxy.Next(),
		},
		Change: workqueue.Change{Conditions: []keyvalue.Condition{{Key: key, ModRevision: current.Revision}},
			Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: value}}},
	}, nil
}

// VerifyManagedPostgresAdoptionUpstream reopens both allocations from the Zone
// index written at the adoption Work claim's original publication revision.
func (planner *Planner) VerifyManagedPostgresAdoptionUpstream(
	ctx context.Context,
	environmentID, consumerID, upstreamID string,
	consumer, upstream netip.Prefix,
	readRevision, publicationRevision int64,
) error {
	if planner == nil || planner.store == nil || keyvalue.ValidateContext(ctx) != nil || publicationRevision <= 0 ||
		readRevision < publicationRevision ||
		ids.Validate(ids.KindEnvironment, environmentID) != nil || ids.Validate(ids.KindNetwork, consumerID) != nil ||
		ids.Validate(ids.KindNetwork, upstreamID) != nil || consumerID == upstreamID ||
		!privateManagedPostgresPrefix(
			consumer,
		) || !privateManagedPostgresPrefix(upstream) || consumer.Overlaps(upstream) ||
		upstream.Bits() != managedPostgresUpstreamBits {
		return invalidManagedPostgresNetworkPlacement()
	}
	row, err := planner.getEnvironmentBlueprintZoneRegistryAtRevision(ctx, environmentID, readRevision)
	if err != nil {
		return err
	}
	if row.Revision != publicationRevision || row.Record.Reservations[consumerID] != consumer.String() ||
		row.Record.Reservations[upstreamID] != upstream.String() {
		return errs.New(
			errs.KindStateConflict,
			"Managed PostgreSQL adoption plan and its private Zone reservation were not co-published",
		)
	}
	return nil
}

// PrepareManagedPostgresAdoptionUpstreamRelease releases the exact subnet
// reserved by the failed adoption. The caller must prove that the private
// Docker network was never admitted or is now verified absent.
func (planner *Planner) PrepareManagedPostgresAdoptionUpstreamRelease(ctx context.Context, projectID, environmentID,
	consumerID, upstreamID string, consumer, upstream netip.Prefix, readRevision, publicationRevision int64,
) (workqueue.Change, error) {
	if err := planner.VerifyManagedPostgresAdoptionUpstream(ctx, environmentID, consumerID, upstreamID, consumer,
		upstream, readRevision, publicationRevision); err != nil {
		return workqueue.Change{}, err
	}
	current, err := planner.getEnvironmentBlueprintZoneRegistryAtRevision(ctx, environmentID, readRevision)
	if err != nil {
		return workqueue.Change{}, err
	}
	zone, err := zones.NewRecord(
		environmentID,
		core.Zone{ID: upstreamID, Name: "gp-db-upstream-" + strings.ToLower(upstreamID),
			Subnet: upstream.String(), Internal: true, OwnerKind: core.ZoneOwnerBackingProject, OwnerID: projectID},
	)
	if err != nil {
		return workqueue.Change{}, err
	}
	next, err := current.Record.Release(zone)
	if err != nil {
		return workqueue.Change{}, err
	}
	value, err := recordcodec.Encode("zone_pool_registry", next)
	if err != nil {
		return workqueue.Change{}, err
	}
	key := ZonePoolRegistryKey(environmentID)
	return workqueue.Change{Conditions: []keyvalue.Condition{{Key: key, ModRevision: current.Revision}},
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: value}}}, nil
}
