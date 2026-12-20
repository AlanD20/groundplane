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

// A /29 provides separate primary, proxy and spare addresses after reserving
// the network, Docker gateway and broadcast. The bridge has no other users.
const managedPostgresUpstreamBits = 29

type ManagedPostgresNetworks struct {
	Consumer  zones.Record
	Upstream  zones.Record
	PrimaryIP netip.Addr
	ProxyIP   netip.Addr
	SpareIP   netip.Addr
}

type ManagedPostgresNetworkPreparation struct {
	Networks ManagedPostgresNetworks
	Change   workqueue.Change
}

// PrepareManagedPostgresNetworks reserves both subnets in the ordinary
// hierarchy registries. It performs no writes. The publication owner must
// join these comparisons and registry mutations to fresh Backing creation in
// one transaction so a failed admission leaves no reservation behind.
func (planner *Planner) PrepareManagedPostgresNetworks(ctx context.Context, root netip.Prefix,
	environment hierarchy.EnvironmentRecord, consumer zones.Record, upstreamID string, revision int64,
) (ManagedPostgresNetworkPreparation, error) {
	var zero ManagedPostgresNetworkPreparation
	if planner == nil || planner.store == nil || !root.IsValid() || root != root.Masked() || !root.Addr().Is4() ||
		revision <= 0 ||
		hierarchy.ValidateEnvironment(environment) != nil ||
		environment.ProvisioningState != hierarchy.EnvironmentProvisioningProvisioning ||
		environment.DeletionTaskID != "" ||
		zones.ValidateRecord(consumer) != nil ||
		consumer.EnvironmentID != environment.ID ||
		consumer.Desired.OwnerKind != core.ZoneOwnerBackingProject ||
		consumer.Desired.OwnerID != environment.ProjectID ||
		consumer.Desired.AllowGPDNS ||
		ids.Validate(ids.KindNetwork, upstreamID) != nil ||
		upstreamID == consumer.Desired.ID {
		return zero, invalidManagedPostgresNetworkPlacement()
	}
	parent, err := ipam.ParseIPv4Prefix(environment.NetworkPool)
	if err != nil {
		return zero, err
	}
	consumerPrefix, err := ipam.ParseIPv4Prefix(consumer.Desired.Subnet)
	if err != nil {
		return zero, err
	}
	if !privateManagedPostgresPrefix(parent) || !privateManagedPostgresPrefix(consumerPrefix) ||
		ipam.ValidateBridgeSubnet(consumerPrefix) != nil || ipam.ValidateChild(parent, consumerPrefix, nil) != nil {
		return zero, invalidManagedPostgresNetworkPlacement()
	}
	upstreamPrefix, err := ipam.FirstAvailableChild(parent, managedPostgresUpstreamBits, []netip.Prefix{consumerPrefix})
	if err != nil {
		return zero, errs.New(
			errs.KindStateConflict,
			"Managed PostgreSQL requires a free private /29 next to its consumer subnet in the Environment pool",
		)
	}
	upstream, err := zones.NewRecord(environment.ID, core.Zone{
		ID: upstreamID, Name: "gp-db-upstream-" + strings.ToLower(upstreamID), Subnet: upstreamPrefix.String(),
		Internal: true, OwnerKind: core.ZoneOwnerBackingProject, OwnerID: environment.ProjectID,
	})
	if err != nil {
		return zero, err
	}
	if upstream.Desired.Name == consumer.Desired.Name {
		return zero, invalidManagedPostgresNetworkPlacement()
	}
	registry, err := planner.readPoolValues(ctx, revision, EnvironmentPoolRegistryKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(registry.Values)
	pools, err := decodeEnvironmentPools(registry.Values[0], registry.ReadRevision)
	if err != nil {
		return zero, err
	}
	if _, exists := pools.Record.Reservations[environment.ID]; exists {
		return zero, errs.New(
			errs.KindStateConflict,
			"Managed PostgreSQL placement already has an Environment pool reservation",
		)
	}
	previewGuard, err := planner.GuardOrdinaryEnvironmentPool(ctx, environment.ID, environment.NetworkPool, revision)
	if err != nil {
		return zero, err
	}
	next, _, err := pools.Record.Reserve(root, environment.ID, environment.NetworkPool)
	if err != nil {
		return zero, err
	}
	zoneReservations, err := planner.PrepareZonePoolAtRevision(
		ctx,
		environment,
		[]zones.Record{consumer, upstream},
		revision,
	)
	if err != nil {
		return zero, err
	}
	if zoneReservations.CurrentRevision() != 0 {
		return zero, errs.New(
			errs.KindStateConflict,
			"Managed PostgreSQL placement requires a fresh Environment Zone index",
		)
	}
	poolValue, err := recordcodec.Encode("environment_pool_registry", next)
	if err != nil {
		return zero, err
	}
	primary := upstreamPrefix.Addr().Next().Next()
	proxy := primary.Next()
	spare := proxy.Next()
	for _, address := range []netip.Addr{primary, proxy, spare} {
		if !address.IsPrivate() || ipam.ValidateUsableIPv4(upstreamPrefix, address) != nil {
			return zero, invalidManagedPostgresNetworkPlacement()
		}
	}
	zoneKey := ZonePoolRegistryKey(environment.ID)
	return ManagedPostgresNetworkPreparation{
		Networks: ManagedPostgresNetworks{
			Consumer: consumer, Upstream: upstream, PrimaryIP: primary, ProxyIP: proxy, SpareIP: spare,
		},
		Change: workqueue.Change{
			Conditions: []keyvalue.Condition{{Key: EnvironmentPoolRegistryKey, ModRevision: pools.Revision},
				previewGuard, {Key: zoneKey}},
			Mutations: []keyvalue.Mutation{
				{Type: keyvalue.MutationPut, Key: EnvironmentPoolRegistryKey, Value: poolValue},
				{Type: keyvalue.MutationPut, Key: zoneKey, Value: zoneReservations.Value()},
			},
		},
	}, nil
}

func privateManagedPostgresPrefix(prefix netip.Prefix) bool {
	if !prefix.IsValid() || prefix != prefix.Masked() || !prefix.Addr().Is4() {
		return false
	}
	for _, block := range privateIPv4Blocks {
		if block.Contains(prefix.Addr()) && prefix.Bits() >= block.Bits() {
			return true
		}
	}
	return false
}

func invalidManagedPostgresNetworkPlacement() error {
	return errs.New(
		errs.KindValidationFailed,
		"Managed PostgreSQL placement requires fresh private Backing Project networks",
	)
}
