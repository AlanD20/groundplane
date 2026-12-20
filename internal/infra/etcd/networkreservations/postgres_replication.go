package networkreservations

import (
	"context"
	"net/netip"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ipam"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const postgresReplicationBridgeBits = 29

var privateIPv4Blocks = [...]netip.Prefix{
	netip.MustParsePrefix("10.0.0.0/8"),
	netip.MustParsePrefix("172.16.0.0/12"),
	netip.MustParsePrefix("192.168.0.0/16"),
}

type PostgresReplicationReservation struct {
	WorkID string `json:"work_id"`
	CIDR   string `json:"cidr"`
}

func (reservation PostgresReplicationReservation) prefix(networkID string) (netip.Prefix, bool) {
	prefix, err := ipam.ParseIPv4Prefix(reservation.CIDR)
	return prefix, err == nil && prefix.String() == reservation.CIDR &&
		prefix.Bits() == postgresReplicationBridgeBits &&
		privateManagedPostgresPrefix(prefix) &&
		ids.Validate(ids.KindWorkItem, reservation.WorkID) == nil &&
		ids.Validate(ids.KindNetwork, networkID) == nil
}

func (registry EnvironmentPoolRegistry) overlapsPostgresReplication(candidate netip.Prefix) bool {
	for networkID, reservation := range registry.PostgresReplication {
		prefix, valid := reservation.prefix(networkID)
		if !valid || prefix.Overlaps(candidate) {
			return true
		}
	}
	return false
}

type PostgresReplicationBridgeSelection struct {
	Topology     backingchange.PostgresReplicationBridgeTopology
	Conditions   []keyvalue.Condition
	ReadRevision int64
}

// ReviewPostgresReplicationBridge reads both allocation registries at one
// revision and selects a private bridge without reserving it.
func (planner *Planner) ReviewPostgresReplicationBridge(
	ctx context.Context,
	root netip.Prefix,
	networkID string,
	revision int64,
) (
	PostgresReplicationBridgeSelection, error,
) {
	selection, _, err := planner.selectPostgresReplicationBridge(ctx, root, networkID, revision)
	return selection, err
}

// PreparePostgresReplicationBridgeReservation recomputes the exact reviewed
// topology and prepares its ownership CAS. Join this change to the original
// Work publication to keep losing or repeated Apply requests inert.
func (planner *Planner) PreparePostgresReplicationBridgeReservation(ctx context.Context, root netip.Prefix,
	workID string, approved backingchange.PostgresReplicationBridgeTopology, revision int64,
) (workqueue.Change, error) {
	var zero workqueue.Change
	if ids.Validate(ids.KindWorkItem, workID) != nil || approved.Validate() != nil {
		return zero, invalidPostgresReplicationReservation()
	}
	selected, registry, err := planner.selectPostgresReplicationBridge(ctx, root, approved.Network, revision)
	if err != nil {
		return zero, err
	}
	if selected.Topology != approved {
		return zero, errs.New(
			errs.KindStateConflict,
			"reviewed PostgreSQL replication bridge is no longer the next available reservation",
		)
	}
	for _, reservation := range registry.PostgresReplication {
		if reservation.WorkID == workID {
			return zero, errs.New(
				errs.KindStateConflict,
				"PostgreSQL replication Work already owns a bridge reservation",
			)
		}
	}
	if registry.PostgresReplication == nil {
		registry.PostgresReplication = make(map[string]PostgresReplicationReservation)
	}
	registry.PostgresReplication[approved.Network] = PostgresReplicationReservation{
		WorkID: workID,
		CIDR:   approved.Subnet.String(),
	}
	return postgresReplicationRegistryWrite(registry, selected.Conditions)
}

// PreparePostgresReplicationBridgeRelease supplies the exact owner compare
// and leaves the commit to its terminal owner. The caller must co-commit
// authoritative proof that the bridge was never created or is now absent.
func (planner *Planner) PreparePostgresReplicationBridgeRelease(ctx context.Context, workID string,
	approved backingchange.PostgresReplicationBridgeTopology, revision int64,
) (workqueue.Change, error) {
	var zero workqueue.Change
	if planner == nil || planner.store == nil || revision <= 0 || ids.Validate(ids.KindWorkItem, workID) != nil ||
		approved.Validate() != nil ||
		approved.Subnet.Bits() != postgresReplicationBridgeBits ||
		postgresReplicationTopology(approved.Network, approved.Subnet) != approved {
		return zero, invalidPostgresReplicationReservation()
	}
	read, err := planner.readPoolValues(ctx, revision, EnvironmentPoolRegistryKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(read.Values)
	current, err := decodeEnvironmentPools(read.Values[0], read.ReadRevision)
	if err != nil {
		return zero, err
	}
	registry := current.Record
	if registry.PostgresReplication[approved.Network] != (PostgresReplicationReservation{WorkID: workID, CIDR: approved.Subnet.String()}) {
		return zero, errs.New(
			errs.KindStateConflict,
			"PostgreSQL replication bridge reservation no longer belongs to the reviewed Work",
		)
	}
	delete(registry.PostgresReplication, approved.Network)
	return postgresReplicationRegistryWrite(registry, []keyvalue.Condition{{
		Key: EnvironmentPoolRegistryKey, ModRevision: current.Revision,
	}})
}

func (planner *Planner) selectPostgresReplicationBridge(
	ctx context.Context,
	root netip.Prefix,
	networkID string,
	revision int64,
) (
	PostgresReplicationBridgeSelection, EnvironmentPoolRegistry, error,
) {
	var zero PostgresReplicationBridgeSelection
	if planner == nil || planner.store == nil || revision <= 0 || !root.IsValid() || !root.Addr().Is4() ||
		root != root.Masked() ||
		ids.Validate(ids.KindNetwork, networkID) != nil {
		return zero, EnvironmentPoolRegistry{}, invalidPostgresReplicationReservation()
	}
	environments, previews, err := planner.readAllocationPools(ctx, revision)
	if err != nil {
		return zero, EnvironmentPoolRegistry{}, err
	}
	if _, exists := environments.Record.PostgresReplication[networkID]; exists {
		return zero, EnvironmentPoolRegistry{}, errs.New(
			errs.KindStateConflict,
			"PostgreSQL replication network already has a reservation",
		)
	}
	occupied, err := environments.Record.prefixes("")
	if err != nil {
		return zero, EnvironmentPoolRegistry{}, err
	}
	for _, pool := range previews.Record.Pools {
		prefix, _ := pool.prefix() // The fixed-revision registry read validated each pool.
		occupied = append(occupied, prefix)
	}
	subnet, err := firstPrivatePostgresReplicationSubnet(root, occupied)
	if err != nil {
		return zero, EnvironmentPoolRegistry{}, err
	}
	topology := postgresReplicationTopology(networkID, subnet)
	if err := topology.Validate(); err != nil {
		return zero, EnvironmentPoolRegistry{}, err
	}
	return PostgresReplicationBridgeSelection{Topology: topology, ReadRevision: environments.ReadRevision,
		Conditions: []keyvalue.Condition{
			{Key: EnvironmentPoolRegistryKey, ModRevision: environments.Revision}, previewPoolGuard(previews.Revision),
		}}, environments.Record, nil
}

func firstPrivatePostgresReplicationSubnet(root netip.Prefix, occupied []netip.Prefix) (netip.Prefix, error) {
	for _, block := range privateIPv4Blocks {
		if !block.Overlaps(root) {
			continue
		}
		parent := block
		if root.Bits() >= block.Bits() {
			parent = root
		}
		if parent.Bits() > postgresReplicationBridgeBits {
			continue
		}
		reserved := make([]netip.Prefix, 0, len(occupied))
		for _, prefix := range occupied {
			if parent.Overlaps(prefix) {
				if prefix.Bits() <= parent.Bits() {
					reserved = append(reserved, parent)
					break
				}
				reserved = append(reserved, prefix)
			}
		}
		subnet, err := ipam.FirstAvailableChild(parent, postgresReplicationBridgeBits, reserved)
		if err == nil {
			return subnet, nil
		}
		if kind, _ := errs.KindOf(err); kind != errs.KindStateConflict {
			return netip.Prefix{}, err
		}
	}
	return netip.Prefix{}, errs.New(
		errs.KindStateConflict,
		"Environment pool has no free private /29 for the PostgreSQL replication bridge",
	)
}

func postgresReplicationTopology(
	networkID string,
	subnet netip.Prefix,
) backingchange.PostgresReplicationBridgeTopology {
	gateway := subnet.Addr().Next()
	return backingchange.PostgresReplicationBridgeTopology{
		Network: networkID, Subnet: subnet, Gateway: gateway, SourceAddress: gateway.Next(), StandbyAddress: gateway.Next().Next(),
	}
}

func postgresReplicationRegistryWrite(
	registry EnvironmentPoolRegistry,
	conditions []keyvalue.Condition,
) (workqueue.Change, error) {
	if err := ValidateEnvironmentPoolRegistry(registry); err != nil {
		return workqueue.Change{}, err
	}
	value, err := recordcodec.Encode("environment_pool_registry", registry)
	if err != nil {
		return workqueue.Change{}, err
	}
	return workqueue.Change{Conditions: conditions, Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: EnvironmentPoolRegistryKey, Value: value,
	}}}, nil
}

func invalidPostgresReplicationReservation() error {
	return errs.New(
		errs.KindValidationFailed,
		"PostgreSQL replication bridge reservation requires its exact Work, network and fixed allocation snapshot",
	)
}
