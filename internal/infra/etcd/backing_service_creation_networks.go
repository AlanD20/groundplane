package etcd

import (
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/infra/etcd/deletions"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hostbindings"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/networkreservations"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func (repository *HierarchyRepository) prepareBackingCreationNetworks(
	ctx context.Context,
	creation BackingServiceCreation,
	host hostbindings.Binding,
) (workqueue.Change, error) {
	zoneKey := networkreservations.ZonePoolRegistryKey(creation.Environment.ID)
	if placement := creation.ManagedPlacement; placement != nil {
		if placement.Images.Host != host {
			return workqueue.Change{}, errs.New(
				errs.KindStateConflict,
				"Managed PostgreSQL selected host changed before creation",
			)
		}
		return workqueue.Change{
			Conditions: append(
				slices.Clone(placement.Change.Conditions),
				keyvalue.Condition{Key: deletions.TombstoneKey("zone", placement.Networks.Upstream.Desired.ID)},
			),
			Mutations: keyvalue.CloneMutations(placement.Change.Mutations),
		}, nil
	}
	previewGuard, err := networkreservations.NewPlanner(repository.store).GuardOrdinaryEnvironmentPool(
		ctx, creation.Environment.ID, creation.Environment.NetworkPool, creation.PoolRegistry.ReadRevision)
	if err != nil {
		return workqueue.Change{}, err
	}
	poolRegistry, err := recordcodec.Encode("environment_pool_registry", creation.PoolRegistry.Record)
	if err != nil {
		return workqueue.Change{}, err
	}
	zoneRegistry, err := recordcodec.Encode("zone_pool_registry", networkreservations.ZonePoolRegistry{
		Reservations: map[string]string{creation.Zone.Desired.ID: creation.Zone.Desired.Subnet},
	})
	if err != nil {
		clear(poolRegistry)
		return workqueue.Change{}, err
	}
	return workqueue.Change{
		Conditions: []keyvalue.Condition{
			{Key: networkreservations.EnvironmentPoolRegistryKey, ModRevision: creation.PoolRegistry.Revision},
			previewGuard,
			{Key: zoneKey},
		},
		Mutations: []keyvalue.Mutation{
			{Type: keyvalue.MutationPut, Key: networkreservations.EnvironmentPoolRegistryKey, Value: poolRegistry},
			{Type: keyvalue.MutationPut, Key: zoneKey, Value: zoneRegistry},
		},
	}, nil
}

func validateManagedBackingCreationNetworks(creation BackingServiceCreation) error {
	placement := creation.ManagedPlacement
	poolKey, zoneKey := networkreservations.EnvironmentPoolRegistryKey, networkreservations.ZonePoolRegistryKey(
		creation.Environment.ID,
	)
	if placement == nil || placement.Environment != creation.Environment ||
		placement.Networks.Consumer != creation.Zone ||
		placement.Networks.Upstream.EnvironmentID != creation.Environment.ID ||
		placement.Images.Host.HostID != placement.Placement.HostID ||
		placement.Images.PostgresReference != creation.Service.Desired.Image ||
		!placement.Networks.Upstream.Desired.Internal ||
		placement.Networks.Upstream.Desired.OwnerKind != creation.Zone.Desired.OwnerKind ||
		placement.Networks.Upstream.Desired.OwnerID != creation.Project.ID ||
		len(placement.Change.Mutations) != 2 ||
		!slices.Contains(placement.Change.Conditions, keyvalue.Condition{Key: zoneKey}) {
		return invalidManagedBackingCreation()
	}
	if !slices.ContainsFunc(placement.Change.Conditions, func(guard keyvalue.Condition) bool {
		return guard.Key == poolKey && !guard.Prefix && guard.ModRevision >= 0 &&
			guard.ModRevision <= placement.ReadRevision
	}) {
		return invalidManagedBackingCreation()
	}
	var poolSeen, zoneSeen bool
	for _, mutation := range placement.Change.Mutations {
		if mutation.Type != keyvalue.MutationPut || mutation.Prefix {
			return invalidManagedBackingCreation()
		}
		switch mutation.Key {
		case poolKey:
			pool, err := recordcodec.Decode[networkreservations.EnvironmentPoolRegistry](
				mutation.Value,
				"environment_pool_registry",
			)
			if err != nil || networkreservations.ValidateEnvironmentPoolRegistry(pool) != nil ||
				pool.Reservations[creation.Environment.ID] != creation.Environment.NetworkPool {
				return invalidManagedBackingCreation()
			}
			poolSeen = true
		case zoneKey:
			zones, err := recordcodec.Decode[networkreservations.ZonePoolRegistry](mutation.Value, "zone_pool_registry")
			upstream := placement.Networks.Upstream.Desired
			if err != nil || networkreservations.ValidateZonePoolRegistry(zones) != nil ||
				len(zones.Reservations) != 2 ||
				zones.Reservations[creation.Zone.Desired.ID] != creation.Zone.Desired.Subnet ||
				zones.Reservations[upstream.ID] != upstream.Subnet {
				return invalidManagedBackingCreation()
			}
			zoneSeen = true
		default:
			return invalidManagedBackingCreation()
		}
	}
	if !poolSeen || !zoneSeen {
		return invalidManagedBackingCreation()
	}
	return nil
}

func invalidManagedBackingCreation() error {
	return errs.New(
		errs.KindValidationFailed,
		"Managed PostgreSQL creation differs from its reserved host, networks or approved native input",
	)
}
