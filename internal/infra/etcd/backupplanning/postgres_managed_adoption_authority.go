package backupplanning

import (
	"context"
	"net/netip"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

// ReadPostgresManagedAdoptionAuthority reads the settled running intent and
// applied runtime used by the protected observation at the adoption revision.
func (planner *Planner) ReadPostgresManagedAdoptionAuthority(ctx context.Context, owner backingservices.BackupOwner,
	target executionplan.PostgresRecoveryCatalogTarget, subnet netip.Prefix,
) (executionplan.PostgresRecoveryCatalogRequest, []keyvalue.Condition, error) {
	var zero executionplan.PostgresRecoveryCatalogRequest
	if planner == nil || planner.store == nil || ctx == nil || owner.ReadRevision <= 0 ||
		!executionplan.ValidManagedPostgresAdoptionSubnet(subnet) {
		return zero, nil, invalidPostgresReplacementCatalog()
	}
	snapshot := &restoreSnapshot{
		fixedSnapshotStore: fixedSnapshotStore{store: planner.store, revision: owner.ReadRevision},
		conditions:         make(map[string]int64),
	}
	authority, err := readDatabaseReplacementRuntime(ctx, snapshot, owner)
	if err != nil {
		return zero, nil, err
	}
	approved := DatabaseReplacementInventoryRequest{ReadRevision: owner.ReadRevision, Authority: authority}
	if !validPostgresReplacementAuthority(approved) || !postgresReplacementTargetMatches(authority, target) {
		return zero, nil, invalidPostgresReplacementCatalog()
	}
	runtime, err := postgres16protocol.ParseDigest(authority.RuntimeSHA256)
	if err != nil {
		return zero, nil, err
	}
	intent, err := postgres16protocol.ParseDigest(authority.IntentSHA256)
	if err != nil {
		return zero, nil, err
	}
	return executionplan.PostgresRecoveryCatalogRequest{Target: target, ReadRevision: owner.ReadRevision,
			RuntimeSHA256: runtime, IntentRevision: authority.IntentRevision, IntentSHA256: intent, ManagedAdoptionConsumerSubnet: subnet},
		snapshot.compares(), nil
}

func (planner *Planner) requireCurrentPostgresAdoptionNetwork(ctx context.Context, owner backingservices.BackupOwner,
	subnet netip.Prefix,
) error {
	projection, found, err := blueprints.ReadCurrentProjection(
		ctx,
		planner.store,
		owner.EnvironmentID,
		owner.ReadRevision,
	)
	if err != nil {
		return err
	}
	if !found || len(projection.Record.DesiredZones) != 1 || projection.Record.ManagedPostgresProvision != nil {
		return invalidPostgresReplacementCatalog()
	}
	zone := projection.Record.DesiredZones[0]
	if zone.EnvironmentID != owner.EnvironmentID || zone.Desired.ID != owner.BackingNetworkID ||
		zone.Desired.Subnet != subnet.String() {
		return invalidPostgresReplacementCatalog()
	}
	return nil
}
