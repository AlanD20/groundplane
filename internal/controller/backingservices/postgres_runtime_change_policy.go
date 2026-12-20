package backingservices

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	native "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresrelease"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"google.golang.org/protobuf/proto"
)

// PostgreSQL must already have a finite slot limit within this review ceiling.
// The Agent checks that limit and free storage before admitting slot creation.
const postgresRuntimeChangeWALBudget = int64(1 << 30)

// ReadPostgresRuntimeChangeSlotPolicy selects the native child of the incumbent
// Backing's authenticated release catalog. The current Controller build may
// have a different catalog, so its bundled release is only used at creation.
func ReadPostgresRuntimeChangeSlotPolicy(
	ctx context.Context,
	store directRestoreSnapshotReader,
	plan backingchange.Plan,
	primary PostgresRuntimeChangePrimary,
) (native.PostgresReplicationSlotReview, []keyvalue.Condition, error) {
	var zero native.PostgresReplicationSlotReview
	if ctx == nil || store == nil || !validPostgresRuntimeChangePolicyPrimary(plan, primary) {
		return zero, nil, invalidPostgresRuntimeChangeReview()
	}
	runtimeKey := backingpostgresruntime.Key(plan.Environment, plan.Service)
	releaseKey := backingpostgresrelease.Key(plan.Environment, plan.Service)
	revision := primary.Placement.ReadRevision
	read, err := store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{runtimeKey, releaseKey}, Revision: revision})
	if err != nil {
		return zero, nil, err
	}
	if read == nil {
		return zero, nil, invalidPostgresRuntimeChangeReview()
	}
	defer keyvalue.ClearValues(read.Values)
	if read.ReadRevision != revision || len(read.Values) != 2 {
		return zero, nil, invalidPostgresRuntimeChangeReview()
	}
	runtimeRow, catalogRow := read.Values[0], read.Values[1]
	if !postgresRuntimeChangePolicyRow(runtimeRow, runtimeKey, revision) ||
		!postgresRuntimeChangePolicyRow(catalogRow, releaseKey, revision) || catalogRow.Version != 1 {
		return zero, nil, invalidPostgresRuntimeChangeReview()
	}
	runtimeGuard := keyvalue.Condition{Key: runtimeKey, ModRevision: runtimeRow.ModRevision}
	if !slices.Contains(primary.Conditions, runtimeGuard) || catalogRow.ModRevision > runtimeRow.ModRevision {
		return zero, nil, invalidPostgresRuntimeChangeReview()
	}
	serving, err := backingpostgresruntime.Decode(runtimeRow.Value)
	if err != nil {
		return zero, nil, err
	}
	defer clear(serving.Artifact)
	applied, workload, err := backingpostgresruntime.Select(serving)
	if err != nil {
		return zero, nil, err
	}
	defer clear(applied.CanonicalYaml)
	target, platform := primary.Source.Target, primary.Placement.Platform
	if serving.EnvironmentID != plan.Environment || serving.ServiceID != plan.Service ||
		serving.LocalImageID != target.ImageID ||
		!proto.Equal(applied, primary.Applied) ||
		workload.GetServiceId() != target.ServiceID ||
		workload.GetComposeName() != target.ComposeName ||
		workload.GetImageOs() != platform.OS ||
		workload.GetImageArchitecture() != platform.Architecture {
		return zero, nil, invalidPostgresRuntimeChangeReview()
	}
	catalog, err := backingpostgresrelease.Decode(catalogRow.Value)
	digest := sha256.Sum256(catalogRow.Value)
	if err != nil || catalog.EnvironmentID != plan.Environment || catalog.ServiceID != plan.Service ||
		hex.EncodeToString(digest[:]) != serving.CatalogSHA256 || catalog.Release.Image != serving.ToolsImage ||
		catalog.Release.Image != workload.GetPostgresToolsImage() {
		return zero, nil, invalidPostgresRuntimeChangeReview()
	}
	tools, err := catalog.Release.Select(platform.Architecture)
	if err != nil || tools.Manifest.OS != platform.OS {
		return zero, nil, invalidPostgresRuntimeChangeReview()
	}
	return native.PostgresReplicationSlotReview{
		Source: primary.Source, AllocationNonce: postgresRuntimeChangeSlotNonce(plan.ID), SeedTools: tools,
		MaximumRetainedWALBytes: postgresRuntimeChangeWALBudget,
	}, []keyvalue.Condition{runtimeGuard, {Key: releaseKey, ModRevision: catalogRow.ModRevision}}, nil
}

func validPostgresRuntimeChangePolicyPrimary(plan backingchange.Plan, primary PostgresRuntimeChangePrimary) bool {
	target, selected := primary.Source.Target, primary.Placement
	if plan.Operation != backingchange.ChangeRuntime || plan.PriorRuntime == nil ||
		ids.Validate(ids.KindPlan, plan.ID) != nil ||
		ids.Validate(ids.KindService, plan.Service) != nil ||
		primary.Applied == nil ||
		selected.ReadRevision <= 0 ||
		selected.Identity.Validate() != nil ||
		selected.Identity.Executor != workexecution.Agent ||
		selected.Platform.Validate() != nil ||
		selected.Platform.HostID != selected.Identity.HostID ||
		selected.Placement != (workexecution.Placement{Executor: workexecution.Agent, HostID: selected.Identity.HostID}) ||
		target.ProjectID != plan.BackingProject ||
		target.EnvironmentID != plan.Environment ||
		target.DataVolumeID != plan.PriorVolume ||
		target.RestartPolicy != (backingchange.RestartPolicy{Name: "unless-stopped"}) {
		return false
	}
	sealed, err := primary.Source.Reference(plan.PriorRuntime.ID)
	if err != nil || sealed.Runtime != *plan.PriorRuntime || sealed.VolumeID != plan.PriorVolume {
		return false
	}
	switch plan.Mode {
	case backingchange.Direct:
		return primary.Managed == nil && target.ServiceID == plan.Service
	case backingchange.Managed:
		if primary.Managed == nil {
			return false
		}
		installed := primary.Managed.Installation.Topology
		return installed.ServiceID == plan.Service && installed.HostID == selected.Identity.HostID &&
			installed.Primary == target && installed.PrimaryStorage == primary.Source.Storage
	default:
		return false
	}
}

func postgresRuntimeChangePolicyRow(row *keyvalue.KeyValue, key string, revision int64) bool {
	return row != nil && row.Key == key && row.Version > 0 && row.ModRevision > 0 && row.ModRevision <= revision
}

func postgresRuntimeChangeSlotNonce(reviewID string) [16]byte {
	digest := sha256.Sum256([]byte("postgres16-runtime-change-slot-allocation-v1\x00" + reviewID))
	var nonce [16]byte
	copy(nonce[:], digest[:len(nonce)])
	if nonce == ([16]byte{}) {
		nonce[len(nonce)-1] = 1
	}
	return nonce
}
