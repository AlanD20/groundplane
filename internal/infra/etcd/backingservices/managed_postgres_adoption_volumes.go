package backingservices

import (
	"bytes"
	"context"
	"slices"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// The closed adopt operation keeps one existing PGDATA and exactly the mounted
// read-only additional Volumes. Any unused prior declarations remain owned.
func (repository *Repository) requireManagedAdoptionVolumeOwnership(ctx context.Context, revision int64,
	previous keyvalue.Versioned[environmentprojection.EnvironmentComposeProjection],
	compiled environmentprojection.EnvironmentComposeProjection, topology backingchange.ManagedPostgresTopology,
	prior backingchange.DirectPredecessor, runtimeRow, appliedRow *keyvalue.KeyValue,
) ([]environmentprojection.OwnedIdentity, []keyvalue.Condition, error) {
	data := prior.Target
	if topology.Primary.DataVolumeID != data.DataVolumeID || topology.Primary.DataVolumeKey != data.DataVolumeKey ||
		!slices.Equal(
			compiled.Volumes,
			previous.Record.Volumes,
		) || !slices.Equal(compiled.VolumeMounts, previous.Record.VolumeMounts) ||
		slices.ContainsFunc(
			compiled.VolumeMounts,
			func(mount environmentprojection.EnvironmentServiceVolumeMount) bool {
				return mount.VolumeID != data.DataVolumeID && !mount.ReadOnly
			},
		) {
		return nil, nil, invalidManagedPostgresAdoptionWork()
	}

	runtime, err := backingpostgresruntime.Decode(runtimeRow.Value)
	if err != nil || runtime.EnvironmentID != data.EnvironmentID || runtime.ServiceID != data.ServiceID ||
		managedPromotionSHA(runtime.Artifact) != prior.AppliedArtifactSHA256 {
		return nil, nil, invalidManagedPostgresAdoptionWork()
	}
	defer clear(runtime.Artifact)
	applied, err := environmentprojection.DecodeEnvironmentComposeProjectionStorage(appliedRow.Value)
	if err != nil || applied.EnvironmentID != data.EnvironmentID || applied.RenderGeneration != data.RenderGeneration ||
		!bytes.Equal(
			applied.ComposeArtifact,
			runtime.Artifact,
		) || !slices.Equal(applied.Volumes, previous.Record.Volumes) ||
		!slices.Equal(applied.VolumeMounts, previous.Record.VolumeMounts) {
		return nil, nil, invalidManagedPostgresAdoptionWork()
	}
	artifact, workload, err := backingpostgresruntime.Select(runtime)
	if err != nil || artifact.GetArtifactId() != prior.AppliedArtifactID || workload.GetServiceId() != data.ServiceID ||
		workload.GetComposeName() != data.ComposeName {
		return nil, nil, invalidManagedPostgresAdoptionWork()
	}
	if err := environmentprojection.ValidatePriorDirectPostgresVolumeProjection(applied, artifact, data.DataVolumeID, data.DataVolumeKey); err != nil {
		return nil, nil, err
	}
	candidate := &agentpb.ComposeArtifact{}
	if proto.Unmarshal(compiled.ComposeArtifact, candidate) != nil ||
		managedPromotionSHA(compiled.ComposeArtifact) != topology.PrimaryArtifactSHA256 {
		return nil, nil, invalidManagedPostgresAdoptionWork()
	}
	if err := environmentprojection.ValidateManagedPostgresVolumeProjection(compiled, candidate, topology.Primary.ServiceID,
		data.DataVolumeID, data.DataVolumeKey, false); err != nil {
		return nil, nil, err
	}

	owned, found, err := blueprints.ReadOwnedIdentitiesRevision(ctx, repository.store, data.EnvironmentID,
		previous.Record.RevisionID, revision)
	if err != nil {
		return nil, nil, err
	}
	if !found || owned.Revision <= 0 || owned.ReadRevision != revision ||
		owned.Record.RenderGeneration != previous.Record.RenderGeneration || len(owned.Record.Volumes) != len(compiled.Volumes) {
		return nil, nil, invalidManagedPostgresAdoptionWork()
	}
	key := blueprints.EnvironmentBlueprintOwnedIdentitiesKey(data.EnvironmentID, previous.Record.RevisionID)
	return owned.Record.Volumes, []keyvalue.Condition{{Key: key, ModRevision: owned.Revision}}, nil
}
