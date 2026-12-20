package backingchange

import (
	"context"
	"slices"
	"strings"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func (repository *Repository) validatePostgresRestoreVolumeDeclarations(ctx context.Context, plan change.Plan,
	priorVolume change.RetainedPredecessorVolume, primaryID string, artifact *agentpb.ComposeArtifact,
	compiled environmentprojection.EnvironmentComposeProjection, desired workqueue.Change,
	baseline environmentprojection.EnvironmentDesiredInput, readRevision int64,
) ([]keyvalue.Condition, error) {
	previous, guard, err := repository.readPostgresVolumeOwnership(ctx, baseline, readRevision)
	if err != nil {
		return nil, err
	}
	// The Direct restore caller opens the sealed predecessor before reaching
	// publication. Absence of both the primary and retained PGDATA permits
	// exactly one new declaration for the reviewed candidate Volume.
	addsData := plan.Mode == change.Direct && plan.Operation == change.RestoreInstance &&
		plan.PriorAbsence != nil && plan.PriorRuntime == nil && plan.PriorVolume == "" &&
		priorVolume == (change.RetainedPredecessorVolume{})
	expectedCount := len(previous.Volumes)
	if addsData {
		expectedCount++
	}
	if previous.EnvironmentID != plan.Environment || len(compiled.Volumes) != expectedCount {
		return nil, conflict("PostgreSQL replacement changed the reviewed Volume declaration set")
	}
	guards := []keyvalue.Condition{guard}
	if !addsData && len(previous.Volumes) == 1 {
		return guards, nil
	}
	dataKey := "db-" + strings.ToLower(plan.CandidateVolume)
	if plan.Mode == change.Managed {
		err = environmentprojection.ValidateManagedPostgresVolumeProjection(
			compiled,
			artifact,
			primaryID,
			plan.CandidateVolume,
			dataKey,
			false,
		)
	} else {
		err = environmentprojection.ValidateDirectPostgresVolumeProjection(compiled, artifact, plan.CandidateVolume, dataKey)
	}
	if err != nil {
		return nil, err
	}
	if !addsData && (priorVolume.ID == "" || priorVolume.ID != plan.PriorVolume || priorVolume.Key == "") {
		return nil, conflict("PostgreSQL replacement lacks its reviewed prior PGDATA identity")
	}
	nextKey := blueprints.EnvironmentBlueprintOwnedIdentitiesKey(plan.Environment, compiled.RevisionID)
	index := slices.IndexFunc(
		desired.Mutations,
		func(mutation keyvalue.Mutation) bool { return mutation.Key == nextKey },
	)
	if index < 0 {
		return nil, conflict("PostgreSQL replacement did not publish its owned Volumes")
	}
	next, err := environmentprojection.DecodeEnvironmentOwnedIdentities(desired.Mutations[index].Value)
	if err != nil || len(next.Volumes) != expectedCount {
		return nil, conflict("PostgreSQL replacement changed the reviewed Volume declaration set")
	}
	replaced := false
	for _, volume := range previous.Volumes {
		if !addsData && volume.ID == priorVolume.ID && volume.Name == priorVolume.Key {
			volume.ID, volume.Name, volume.BirthRevisionID = plan.CandidateVolume, dataKey, compiled.RevisionID
			replaced = true
		}
		if !slices.Contains(next.Volumes, volume) {
			return nil, conflict("PostgreSQL replacement changed an unrelated Volume declaration")
		}
	}
	if addsData {
		if !slices.ContainsFunc(next.Volumes, func(volume environmentprojection.OwnedIdentity) bool {
			return volume.ID == plan.CandidateVolume && volume.Name == dataKey &&
				volume.BirthRevisionID == compiled.RevisionID
		}) {
			return nil, conflict("PostgreSQL restore did not publish the exact new PGDATA declaration")
		}
	} else if !replaced {
		return nil, conflict("PostgreSQL replacement could not identify the prior PGDATA declaration")
	}
	return guards, nil
}

func validatePostgresRollbackVolumes(
	projection environmentprojection.EnvironmentComposeProjection,
	dataID, dataKey string,
) error {
	if len(projection.Volumes) == 1 && dataKey == "" && projection.Volumes[0].ID == dataID {
		return nil
	}
	if len(projection.Volumes) < 2 || dataKey == "" {
		return conflict("PostgreSQL rollback requires its exact retained PGDATA declaration")
	}
	artifact := &agentpb.ComposeArtifact{}
	if err := proto.Unmarshal(projection.ComposeArtifact, artifact); err != nil {
		return conflict("PostgreSQL rollback lost its original Volume artifact")
	}
	return environmentprojection.ValidatePriorDirectPostgresVolumeProjection(projection, artifact, dataID, dataKey)
}

func postgresRollbackSupportsAdditionalVolumes(operation change.Operation) bool {
	return operation.ReplacesFromRecoveryPoint() || operation == change.ChangeRuntime
}

func validateRetainedManagedPostgresVolumes(projection environmentprojection.EnvironmentComposeProjection,
	artifact *agentpb.ComposeArtifact, target change.FenceTarget,
) error {
	if len(projection.Volumes) == 1 && projection.Volumes[0].ID == target.DataVolumeID &&
		projection.Volumes[0].Key == target.DataVolumeKey {
		return nil
	}
	return environmentprojection.ValidateManagedPostgresVolumeProjection(projection, artifact, target.ServiceID,
		target.DataVolumeID, target.DataVolumeKey, true)
}

func validateLogicalPostgresReplacementVolumes(
	plan change.Plan,
	compiled environmentprojection.EnvironmentComposeProjection,
	baseline *keyvalue.KeyValue,
) error {
	if len(compiled.Volumes) == 1 {
		return nil
	}
	if baseline == nil {
		return conflict("PostgreSQL database replacement lacks reviewed prior mount declarations")
	}
	prior, err := environmentprojection.DecodeEnvironmentComposeProjectionStorage(baseline.Value)
	if err != nil || prior.EnvironmentID != plan.Environment {
		return conflict("PostgreSQL database replacement lost the reviewed prior mounts")
	}
	if !logicalPostgresAdditionalMountsReadOnly(compiled, plan.CandidateVolume) {
		return conflict("PostgreSQL database replacement requires read-only additional mounts")
	}
	for _, mount := range compiled.VolumeMounts {
		if mount.VolumeID == plan.CandidateVolume {
			continue
		}
		if !slices.Contains(prior.VolumeMounts, mount) {
			return conflict("PostgreSQL database replacement requires the original read-only additional mounts")
		}
	}
	for _, mount := range prior.VolumeMounts {
		if mount.VolumeID != plan.PriorVolume && !slices.Contains(compiled.VolumeMounts, mount) {
			return conflict("PostgreSQL database replacement changed an original additional mount")
		}
	}
	return nil
}

func logicalPostgresAdditionalMountsReadOnly(
	projection environmentprojection.EnvironmentComposeProjection,
	dataVolumeID string,
) bool {
	return !slices.ContainsFunc(
		projection.VolumeMounts,
		func(mount environmentprojection.EnvironmentServiceVolumeMount) bool {
			return mount.VolumeID != dataVolumeID && !mount.ReadOnly
		},
	)
}

func (repository *Repository) requireHistoricalPostgresVolumeOwnership(ctx context.Context,
	original environmentprojection.EnvironmentDesiredInput, compiled environmentprojection.EnvironmentComposeProjection,
	desired workqueue.Change, source []keyvalue.Condition, revision int64,
) ([]keyvalue.Condition, error) {
	root := blueprints.EnvironmentBlueprintRootKey(original.EnvironmentID, original.RevisionID)
	index := slices.IndexFunc(source, func(guard keyvalue.Condition) bool {
		return guard.Key == root && guard.ModRevision > 0 && !guard.Prefix
	})
	if index < 0 {
		return nil, conflict("PostgreSQL rollback lost its reviewed prior Volume ownership")
	}
	previous, guard, err := repository.readPostgresVolumeOwnership(ctx, original, revision)
	if err != nil {
		return nil, err
	}
	nextKey := blueprints.EnvironmentBlueprintOwnedIdentitiesKey(compiled.EnvironmentID, compiled.RevisionID)
	nextIndex := slices.IndexFunc(
		desired.Mutations,
		func(mutation keyvalue.Mutation) bool { return mutation.Key == nextKey },
	)
	if nextIndex < 0 {
		return nil, conflict("PostgreSQL rollback did not publish its historical Volume declarations")
	}
	next, err := environmentprojection.DecodeEnvironmentOwnedIdentities(desired.Mutations[nextIndex].Value)
	if err != nil || !slices.Equal(previous.Volumes, next.Volumes) {
		return nil, conflict("PostgreSQL rollback changed the historical Volume ownership")
	}
	return []keyvalue.Condition{guard}, nil
}

func (repository *Repository) readPostgresVolumeOwnership(
	ctx context.Context,
	baseline environmentprojection.EnvironmentDesiredInput,
	readRevision int64,
) (environmentprojection.EnvironmentOwnedIdentities, keyvalue.Condition, error) {
	var zero environmentprojection.EnvironmentOwnedIdentities
	key := blueprints.EnvironmentBlueprintOwnedIdentitiesKey(baseline.EnvironmentID, baseline.RevisionID)
	rows, err := repository.readExact(ctx, readRevision, key)
	if err != nil {
		return zero, keyvalue.Condition{}, err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	// The root and owned identities have independent writes in Blueprint publication.
	if row == nil || row.Key != key || row.Version != 1 || row.ModRevision <= 0 {
		return zero, keyvalue.Condition{}, conflict("PostgreSQL operation lost its reviewed Volume declarations")
	}
	owned, err := environmentprojection.DecodeEnvironmentOwnedIdentities(row.Value)
	if err != nil {
		return zero, keyvalue.Condition{}, err
	}
	if owned.EnvironmentID != baseline.EnvironmentID || owned.RevisionID != baseline.RevisionID ||
		owned.RenderGeneration != baseline.RenderGeneration {
		return zero, keyvalue.Condition{}, conflict("PostgreSQL Volume ownership differs from its reviewed Blueprint")
	}
	return owned, keyvalue.Condition{Key: key, ModRevision: row.ModRevision}, nil
}
