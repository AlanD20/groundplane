package backingchange

import (
	"context"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func (repository *Repository) prepareManagedPostgresRollbackTaskFinish(
	ctx context.Context,
	finished workqueue.FinishedWork,
	terminal workqueue.AttemptSnapshot,
	ref AttemptRef,
) (workqueue.Change, error) {
	var zero workqueue.Change
	task, revision := finished.Task.Task, finished.ReadRevision
	installation, err := backingrecords.ReadManagedPostgresTerminalRollbackInstallation(
		ctx,
		repository.store,
		task.Scope.ProjectID,
		terminal,
		revision,
	)
	if err != nil {
		return zero, err
	}
	keys := []string{managedPostgresRollbackStateKey(ref.WorkID), managedPostgresRollbackPublicationKey(ref.WorkID),
		blueprints.EnvironmentBlueprintRootKey(task.Scope.EnvironmentID, task.ID),
		blueprints.EnvironmentBlueprintEffectiveProjectionKey(task.Scope.EnvironmentID, task.ID),
		workqueue.CheckpointKey(ref.AttemptID), managedPostgresRollbackServingKey(ref.WorkID)}
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	item := finished.Items[0]
	guards := []keyvalue.Condition{{Key: workqueue.TaskKey(task.ID), ModRevision: finished.Task.Revision},
		{
			Key:         workqueue.ItemKey(ref.WorkID),
			ModRevision: item.Revision,
		}, {Key: workqueue.AttemptKey(ref.AttemptID), ModRevision: terminal.Revision},
		installation.Condition}
	for i, row := range rows {
		if row == nil || row.Key != keys[i] || row.Version <= 0 || i != 4 && row.Version != 1 || row.ModRevision <= 0 ||
			row.ModRevision > terminal.Revision ||
			i > 0 && i < 4 && row.ModRevision != terminal.Revision {
			return zero, conflict(
				"Managed PostgreSQL rollback Task finish lacks its atomic runtime and Blueprint publication",
			)
		}
		guards = append(guards, keyvalue.Condition{Key: row.Key, ModRevision: row.ModRevision})
	}
	state, err := decode[storedManagedPostgresRollback](managedPostgresRollbackStateKind, rows[0], keys[0], revision)
	if err != nil || state.TaskID != ref.TaskID || state.WorkID != ref.WorkID || state.Plan.Mode != change.Managed ||
		state.Forward.validate() != nil ||
		state.Approval != terminal.Attempt.Input ||
		state.Authority.Current != installation.Previous.Topology ||
		state.Plan.Request.Retained.VolumeID != installation.Topology.Primary.DataVolumeID ||
		state.Authority.Reverse.After != installation.Topology.Route ||
		installation.Checkpoint.Sequence != 5 ||
		installation.Checkpoint.StageID != postgresRollbackStageID(task, change.VerifyOriginalServing) ||
		installation.Checkpoint.Evidence != *terminal.Attempt.Result {
		return zero, conflict("Managed PostgreSQL rollback Task finish differs from its reviewed terminal installation")
	}
	publication, err := decode[managedPostgresRollbackPublication](
		managedPostgresRollbackPublicationKind,
		rows[1],
		keys[1],
		revision,
	)
	if err != nil || publication.Attempt != ref || publication.ServiceID != item.Item.TargetID ||
		publication.Proof != *terminal.Attempt.Result ||
		publication.OriginalVolumeID != installation.Topology.Primary.DataVolumeID ||
		publication.ArtifactSHA256 != installation.Topology.PrimaryArtifactSHA256 ||
		publication.EndpointEpoch != installation.Topology.Route.Generation ||
		publication.ServingRevision <= rows[0].ModRevision ||
		publication.ServingRevision >= terminal.Revision ||
		!recordcodec.ValidSHA256(publication.AppliedSHA256) ||
		publication.DesiredSHA256 != managedRollbackArtifactSHA(rows[3].Value) {
		return zero, conflict("Managed PostgreSQL rollback Task finish differs from the serving publication stamp")
	}
	checkpoint, err := workqueue.DecodeCheckpoint(rows[4].Value)
	if err != nil || checkpoint != installation.Checkpoint || rows[4].ModRevision != publication.ServingRevision ||
		rows[5].ModRevision != publication.ServingRevision || evidence(rows[5].Value, state.Authority.Plan) != publication.Proof {
		return zero, conflict("Managed PostgreSQL rollback Task finish differs from its immutable serving checkpoint")
	}
	compiled, err := environmentprojection.DecodeEnvironmentComposeProjectionStorage(rows[3].Value)
	if err != nil || compiled.EnvironmentID != task.Scope.EnvironmentID || compiled.RevisionID != task.ID ||
		compiled.BackingRuntime != nil ||
		compiled.RenderGeneration != installation.Topology.RenderGeneration ||
		len(compiled.DesiredServices) != 1 ||
		compiled.DesiredServices[0].Desired.ID != publication.ServiceID {
		return zero, conflict("Managed PostgreSQL rollback Task finish differs from the immutable desired generation")
	}
	primary := installation.Topology.Primary
	if len(compiled.Volumes) == 1 {
		if compiled.Volumes[0].ID != primary.DataVolumeID || compiled.Volumes[0].Key != primary.DataVolumeKey {
			return zero, conflict("Managed PostgreSQL rollback Task finish differs from the immutable PGDATA identity")
		}
	} else if err := validatePostgresRollbackVolumes(compiled, primary.DataVolumeID, primary.DataVolumeKey); err != nil {
		return zero, err
	}
	seal, err := blueprints.DecodeEnvironmentBlueprintSeal(rows[2].Value)
	if err != nil || seal.EnvironmentID != compiled.EnvironmentID || seal.RevisionID != compiled.RevisionID ||
		seal.RenderGeneration != compiled.RenderGeneration {
		return zero, conflict("Managed PostgreSQL rollback Task finish differs from its Blueprint seal")
	}
	pins, err := repository.work.BackingRollbackFinishRetentionConditions(
		ctx,
		finished.Task,
		state.Forward.TaskID,
		revision,
	)
	if err != nil {
		return zero, err
	}
	return workqueue.Change{Conditions: append(guards, pins...)}, nil
}
