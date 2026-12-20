package backingchange

import (
	"context"

	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// preparePostgresRetainedPhysicalExpiry transfers the public Task's exact
// retention deadline to a separately owned physical record. Collection has
// already won BeginCollection's compare against paired rollback pins. A
// reactivated generation no longer has retired storage to collect.
func (repository *Repository) preparePostgresRetainedPhysicalExpiry(ctx context.Context, view workqueue.View,
	ref AttemptRef, retiredVolumeID string, final bool,
) (workqueue.Change, error) {
	var zero workqueue.Change
	if retiredVolumeID == "" {
		return zero, nil
	}
	task, item, revision := view.Task.Task, view.Item.Item, view.ReadRevision
	key := PostgresRetainedPhysicalKey(task.Scope.EnvironmentID, retiredVolumeID, item.ID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	retained, err := decode[PostgresRetainedPhysical](postgresRetainedPhysicalKind, rows[0], key, revision)
	if err != nil || retained.validate() != nil || retained.RetiredBy != ref || ref.TaskID != task.ID ||
		ref.WorkID != item.ID ||
		retained.Action != task.Action ||
		retained.Volume.ID != retiredVolumeID ||
		retained.EnvironmentID != task.Scope.EnvironmentID ||
		retained.ProjectID != task.Scope.ProjectID ||
		retained.ServiceID != item.TargetID ||
		retained.ApprovedPlan != task.Intent ||
		item.Result == nil ||
		retained.ServingProof != *item.Result ||
		task.FinishedAt == nil ||
		retained.PublishedAt.After(*task.FinishedAt) ||
		task.RetainUntil == nil ||
		task.CollectionStartedAt == nil ||
		task.CollectionStartedAt.Before(*task.RetainUntil) ||
		retained.RetainUntil != nil ||
		retained.ReactivatedBy == nil && (rows[0].Version != 1 || rows[0].ModRevision != view.Item.Revision) ||
		retained.ReactivatedBy != nil && (rows[0].Version != 2 || rows[0].ModRevision <= view.Item.Revision) {
		return zero, conflict("PostgreSQL operation history cannot retire without its durable physical generation")
	}
	owned := workqueue.Change{Conditions: []keyvalue.Condition{{Key: key, ModRevision: rows[0].ModRevision}}}
	if !final {
		return owned, nil
	}
	if retained.ReactivatedBy != nil {
		owned.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationDelete, Key: key}}
		return owned, nil
	}
	retained.RetainUntil = task.RetainUntil
	value, err := encode(postgresRetainedPhysicalKind, retained)
	if err != nil {
		return zero, err
	}
	owned.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: value}}
	return owned, nil
}
