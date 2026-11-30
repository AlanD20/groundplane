package runnerupdates

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"github.com/AlanD20/groundplane/internal/infra/etcd/gitgroupauthority"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// PrepareUnstarted must join work settlement, so cancellation cannot release the
// active Runner runtime marker while a competing assignment starts the same queries.
func (repository *Repository) PrepareUnstarted(ctx context.Context, task workqueue.TaskSnapshot,
	item workqueue.ItemSnapshot, outcome workexecution.Outcome, at time.Time,
) (workqueue.Change, workexecution.Completion, error) {
	invalid := func() (workqueue.Change, workexecution.Completion, error) {
		return workqueue.Change{}, workexecution.Completion{}, errs.New(
			errs.KindStateConflict,
			"Runner update cannot settle as unstarted",
		)
	}
	if task.Revision <= 0 || item.Revision <= 0 || task.Task.ID != item.Item.TaskID ||
		item.Item.Operation != workexecution.RunnerSoftware || item.Item.AttemptNumber != 0 || item.Item.ActiveAttemptID != "" ||
		item.Item.Input == nil || item.Item.Phase != workexecution.Ready && item.Item.Phase != workexecution.Waiting {
		return invalid()
	}
	if outcome == workexecution.Failed {
		if at.Before(item.Item.Deadline) {
			return invalid()
		}
	} else if task.Task.Stop == nil || outcome != task.Task.Stop.Outcome {
		return invalid()
	}
	loaded, err := repository.Load(ctx, item.Item.TaskID)
	if err != nil {
		return workqueue.Change{}, workexecution.Completion{}, err
	}
	record := loaded.Record
	digest, err := PlanHash(record)
	if err != nil || record.Phase != Ready || record.Owner.WorkItemID != item.Item.ID ||
		record.Owner.PlanID != item.Item.Input.ID || digest != item.Item.Input.SHA256 || record.Source.RunnerID != item.Item.TargetID {
		return invalid()
	}
	keys := []string{ActiveKey(record.Source.RunnerID), OperationKey(record.Owner.OperationID)}
	read, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: keys, Revision: loaded.ReadRevision})
	if err != nil {
		return workqueue.Change{}, workexecution.Completion{}, err
	}
	if read == nil || read.ReadRevision != loaded.ReadRevision || len(read.Values) != len(keys) {
		return invalid()
	}
	defer keyvalue.ClearValues(read.Values)
	change := workqueue.Change{Conditions: []keyvalue.Condition{
		{Key: RecordKey(task.Task.ID), ModRevision: loaded.Revision},
		{Key: workqueue.TaskKey(task.Task.ID), ModRevision: task.Revision},
		{Key: workqueue.ItemKey(item.Item.ID), ModRevision: item.Revision},
	}}
	for index, key := range keys {
		if read.Values[index] == nil || string(read.Values[index].Value) != task.Task.ID {
			return invalid()
		}
		change.Conditions = append(
			change.Conditions,
			keyvalue.Condition{Key: key, ModRevision: read.Values[index].ModRevision},
		)
		change.Mutations = append(change.Mutations, keyvalue.Mutation{Type: keyvalue.MutationDelete, Key: key})
	}
	failure := "canceled"
	if outcome == workexecution.Failed {
		failure = "timeout"
	}
	if err := record.Stop(failure, at); err != nil {
		return workqueue.Change{}, workexecution.Completion{}, err
	}
	value, err := Encode(record)
	if err != nil {
		return workqueue.Change{}, workexecution.Completion{}, err
	}
	change.Mutations = append(
		change.Mutations,
		keyvalue.Mutation{Type: keyvalue.MutationPut, Key: RecordKey(task.Task.ID), Value: value},
	)
	change.Mutations, err = gitgroupauthority.AppendMutations(
		change.Mutations, gitgroupauthority.Tenant(record.Source.Desired.TenantID),
	)
	if err != nil {
		return workqueue.Change{}, workexecution.Completion{}, err
	}
	hash := sha256.Sum256(value)
	return change, workexecution.Completion{Outcome: outcome, EffectsSettled: true,
		Evidence: workexecution.Input{
			ID:     ids.DeriveAt(ids.KindPlan, record.CreatedAt, item.Item.ID, "runner-unstarted-result"),
			SHA256: hex.EncodeToString(hash[:]),
		}}, nil
}
