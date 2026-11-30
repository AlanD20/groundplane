package blueprintunits

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// PrepareDirectVolumeReceipt joins an acknowledged host effect to the applied
// ledger without creating a Blueprint execution. The Volume owner must join
// this change with its exact final observation and applied storage mutation.
// The fingerprint identifies the captured authored declaration for create or
// verify. A completed removal carries no fingerprint.
func (repository *Repository) PrepareDirectVolumeReceipt(
	ctx context.Context, view workqueue.ResumeView, fingerprint string,
) (workqueue.Change, error) {
	task, item, attempt := view.Work.Task.Task, view.Work.Item.Item, view.Attempt.Attempt
	checkpoint := view.Checkpoint.Record
	if task.Validate() != nil || item.Validate() != nil || attempt.Validate() != nil ||
		item.Operation != workexecution.Volume || item.TargetID != task.TargetID || item.TaskID != task.ID ||
		item.Input == nil || !view.ActiveAttempt || attempt.Direction != workexecution.Forward ||
		attempt.StartedAt == nil || attempt.FinishedAt != nil || item.ActiveAttemptID != attempt.ID ||
		attempt.TaskID != task.ID || attempt.WorkItemID != item.ID || attempt.Input != *item.Input ||
		attempt.Executor.Executor != workexecution.Agent || attempt.Executor.HostID != item.Placement.HostID ||
		checkpoint == nil || checkpoint.AttemptID != attempt.ID || view.Work.ReadRevision <= 0 {
		return workqueue.Change{}, invalidRecord()
	}
	state := Applied
	switch task.Action {
	case workexecution.ActionCreate, workexecution.ActionUpdate:
	case workexecution.ActionRemove:
		state = Absent
	default:
		return workqueue.Change{}, invalidRecord()
	}
	receipt := AppliedRecord{
		EnvironmentID: task.Scope.EnvironmentID,
		Target:        ResourceKey{Kind: ids.KindVolume, ID: item.TargetID},
		State:         state,
		Fingerprint:   fingerprint,
		ParentTaskID:  task.ID,
		Execution: &AppliedExecution{TaskID: task.ID, WorkItemID: item.ID, AttemptID: attempt.ID,
			Executor: attempt.Executor, Input: attempt.Input, Result: checkpoint.Evidence},
	}
	if err := validateApplied(receipt); err != nil {
		return workqueue.Change{}, err
	}
	guards := []keyvalue.Condition{
		{Key: workqueue.TaskKey(task.ID), ModRevision: view.Work.Task.Revision},
		{Key: workqueue.ItemKey(item.ID), ModRevision: view.Work.Item.Revision},
		{Key: workqueue.AttemptKey(attempt.ID), ModRevision: view.Attempt.Revision},
		{Key: workqueue.CheckpointKey(attempt.ID), ModRevision: view.Checkpoint.Revision},
	}
	for _, guard := range guards {
		if guard.ModRevision <= 0 || guard.ModRevision > view.Work.ReadRevision {
			return workqueue.Change{}, invalidRecord()
		}
	}
	keys := []string{EpochKey(receipt.EnvironmentID), AppliedKey(receipt.EnvironmentID, receipt.Target)}
	read, err := repository.store.GetMany(ctx, keyvalue.GetManyRequest{Keys: keys, Revision: view.Work.ReadRevision})
	if read != nil {
		defer keyvalue.ClearValues(read.Values)
	}
	if err != nil {
		return workqueue.Change{}, err
	}
	if read == nil || read.ReadRevision != view.Work.ReadRevision || len(read.Values) != len(keys) {
		return workqueue.Change{}, corruptRecord()
	}
	for index, value := range read.Values {
		if value != nil && (value.Key != keys[index] || value.ModRevision <= 0 ||
			value.ModRevision > read.ReadRevision) {
			return workqueue.Change{}, corruptRecord()
		}
		guards = append(guards, keyvalue.Condition{Key: keys[index], ModRevision: keyvalue.RevisionOf(value)})
	}
	epoch := EpochRecord{EnvironmentID: receipt.EnvironmentID}
	if value := read.Values[0]; value != nil {
		epoch, err = DecodeEpoch(value.Value)
		if err != nil || epoch.EnvironmentID != receipt.EnvironmentID || epoch.Sequence == ^uint64(0) {
			return workqueue.Change{}, corruptRecord()
		}
	}
	if value := read.Values[1]; value != nil {
		prior, err := DecodeApplied(value.Value)
		if err != nil || prior.EnvironmentID != receipt.EnvironmentID || prior.Target != receipt.Target ||
			!prior.HasEffectSource() || read.Values[0] == nil || value.ModRevision > read.Values[0].ModRevision {
			return workqueue.Change{}, corruptRecord()
		}
	}
	value, err := EncodeApplied(receipt)
	if err != nil {
		return workqueue.Change{}, err
	}
	epoch.Sequence++
	epochValue, err := EncodeEpoch(epoch)
	if err != nil {
		clear(value)
		return workqueue.Change{}, err
	}
	return workqueue.Change{Conditions: guards, Mutations: []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: keys[0], Value: epochValue},
		{Type: keyvalue.MutationPut, Key: keys[1], Value: value},
	}}, nil
}
