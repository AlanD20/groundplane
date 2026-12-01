package environmentprovision

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/environmentexecution"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// RemoteApplied proves that a specific Deploy observed its private directory
// on the selected Agent process. It carries no filesystem path or file values.
type RemoteApplied struct {
	Scope             workexecution.Scope    `json:"scope"`
	ServiceID         string                 `json:"service_id"`
	Executor          workexecution.Identity `json:"executor"`
	ProcessGeneration [16]byte               `json:"process_generation"`
	Source            RemoteSource           `json:"source"`
	TaskID            string                 `json:"task_id"`
	WorkItemID        string                 `json:"work_item_id"`
	AttemptID         string                 `json:"attempt_id"`
	Input             workexecution.Input    `json:"input"`
	Evidence          workexecution.Input    `json:"evidence"`
	ObservedAt        time.Time              `json:"observed_at"`
}

func RemoteAppliedKey(hostID, environmentID string) string {
	return "/v1/remote-environment-directory/" + hostID + "/" + environmentID
}

func (repository *Repository) PrepareRemoteResult(ctx context.Context, view workqueue.ResumeView,
	report environmentexecution.Result, at time.Time,
) (workqueue.Change, workexecution.Completion, error) {
	input, capture, err := repository.LoadRemote(ctx, view.Work)
	if err != nil {
		return workqueue.Change{}, workexecution.Completion{}, err
	}
	task, item, attempt := view.Work.Task.Task, view.Work.Item.Item, view.Attempt.Attempt
	if !view.CanSettleResult() || !task.PublicationComplete || workexecution.ValidateDelivery(item, attempt) != nil ||
		attempt.Direction == workexecution.Forward && attempt.Executor != input.Executor {
		return workqueue.Change{}, workexecution.Completion{}, remoteDirectoryConflict(
			"remote directory result has no authenticated Deploy attempt",
		)
	}
	var readiness []keyvalue.Condition
	var superseded bool
	if attempt.Direction == workexecution.Forward && attempt.StartedAt != nil && task.Stop == nil &&
		!item.ForwardRevoked && report.DirectoryReady && report.HelpersAbsent && report.Failure == "" {
		readiness, err = repository.remoteConditions(ctx, input, view.Work.ReadRevision)
		if err != nil {
			kind, _ := errs.KindOf(err)
			if kind != errs.KindStateConflict {
				return workqueue.Change{}, workexecution.Completion{}, err
			}
			// The admitted helper may have finished. Account for its receipt
			// without authorizing dependent Work under stale placement.
			superseded = true
		}
	}
	change, completion, err := repository.prepareResult(
		ctx,
		view,
		report,
		at,
		input.Executor.HostID,
		capture,
		superseded,
	)
	if err != nil || readiness == nil || completion.Outcome != workexecution.Succeeded {
		return change, completion, err
	}
	record := RemoteApplied{Scope: input.Scope, ServiceID: input.ServiceID, Executor: attempt.Executor,
		ProcessGeneration: input.ProcessGeneration, Source: input.Source, TaskID: attempt.TaskID,
		WorkItemID: attempt.WorkItemID, AttemptID: attempt.ID, Input: attempt.Input, Evidence: completion.Evidence,
		ObservedAt: report.ObservedAt}
	applied, err := repository.prepareRemoteApplied(ctx, record, readiness, view.Work.ReadRevision)
	if err != nil {
		keyvalue.ClearMutationValues(change.Mutations)
		return workqueue.Change{}, workexecution.Completion{}, err
	}
	change.Conditions = append(change.Conditions, applied.Conditions...)
	change.Mutations = append(change.Mutations, applied.Mutations...)
	return change, completion, nil
}

// PrepareInterruptedRemoteResult records the Controller's interruption of a
// replaced Agent. The caller must commit it with the authenticated current
// Agent and retained completion ownership comparisons.
func (repository *Repository) PrepareInterruptedRemoteResult(ctx context.Context, view workqueue.ResumeView,
	replacement workexecution.Identity, report environmentexecution.Result, at time.Time,
) (workqueue.Change, workexecution.Completion, error) {
	input, capture, err := repository.LoadRemote(ctx, view.Work)
	if err != nil {
		return workqueue.Change{}, workexecution.Completion{}, err
	}
	task, item, attempt := view.Work.Task.Task, view.Work.Item.Item, view.Attempt.Attempt
	unstartedForward := attempt.Direction == workexecution.Forward && attempt.StartedAt == nil
	if view.CanSettleResult() || view.ExecutorRevision <= 0 || !task.PublicationComplete || task.FinishedAt != nil ||
		task.CollectionStartedAt != nil || workexecution.ValidateDelivery(item, attempt) != nil ||
		replacement.Validate() != nil || replacement.Executor != workexecution.Agent ||
		replacement.HostID != input.Executor.HostID || replacement.Generation <= attempt.Executor.Generation ||
		attempt.Direction == workexecution.Forward && attempt.Executor != input.Executor ||
		report.DirectoryReady || report.Failure == "" || report.HelpersAbsent != unstartedForward {
		return workqueue.Change{}, workexecution.Completion{}, remoteDirectoryConflict(
			"remote directory interruption has no retained attempt on the replacement Agent's host",
		)
	}
	executorKey := workqueue.ExecutorKey(replacement)
	read, err := repository.readRemoteSnapshot(ctx, []string{executorKey}, view.Work.ReadRevision)
	if err != nil {
		return workqueue.Change{}, workexecution.Completion{}, err
	}
	defer keyvalue.ClearValues(read.Values)
	current := read.Values[0]
	if current == nil || current.ModRevision != view.ExecutorRevision {
		return workqueue.Change{}, workexecution.Completion{}, remoteDirectoryConflict(
			"remote directory replacement Agent registration changed",
		)
	}
	executor, err := workqueue.DecodeExecutor(current.Value)
	if err != nil {
		return workqueue.Change{}, workexecution.Completion{}, err
	}
	if executor.Identity != replacement {
		return workqueue.Change{}, workexecution.Completion{}, remoteDirectoryConflict(
			"remote directory replacement Agent does not own the registered executor",
		)
	}
	change, completion, err := repository.prepareResult(ctx, view, report, at, input.Executor.HostID, capture, false)
	if err != nil {
		return workqueue.Change{}, workexecution.Completion{}, err
	}
	change.Conditions = append(
		change.Conditions,
		keyvalue.Condition{Key: executorKey, ModRevision: current.ModRevision},
	)
	return change, completion, nil
}

func (repository *Repository) prepareRemoteApplied(ctx context.Context, next RemoteApplied,
	guards []keyvalue.Condition, revision int64,
) (workqueue.Change, error) {
	key := RemoteAppliedKey(next.Executor.HostID, next.Scope.EnvironmentID)
	read, err := repository.readRemoteSnapshot(ctx, []string{key}, revision)
	if err != nil {
		return workqueue.Change{}, err
	}
	defer keyvalue.ClearValues(read.Values)
	value := read.Values[0]
	if value != nil {
		prior, err := decodeRemoteApplied(value.Value)
		if err != nil {
			return workqueue.Change{}, err
		}
		if prior.Scope != next.Scope || prior.Executor.HostID != next.Executor.HostID ||
			prior.Executor.Generation > next.Executor.Generation ||
			prior.Executor.Generation == next.Executor.Generation && prior.Executor != next.Executor ||
			prior.Source.EpochRevision > next.Source.EpochRevision {
			return workqueue.Change{}, remoteDirectoryConflict(
				"destination directory receipt belongs to different work authority",
			)
		}
	}
	raw, err := recordcodec.Encode("remote_environment_directory_applied", next)
	if err != nil {
		return workqueue.Change{}, err
	}
	return workqueue.Change{
		Conditions: append(guards, keyvalue.Condition{Key: key, ModRevision: keyvalue.RevisionOf(value)}),
		Mutations:  []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}},
	}, nil
}

// ReadRemoteApplied returns only the current exact Deploy observation and
// comparisons for the transaction that authorizes its dependent effect.
func (repository *Repository) ReadRemoteApplied(ctx context.Context, input RemoteInput,
	revision int64,
) (keyvalue.Versioned[RemoteApplied], []keyvalue.Condition, error) {
	var result keyvalue.Versioned[RemoteApplied]
	ref, err := input.Reference()
	if err != nil {
		return result, nil, err
	}
	guards, err := repository.remoteConditions(ctx, input, revision)
	if err != nil {
		return result, nil, err
	}
	key := RemoteAppliedKey(input.Executor.HostID, input.Scope.EnvironmentID)
	read, err := repository.readRemoteSnapshot(ctx, []string{key}, revision)
	if err != nil {
		return result, nil, err
	}
	defer keyvalue.ClearValues(read.Values)
	value := read.Values[0]
	if value == nil {
		return result, nil, remoteDirectoryConflict("destination directory has no successful Deploy observation")
	}
	record, err := decodeRemoteApplied(value.Value)
	if err != nil {
		return result, nil, err
	}
	if record.Scope != input.Scope || record.ServiceID != input.ServiceID || record.Executor != input.Executor ||
		record.ProcessGeneration != input.ProcessGeneration || record.Source != input.Source || record.TaskID != input.TaskID ||
		record.WorkItemID != input.WorkItemID || record.Input != ref {
		return result, nil, remoteDirectoryConflict("destination directory receipt does not match the captured Deploy")
	}
	result = keyvalue.Versioned[RemoteApplied]{Record: record, Revision: value.ModRevision, ReadRevision: revision}
	return result, append(guards, keyvalue.Condition{Key: key, ModRevision: value.ModRevision}), nil
}

func decodeRemoteApplied(raw []byte) (RemoteApplied, error) {
	if len(raw) > 4096 {
		return RemoteApplied{}, remoteDirectoryConflict("destination directory receipt is invalid")
	}
	record, err := recordcodec.Decode[RemoteApplied](raw, "remote_environment_directory_applied")
	if err != nil {
		return RemoteApplied{}, err
	}
	if record.Scope.Validate() != nil || record.Scope.TenantID == "" || record.Scope.EnvironmentID == "" ||
		ids.Validate(ids.KindService, record.ServiceID) != nil || record.Executor.Validate() != nil ||
		record.Executor.Executor != workexecution.Agent || record.ProcessGeneration == [16]byte{} ||
		ids.Validate(ids.KindTask, record.TaskID) != nil || ids.Validate(ids.KindWorkItem, record.WorkItemID) != nil ||
		ids.Validate(ids.KindAttempt, record.AttemptID) != nil || record.Input.Validate() != nil ||
		record.Evidence.Validate() != nil || !recordcodec.IsCanonicalUTC(record.ObservedAt) {
		return RemoteApplied{}, remoteDirectoryConflict("destination directory receipt is invalid")
	}
	return record, nil
}
