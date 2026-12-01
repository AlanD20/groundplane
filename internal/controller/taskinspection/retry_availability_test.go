package taskinspection

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/workdispatch"
	"github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestTaskDetailIncludesSettledFailureWithoutRetryAuthority(t *testing.T) {
	ctx := t.Context()
	at := time.Now().UTC().Truncate(time.Second).Add(-time.Minute)
	evidence := func(character string) workexecution.Input {
		return workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat(character, 64)}
	}
	input, failed, cleaned := evidence("a"), evidence("b"), evidence("c")
	task := workexecution.Task{
		ID: ids.New(ids.KindTask), Action: workexecution.ActionDeploy,
		Actor: workexecution.OperatorActor, TargetID: ids.New(ids.KindService),
		Scope: workexecution.Scope{TenantID: ids.New(ids.KindTenant), ProjectID: ids.New(ids.KindProject),
			EnvironmentID: ids.New(ids.KindEnvironment)},
		Intent: input, CreatedAt: at, UpdatedAt: at.Add(time.Second), Deadline: at.Add(time.Hour),
		ExpectedItems: 1, PublicationComplete: true, Outcome: workexecution.Failed, FirstFailure: &failed,
		Progress: workexecution.Progress{Failed: 1},
	}
	item := workexecution.Item{
		ID: ids.New(
			ids.KindWorkItem,
		), TaskID: task.ID, Operation: workexecution.Environment, TargetID: task.Scope.EnvironmentID,
		Placement: workexecution.Placement{Executor: workexecution.Agent, HostID: ids.New(ids.KindHost)},
		Claims:    []workexecution.Claim{{ScopeID: task.Scope.EnvironmentID}},
		Phase:     workexecution.Settled, Outcome: workexecution.Failed, AttemptNumber: 2,
		Cleanup: workexecution.CleanupComplete, Result: &failed, FirstFailure: &failed, FirstFailureAttempt: 1,
		CleanupResult: &cleaned, Input: &input, CreatedAt: at, UpdatedAt: task.UpdatedAt, Deadline: task.Deadline,
	}
	before, after := at, task.UpdatedAt
	forward := workexecution.Attempt{
		ID: ids.New(ids.KindAttempt), TaskID: task.ID, WorkItemID: item.ID, Number: 1,
		Executor: workexecution.Identity{Executor: workexecution.Agent, HostID: item.Placement.HostID,
			AgentID: ids.New(ids.KindAgent), Generation: 1},
		Input: input, Direction: workexecution.Forward, Outcome: workexecution.Failed, Result: &failed,
		AssignedAt: before, Deadline: task.Deadline, StartedAt: &before, FinishedAt: &after,
	}
	recovery := forward
	recovery.ID, recovery.Number, recovery.Direction = ids.New(ids.KindAttempt), 2, workexecution.Recovery
	recovery.Executor.Generation++
	recovery.Outcome, recovery.Result = workexecution.Succeeded, &cleaned
	store := &retryDetailStore{values: make(map[string]keyvalue.KeyValue)}
	put := func(key string, value []byte, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		store.values[key] = keyvalue.KeyValue{Key: key, ModRevision: 1, Value: value}
	}
	raw, err := workqueue.EncodeTask(task)
	put(workqueue.TaskKey(task.ID), raw, err)
	raw, err = workqueue.EncodeItem(item)
	put(workqueue.ItemKey(item.ID), raw, err)
	raw, err = recordcodec.Encode("execution_owner", workqueue.ClaimOwner{TaskID: task.ID, WorkItemID: item.ID})
	put(workqueue.TaskItemKey(task.ID, item.ID), raw, err)
	for _, attempt := range []workexecution.Attempt{forward, recovery} {
		raw, err = workqueue.EncodeAttempt(attempt)
		put(workqueue.AttemptKey(attempt.ID), raw, err)
		raw, err = recordcodec.Encode("execution_slot",
			workqueue.Slot{TaskID: task.ID, WorkItemID: item.ID, AttemptID: attempt.ID})
		put(workqueue.AttemptIndexKey(item.ID, attempt.Number), raw, err)
	}
	queue, err := workqueue.NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	hierarchy, err := etcd.NewHierarchyDeletionRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	denied := errs.New(errs.KindTaskNotRetryable, "The captured remote placement is no longer current.")
	owner := &retryDetailOwner{err: denied}
	retries, err := workdispatch.NewRetries(queue, []workdispatch.RetryRegistration{
		{Operation: workexecution.Environment, Owner: owner},
	})
	if err != nil {
		t.Fatal(err)
	}
	service := &Service{queue: queue, hierarchy: hierarchy, retries: retries}
	detail, err := service.WorkPage(ctx, task.ID, "", 25, 0)
	if err != nil || len(detail.Work) != 1 {
		t.Fatalf("inspect failed remote work: %v", err)
	}
	work := detail.Work[0]
	if work.ID != item.ID || work.OriginalFailure == nil || work.OriginalFailure.ID != forward.ID ||
		work.Outcome != workexecution.Failed || work.Cleanup != workexecution.CleanupComplete ||
		work.Retry.Allowed || !strings.Contains(work.Retry.Reason, "captured remote placement") {
		t.Fatalf("detail lost historical failure or granted new forward authority: %+v", work)
	}
	change, err := retries.Prepare(ctx, task.ID, item.ID, 2, nil, time.Now().UTC())
	if !errors.Is(err, denied) || len(change.Conditions) != 0 || len(change.Mutations) != 0 {
		t.Fatalf("stale placement received a retry preparation: %+v, %v", change, err)
	}
	unexpected := errs.New(errs.KindStateConflict, "incomplete authority snapshot")
	owner.err = unexpected
	if _, err := service.WorkPage(ctx, task.ID, "", 25, 0); !errors.Is(err, unexpected) {
		t.Fatalf("unexpected state conflict was hidden: %v", err)
	}
}

type retryDetailOwner struct{ err error }

func (owner *retryDetailOwner) PrepareWorkRetry(context.Context, workqueue.TaskSnapshot, workqueue.ItemSnapshot,
	workqueue.AttemptSnapshot, int64, time.Time,
) (workqueue.Change, error) {
	return workqueue.Change{}, owner.err
}

type retryDetailStore struct {
	keyvalue.Store // No write or measurement method is authorized by this fixture.
	values         map[string]keyvalue.KeyValue
}

func (store *retryDetailStore) GetMany(
	_ context.Context,
	request keyvalue.GetManyRequest,
) (*keyvalue.GetManyResult, error) {
	result := &keyvalue.GetManyResult{
		ReadRevision:     1,
		ResponseRevision: 1,
		Values:           make([]*keyvalue.KeyValue, len(request.Keys)),
	}
	for index, key := range request.Keys {
		if value, ok := store.values[key]; ok {
			value.Value = slices.Clone(value.Value)
			result.Values[index] = &value
		}
	}
	return result, nil
}

func (store *retryDetailStore) Range(_ context.Context, request keyvalue.RangeRequest) (*keyvalue.RangeResult, error) {
	result := &keyvalue.RangeResult{ReadRevision: 1, ResponseRevision: 1}
	for key, value := range store.values {
		if strings.HasPrefix(key, request.Prefix) && key > request.StartExclusive {
			value.Value = slices.Clone(value.Value)
			result.Values = append(result.Values, value)
		}
	}
	return result, nil
}
