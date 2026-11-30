package remoteimage

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/remotefetch"
	"github.com/AlanD20/groundplane/internal/common/remotehost"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/remoteimages"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestStartedGitFetchUsesExactExecutorAcrossEnrollmentAndProcessGenerations(t *testing.T) {
	peer := remotehost.Identity{HostID: ids.New(ids.KindHost), AgentID: ids.New(ids.KindAgent), Generation: 3}
	executor := workexecution.Identity{
		Executor: workexecution.Agent, HostID: peer.HostID, AgentID: peer.AgentID, Generation: 14,
	}
	plan := remoteimages.Plan{TaskID: ids.New(ids.KindTask), Executor: executor}
	now := time.Now().UTC().Add(-time.Minute)
	deadline := now.Add(5 * time.Minute)
	input := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)}
	work := workexecution.Item{
		ID: ids.DeriveAt(ids.KindWorkItem, now, plan.TaskID, remotefetch.Kind), TaskID: plan.TaskID,
		Operation: workexecution.RemoteImage, TargetID: peer.HostID,
		Placement: workexecution.Placement{Executor: workexecution.Agent, HostID: peer.HostID},
		Claims:    []workexecution.Claim{{HostID: peer.HostID, ScopeID: peer.HostID}},
		Input:     &input, Phase: workexecution.Ready, Cleanup: workexecution.CleanupNone,
		CreatedAt: now, UpdatedAt: now, Deadline: deadline,
	}
	work, attempt, err := workexecution.Assign(
		work, executor, ids.New(ids.KindAttempt), workexecution.Forward, now, deadline,
	)
	if err != nil {
		t.Fatal(err)
	}
	work, attempt, err = workexecution.Start(work, attempt, now)
	if err != nil {
		t.Fatal(err)
	}
	task := workexecution.Task{
		ID: plan.TaskID, Actor: workexecution.OperatorActor, Action: workexecution.ActionFetch,
		TargetID: peer.HostID, Intent: input, CreatedAt: now, UpdatedAt: now, Deadline: deadline,
		ExpectedItems: 1, PublicationComplete: true, Progress: workexecution.Progress{Running: 1},
	}
	store := &startedGitStore{values: make(map[string][]byte)}
	put := func(key string, value []byte, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		store.values[key] = value
	}
	taskRecord, err := workqueue.EncodeTask(task)
	put(workqueue.TaskKey(task.ID), taskRecord, err)
	itemRecord, err := workqueue.EncodeItem(work)
	put(workqueue.ItemKey(work.ID), itemRecord, err)
	attemptRecord, err := workqueue.EncodeAttempt(attempt)
	put(workqueue.AttemptKey(attempt.ID), attemptRecord, err)
	owner, err := recordcodec.Encode("execution_owner", workqueue.ClaimOwner{TaskID: task.ID, WorkItemID: work.ID})
	put(workqueue.TaskItemKey(task.ID, work.ID), owner, err)
	live := workqueue.ExecutorRecord{
		Identity: executor, ProcessGeneration: [16]byte{1}, Ready: true, Capacity: 1, MaxConcurrentTasks: 1,
		MaxParallelOperationsPerTask: 1, Operations: []workexecution.Operation{workexecution.RemoteImage},
	}
	liveRecord, err := workqueue.EncodeExecutor(live)
	put(workqueue.ExecutorKey(executor), liveRecord, err)
	queue, err := workqueue.NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	service := Service{queue: queue}
	view, err := service.readStartedGitFetch(t.Context(), plan, 10)
	if err != nil || view.Attempt.Attempt.ID != attempt.ID {
		t.Fatalf("exact running executor did not authorize its attempt: %v", err)
	}
	plan.Executor.Generation = peer.Generation
	if _, err := service.readStartedGitFetch(t.Context(), plan, 10); err == nil {
		t.Fatal("credential cohort generation was accepted as an executor generation")
	}
}

type startedGitStore struct {
	workqueue.Store
	values map[string][]byte
}

func (store *startedGitStore) GetMany(
	_ context.Context, request keyvalue.GetManyRequest,
) (*keyvalue.GetManyResult, error) {
	result := &keyvalue.GetManyResult{ReadRevision: 10, Values: make([]*keyvalue.KeyValue, len(request.Keys))}
	for i, key := range request.Keys {
		if value, exists := store.values[key]; exists {
			result.Values[i] = &keyvalue.KeyValue{Key: key, Value: bytes.Clone(value), ModRevision: 9}
		}
	}
	return result, nil
}
