package remoteagentplatform

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestRemoteServiceRemovalNeedsTheAcknowledgedRuntimeHost(t *testing.T) {
	now := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	host := ids.New(ids.KindHost)
	record := workqueue.ExecutorRecord{
		Identity: workexecution.Identity{
			Executor: workexecution.Agent,
			HostID:   host,
			AgentID:  ids.New(ids.KindAgent),
		},
		ProcessGeneration: [16]byte{1}, Capacity: 1, MaxConcurrentTasks: 1, MaxParallelOperationsPerTask: 1,
		Operations: remoteWorkOperations(),
	}
	change, registered, err := workqueue.PrepareRegistration(workqueue.ExecutorSnapshot{}, record)
	if err != nil {
		t.Fatal(err)
	}
	keyvalue.ClearMutationValues(change.Mutations)
	registered.Ready = true
	item := workexecution.Item{
		ID: ids.New(ids.KindWorkItem), TaskID: ids.New(ids.KindTask), TargetID: ids.New(ids.KindService),
		Placement: workexecution.Placement{Executor: workexecution.Agent, HostID: host},
		Operation: workexecution.ServiceRemoval, Phase: workexecution.Ready, Cleanup: workexecution.CleanupNone,
		Input:     &workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)},
		CreatedAt: now, UpdatedAt: now, Deadline: now.Add(time.Minute),
	}
	item.Claims = []workexecution.Claim{{ScopeID: item.TargetID}}
	task := workexecution.Task{
		ID: item.TaskID, Actor: workexecution.OperatorActor, Action: workexecution.ActionRemove, TargetID: item.TargetID,
		Intent: *item.Input, CreatedAt: now, UpdatedAt: now, Deadline: item.Deadline,
		ExpectedItems: 1, PublicationComplete: true, Progress: workexecution.Progress{Ready: 1},
	}
	request := workqueue.Assignment{
		ReadRevision: 1, QueueRevision: 1, AttemptID: ids.New(ids.KindAttempt), Direction: workexecution.Forward,
		At: now.Add(time.Second), Deadline: item.Deadline,
		Task: workqueue.TaskSnapshot{Task: task, Revision: 1}, Item: workqueue.ItemSnapshot{Item: item, Revision: 1},
		Executor: workqueue.ExecutorSnapshot{Record: registered, Revision: 1},
		Claims:   []workqueue.ClaimSnapshot{{Claim: item.Claims[0]}},
	}
	change, attempt, err := workqueue.PrepareAssignment(request)
	if err != nil {
		t.Fatalf("remote Agent on the acknowledged Host could not take removal: %v", err)
	}
	defer keyvalue.ClearMutationValues(change.Mutations)
	wire, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		t.Fatal(err)
	}
	if decoded, err := workexecution.DecodeAgentAttempt(wire, registered.Identity); err != nil ||
		decoded.Input != *item.Input || decoded.WorkItemID != item.ID {
		t.Fatalf("authenticated assignment lost its captured removal authority: %v", err)
	}

	foreign := registered.Identity
	foreign.HostID, foreign.AgentID = ids.New(ids.KindHost), ids.New(ids.KindAgent)
	request.Executor.Record.Identity = foreign
	if _, _, err := workqueue.PrepareAssignment(request); err == nil {
		t.Fatal("foreign enrolled Agent was assigned the removal")
	}
	if _, err := workexecution.DecodeAgentAttempt(wire, foreign); err == nil {
		t.Fatal("remote write accepted an assignment for a different Host")
	}
}
