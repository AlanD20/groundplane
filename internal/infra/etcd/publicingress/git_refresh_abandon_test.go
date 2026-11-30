package publicingress

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestGitRefreshAbandonmentRequiresDurableNeverAssignedWork(t *testing.T) {
	for _, scenario := range []string{"unstarted", "Release assigned", "edge staged", "edge assigned"} {
		t.Run(scenario, func(t *testing.T) {
			state, hold, _ := gitRefreshFixture(t)
			state.GitRefresh = &hold
			finished := gitRefreshTerminalWork(state, hold)
			release, edge := finished.Items[0].Item, finished.Items[1].Item
			switch scenario {
			case "Release assigned":
				release.AttemptNumber = 1
			case "edge staged":
				edge.Input = &finished.Task.Task.Intent
			case "edge assigned":
				edge.AttemptNumber, edge.Input = 1, &finished.Task.Task.Intent
			}
			store := &gitRefreshStore{revision: finished.ReadRevision, records: map[string]*keyvalue.KeyValue{}}
			populate := func(key string, revision int64, raw []byte, err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
				store.records[key] = &keyvalue.KeyValue{Key: key, Value: raw, ModRevision: revision}
			}
			raw, err := recordcodec.Encode(stateKind, state)
			populate(Key(state.HostID), state.Revision, raw, err)
			raw, err = workqueue.EncodeTask(finished.Task.Task)
			populate(workqueue.TaskKey(hold.TaskID), finished.Task.Revision, raw, err)
			raw, err = workqueue.EncodeItem(release)
			populate(workqueue.ItemKey(release.ID), finished.Items[0].Revision, raw, err)
			raw, err = workqueue.EncodeItem(edge)
			itemKey := workqueue.ItemKey(edge.ID)
			populate(itemKey, finished.Items[1].Revision, raw, err)
			repository := NewRepository(store)
			change, abandoned, err := repository.PrepareGitRefreshAbandonment(t.Context(), state.HostID, hold, finished,
				release.ID, edge.ID)
			if err != nil || abandoned != (scenario == "unstarted") {
				t.Fatalf("wrong abandonment decision: eligible=%t, err=%v", abandoned, err)
			}
			if !abandoned {
				return
			}
			store.records[itemKey].ModRevision++
			if result, err := store.Transact(t.Context(), change.Conditions, change.Mutations); err != nil ||
				result.Succeeded {
				t.Fatalf("changed edge work allowed stale abandonment: %v", err)
			}
			store.records[itemKey].ModRevision--
			if result, err := store.Transact(t.Context(), change.Conditions, change.Mutations); err != nil ||
				!result.Succeeded {
				t.Fatalf("commit abandonment: %v", err)
			}
			current, err := repository.ReadAt(t.Context(), state.HostID, store.revision)
			if err != nil || current.GitRefresh != nil || !hold.MatchesSource(current) {
				t.Fatalf("abandonment did not preserve the incumbent: %v", err)
			}
		})
	}
}

func gitRefreshTerminalWork(state State, hold GitRefreshReservation) workqueue.FinishedWork {
	now := time.Now().UTC().Truncate(time.Second)
	input := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)}
	task := workexecution.Task{
		ID: hold.TaskID, Actor: workexecution.OperatorActor, Action: workexecution.ActionDeploy, TargetID: hold.ServiceID,
		Scope: workexecution.Scope{
			TenantID: ids.New(ids.KindTenant), ProjectID: ids.New(ids.KindProject), EnvironmentID: hold.EnvironmentID,
		},
		Intent: input, AcceptedIntent: &input, After: []string{ids.New(ids.KindTask)},
		CreatedAt: now, UpdatedAt: now, Deadline: now.Add(time.Hour), ExpectedItems: 2,
		PublicationComplete: true, Progress: workexecution.Progress{Cancelled: 2},
	}
	release := workexecution.Item{
		ID: ids.New(ids.KindWorkItem), TaskID: task.ID, TargetID: hold.ServiceID, Operation: workexecution.Release,
		Placement: workexecution.Placement{Executor: workexecution.Agent, HostID: hold.SourceHostID},
		Claims:    []workexecution.Claim{{HostID: hold.SourceHostID, ScopeID: hold.EnvironmentID}},
		Input:     &input, Phase: workexecution.Settled, Outcome: workexecution.Cancelled, Cleanup: workexecution.CleanupNone,
		Result: &input, ForwardRevoked: true, CreatedAt: now, UpdatedAt: now, Deadline: task.Deadline,
	}
	edge := release
	edge.ID, edge.TargetID, edge.Operation = ids.New(ids.KindWorkItem), state.HostID, workexecution.PublicIngress
	edge.Placement.HostID = state.HostID
	edge.Dependencies = []string{release.ID}
	edge.Claims = []workexecution.Claim{{HostID: state.HostID, ScopeID: state.HostID}}
	edge.Input = nil
	return workqueue.FinishedWork{
		ReadRevision: 20, Task: workqueue.TaskSnapshot{Task: task, Revision: 20},
		Items: []workqueue.ItemSnapshot{{Item: release, Revision: 19}, {Item: edge, Revision: 20}},
	}
}
