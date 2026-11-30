package publicingress

import (
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestGitRefreshRestoredFinishRequiresExactRecovery(t *testing.T) {
	for _, compensation := range []bool{false, true} {
		name := "native recovery"
		if compensation {
			name = "compensation"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			state, hold, pending := gitRefreshFixture(t)
			state.GitRefresh = &hold
			finished, attempt := gitRestoredFinishFixture(state, hold, compensation)
			task := finished.Task.Task
			store := &gitRefreshStore{revision: finished.ReadRevision, records: make(map[string]*keyvalue.KeyValue)}
			var proof []keyvalue.Condition
			put := func(key string, revision int64, payload []byte, err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
				proof = append(proof, keyvalue.Condition{Key: key, ModRevision: revision})
				store.records[key] = &keyvalue.KeyValue{Key: key, Value: payload, ModRevision: revision}
			}
			raw, err := recordcodec.Encode(stateKind, state)
			put(Key(state.HostID), state.Revision, raw, err)
			raw, err = workqueue.EncodeTask(task)
			put(workqueue.TaskKey(task.ID), finished.Task.Revision, raw, err)
			for _, member := range finished.Items {
				raw, err = workqueue.EncodeItem(member.Item)
				put(workqueue.ItemKey(member.Item.ID), member.Revision, raw, err)
			}
			const runtimeKey = "/test/predecessor-runtime"
			put(runtimeKey, 15, []byte(hold.SourceReleaseID), nil)
			raw, err = workqueue.EncodeAttempt(attempt)
			attemptKey := workqueue.AttemptKey(attempt.ID)
			put(attemptKey, 18, raw, err)
			repository := NewRepository(store)
			if _, err := repository.PrepareGitRefreshRestoredFinish(ctx, state.HostID, hold, finished, proof[:len(proof)-1]); err == nil {
				t.Fatal("released edge without its latest workload recovery attempt")
			}
			original := store.records[attemptKey].Value
			attempt.Outcome = workexecution.Failed
			store.records[attemptKey].Value, err = workqueue.EncodeAttempt(attempt)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := repository.PrepareGitRefreshRestoredFinish(ctx, state.HostID, hold, finished, proof); err == nil {
				t.Fatal("released edge without successful restoration")
			}
			store.records[attemptKey].Value = original
			staged := gitRestoredFinishStagedState(t, state, pending, attempt)
			if !staged.MatchesGitRefreshStagedRestoration(hold) {
				t.Fatal("fixture does not represent the staged transport observation")
			}
			stateKey := Key(state.HostID)
			originalState := store.records[stateKey].Value
			store.records[stateKey].Value, err = recordcodec.Encode(stateKind, staged)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := repository.PrepareGitRefreshRestoredFinish(ctx, state.HostID, hold, finished, proof); err == nil {
				t.Fatal("released the hold while a staged edge manifest remained")
			}
			store.records[stateKey].Value = originalState
			change, err := repository.PrepareGitRefreshRestoredFinish(ctx, state.HostID, hold, finished, proof)
			if err != nil {
				t.Fatal(err)
			}
			complete, err := workexecution.CompleteTask(task, task.UpdatedAt, task.UpdatedAt.Add(time.Hour))
			if err != nil {
				t.Fatal(err)
			}
			raw, err = workqueue.EncodeTask(complete)
			if err != nil {
				t.Fatal(err)
			}
			change.Mutations = append(
				change.Mutations,
				keyvalue.Mutation{Type: keyvalue.MutationPut, Key: workqueue.TaskKey(task.ID), Value: raw},
			)
			store.records[runtimeKey].ModRevision++
			if result, err := store.Transact(ctx, change.Conditions, change.Mutations); err != nil || result.Succeeded {
				t.Fatalf("changed workload recovery proof still released edge: %v", err)
			}
			store.records[runtimeKey].ModRevision--
			if result, err := store.Transact(ctx, change.Conditions, change.Mutations); err != nil ||
				!result.Succeeded {
				t.Fatalf("commit exact failed finish: %v", err)
			}
			current, err := repository.ReadAt(ctx, state.HostID, store.revision)
			if err != nil || current.GitRefresh != nil || !hold.MatchesSource(current) ||
				!sameGitRefreshPublication(state.Applied, current.Applied) {
				t.Fatalf("failed finish changed the incumbent edge: %v", err)
			}
		})
	}
}

func gitRestoredFinishStagedState(
	t *testing.T,
	state State,
	pending *Publication,
	attempt workexecution.Attempt,
) State {
	t.Helper()
	state.Pending = pending
	digest, err := state.PendingPlan().SHA256()
	if err != nil {
		t.Fatal(err)
	}
	pending.ReviewToken = digest
	actual, err := pending.PrivateEdge.Manifest.Observation()
	if err != nil {
		t.Fatal(err)
	}
	state.GitStagedRestoration = &GitRefreshStagedRestoration{
		Publication: *pending, WorkID: attempt.WorkItemID, AttemptID: attempt.ID, AttemptNumber: attempt.Number,
		Input: workexecution.Input{ID: attempt.Input.ID, SHA256: digest}, Evidence: *attempt.Result,
	}
	state.Pending, state.PrivateEdge = nil, &actual
	state.LastIssued, state.LastFailedTaskID = pending.Revision, pending.TaskID
	return state
}

func gitRestoredFinishFixture(state State, hold GitRefreshReservation, compensation bool,
) (workqueue.FinishedWork, workexecution.Attempt) {
	finished := gitRefreshTerminalWork(state, hold)
	task, release, edge := finished.Task.Task, finished.Items[0].Item, finished.Items[1].Item
	task.ExpectedItems = 4
	task.Progress = workexecution.Progress{Cancelled: 2, Succeeded: 2}
	origin := release
	origin.ID, origin.Operation, origin.TargetID = ids.New(
		ids.KindWorkItem,
	), workexecution.PrivateOrigin, hold.Routes[0].RouteID
	origin.Outcome, origin.ForwardRevoked = workexecution.Succeeded, false
	edge.ID = workexecution.GitRefreshEdgeWorkID(task)
	edge.Dependencies = append(edge.Dependencies, origin.ID)
	restoration := release
	restoration.ID, restoration.Operation = workexecution.GitReleaseRestorationWorkID(
		task,
	), workexecution.ReleaseRestoration
	restoration.Outcome, restoration.ForwardRevoked, restoration.Input = workexecution.Succeeded, false, nil
	restoration.Claims = []workexecution.Claim{
		{ScopeID: hold.EnvironmentID}, {HostID: hold.SourceHostID, ScopeID: hold.EnvironmentID},
		{ScopeID: hold.ServiceID}, {HostID: hold.SourceHostID, ScopeID: hold.ServiceID},
	}
	proved, direction := &release, workexecution.Recovery
	if compensation {
		direction, proved = workexecution.Forward, &restoration
		task.Progress = workexecution.Progress{Cancelled: 1, Succeeded: 3}
		release.Outcome, release.ForwardRevoked = workexecution.Succeeded, false
		restoration.Input = release.Input
	} else {
		release.Cleanup, release.CleanupResult = workexecution.CleanupComplete, release.Result
	}
	proved.AttemptNumber = 1
	now := task.UpdatedAt
	attempt := workexecution.Attempt{
		ID: ids.New(ids.KindAttempt), TaskID: task.ID, WorkItemID: proved.ID, Number: 1, Input: *proved.Input,
		Executor: workexecution.Identity{
			Executor: workexecution.Agent, AgentID: ids.New(ids.KindAgent), HostID: hold.SourceHostID, Generation: 1,
		},
		Direction: direction, AssignedAt: now, StartedAt: &now, FinishedAt: &now, Deadline: task.Deadline,
		Outcome: workexecution.Succeeded, Result: proved.Result,
	}
	finished.Task.Task = task
	finished.Items = []workqueue.ItemSnapshot{
		{
			Item:     release,
			Revision: 18,
		}, {Item: origin, Revision: 18}, {Item: edge, Revision: 19}, {Item: restoration, Revision: 19},
	}
	return finished, attempt
}
