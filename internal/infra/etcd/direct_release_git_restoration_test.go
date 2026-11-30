package etcd

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/publicingress"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestGitReleaseRestorationRequiresExactTerminalEdgeReport(t *testing.T) {
	now := time.Now().UTC()
	hold := publicingress.GitRefreshReservation{
		Source: ingressexecution.Receipt{
			RuntimeID: strings.Repeat("a", 64), Revision: 1, Digest: "sha256:" + strings.Repeat("b", 64),
		},
		Manifest: ingressexecution.PrivateEdgeObservation{Generation: 1, Digest: "sha256:" + strings.Repeat("c", 64)},
	}
	firstResult := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("d", 64)}
	for _, direction := range []workexecution.Direction{workexecution.Forward, workexecution.Recovery} {
		t.Run(string(direction), func(t *testing.T) {
			attempt := workexecution.Attempt{
				ID: ids.New(
					ids.KindAttempt,
				), TaskID: ids.New(ids.KindTask), WorkItemID: ids.New(ids.KindWorkItem), Number: 1,
				Executor: workexecution.Identity{
					Executor: workexecution.Agent, HostID: ids.New(ids.KindHost), AgentID: ids.New(ids.KindAgent), Generation: 1,
				},
				Input: firstResult, Direction: direction, AssignedAt: now, Deadline: now.Add(time.Minute), StartedAt: &now,
			}
			result, err := ingressexecution.ResultReference(attempt, ingressexecution.Report{
				Result: ingressexecution.Restored, Receipt: &hold.Source, PrivateEdge: &hold.Manifest,
			})
			if err != nil {
				t.Fatal(err)
			}
			item := workexecution.Item{
				Outcome:   workexecution.Failed,
				UpdatedAt: now,
				Cleanup:   workexecution.CleanupNone,
				Result:    &result,
			}
			attempt.Outcome, attempt.FinishedAt, attempt.Result = workexecution.Failed, &now, &result
			if direction == workexecution.Recovery {
				item.Cleanup, item.Result, item.CleanupResult = workexecution.CleanupComplete, &firstResult, &result
				attempt.Outcome = workexecution.Succeeded
			}
			if !matchesGitRefreshRestoredAttempt(item, attempt, hold.Source, hold.Manifest) {
				t.Fatal("exact restored edge was not eligible")
			}
			changed := hold
			changed.Manifest.Generation++
			if matchesGitRefreshRestoredAttempt(item, attempt, changed.Source, changed.Manifest) {
				t.Fatal("different edge manifest was accepted")
			}
			changed = hold
			changed.Source.Revision++
			if matchesGitRefreshRestoredAttempt(item, attempt, changed.Source, changed.Manifest) {
				t.Fatal("different edge receipt was accepted")
			}
			item.UpdatedAt = now.Add(time.Second)
			if matchesGitRefreshRestoredAttempt(item, attempt, hold.Source, hold.Manifest) {
				t.Fatal("result from an earlier settlement was accepted")
			}
			stagedManifest := hold.Manifest
			stagedManifest.Generation++
			stagedEvidence, err := ingressexecution.ResultReference(attempt, ingressexecution.Report{
				Result: ingressexecution.Restored, Receipt: &hold.Source, PrivateEdge: &stagedManifest,
			})
			if err != nil {
				t.Fatal(err)
			}
			item.UpdatedAt, item.ID, item.Input = now, attempt.WorkItemID, &firstResult
			attempt.Result = &stagedEvidence
			if direction == workexecution.Recovery {
				item.CleanupResult = &stagedEvidence
			} else {
				item.Result = &stagedEvidence
			}
			staged := publicingress.GitRefreshStagedRestoration{
				WorkID: item.ID, AttemptID: attempt.ID, AttemptNumber: attempt.Number,
				Input: firstResult, Evidence: stagedEvidence,
			}
			if !matchesGitRefreshStagedAttempt(item, attempt, staged) ||
				!matchesGitRefreshRestoredAttempt(item, attempt, hold.Source, stagedManifest) ||
				matchesGitRefreshRestoredAttempt(item, attempt, hold.Source, hold.Manifest) {
				t.Fatal("staged restoration did not bind native Work to the actual manifest")
			}
			staged.Evidence = result
			if matchesGitRefreshStagedAttempt(item, attempt, staged) {
				t.Fatal("staged restoration accepted the prior result")
			}
			for _, outcome := range []workexecution.Outcome{workexecution.Cancelled, workexecution.Superseded} {
				item.Outcome = outcome
				if direction == workexecution.Forward {
					attempt.Outcome = workexecution.Failed
					if matchesGitRefreshRestoredAttempt(item, attempt, hold.Source, stagedManifest) {
						t.Fatal("accepted a forward result for a different outcome")
					}
					attempt.Outcome = outcome
				}
				if !matchesGitRefreshRestoredAttempt(item, attempt, hold.Source, stagedManifest) {
					t.Fatalf("exact restoration after %s was rejected", outcome)
				}
			}
			item.Outcome = workexecution.Succeeded
			if matchesGitRefreshRestoredAttempt(item, attempt, hold.Source, stagedManifest) {
				t.Fatal("accepted a successful edge Work as failed-and-restored")
			}
		})
	}
}

func TestGitReleaseRestorationRetainsNativeNoStartSettlement(t *testing.T) {
	ctx := t.Context()
	store := &releaseRenderInputTestStore{memoryTaskStore: newMemoryTaskStore()}
	ledger := &ReleaseLedger{store: store}
	queue, err := workqueue.NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Now().UTC()
	result := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("d", 64)}
	task := workexecution.Task{
		ID: ids.New(ids.KindTask), Action: workexecution.ActionDeploy, Actor: workexecution.OperatorActor,
		TargetID: ids.New(ids.KindService), Intent: result, FirstFailure: &result,
		CreatedAt: at, UpdatedAt: at, Deadline: at.Add(time.Minute), PublicationComplete: true, ExpectedItems: 3,
		Progress: workexecution.Progress{Waiting: 1, Failed: 1, Succeeded: 1},
	}
	host, origin := ids.New(ids.KindHost), ids.New(ids.KindHost)
	dependency := workexecution.Item{
		ID: ids.New(ids.KindWorkItem), TaskID: task.ID, Operation: workexecution.PrivateOrigin,
		TargetID:  ids.New(ids.KindRoute),
		Placement: workexecution.Placement{Executor: workexecution.Agent, HostID: origin},
		Claims:    []workexecution.Claim{{HostID: origin, ScopeID: origin}},
		Phase:     workexecution.Waiting, Wait: &workexecution.Wait{Reason: workexecution.WaitInput},
		Cleanup: workexecution.CleanupNone, CreatedAt: at, UpdatedAt: at, Deadline: task.Deadline,
	}
	failed, err := workexecution.SettleUnstarted(dependency, workexecution.Completion{
		Outcome: workexecution.Failed, Evidence: result, EffectsSettled: true,
	}, at)
	if err != nil {
		t.Fatal(err)
	}
	edge := workexecution.Item{
		ID: ids.New(ids.KindWorkItem), TaskID: task.ID, Operation: workexecution.PublicIngress, TargetID: host,
		Placement: workexecution.Placement{Executor: workexecution.Agent, HostID: host},
		Claims:    []workexecution.Claim{{HostID: host, ScopeID: host}}, Dependencies: []string{dependency.ID},
		Phase: workexecution.Waiting, Wait: &workexecution.Wait{Reason: workexecution.WaitInput},
		Cleanup: workexecution.CleanupNone, CreatedAt: at, UpdatedAt: at, Deadline: task.Deadline,
	}
	view := workqueue.View{
		Task: workqueue.TaskSnapshot{Task: task, Revision: 1},
		Item: workqueue.ItemSnapshot{Item: edge, Revision: 1}, ReadRevision: 1,
	}
	change, err := workqueue.PrepareInputDependencyFailure(view, workqueue.ItemSnapshot{
		Item: failed, Revision: 1,
	}, at)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Transact(ctx, nil, change.Mutations); err != nil {
		t.Fatal(err)
	}
	settlementKey := workqueue.InputSettlementKey(edge.ID)
	var receipt []byte
	for _, mutation := range change.Mutations {
		switch mutation.Key {
		case workqueue.TaskKey(task.ID):
			view.Task.Task, err = workqueue.DecodeTask(mutation.Value)
		case workqueue.ItemKey(edge.ID):
			view.Item.Item, err = workqueue.DecodeItem(mutation.Value)
		case settlementKey:
			receipt = mutation.Value
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	revision := store.currentRevision()
	view.ReadRevision, view.Item.Revision, view.Task.Revision = revision, revision, revision
	stateGuard := keyvalue.Condition{Key: publicingress.Key(host), ModRevision: revision}
	proof, err := loadGitRefreshNoAttempt(
		ctx,
		ledger,
		queue,
		view,
		publicingress.State{},
		[]keyvalue.Condition{stateGuard},
	)
	if err != nil {
		t.Fatal(err)
	}
	if proof.noStart == nil || proof.noStart.TaskID != task.ID || proof.noStart.WorkItemID != edge.ID ||
		proof.noStart.AttemptID != "" || proof.noStart.Result != *view.Item.Item.Result || proof.restored.Revision != 0 ||
		proof.noStart.Outcome != workexecution.Failed || !proof.noStart.SettledAt.Equal(at) ||
		len(proof.conditions) != 2 || proof.conditions[0] != stateGuard ||
		proof.conditions[1] != (keyvalue.Condition{Key: settlementKey, ModRevision: revision}) {
		t.Fatalf("native no-start authority was lost: %#v", proof)
	}
	if view.ReadRevision, err = store.Put(ctx, settlementKey, receipt); err != nil {
		t.Fatal(err)
	}
	if _, err := loadGitRefreshNoAttempt(ctx, ledger, queue, view, publicingress.State{}, nil); err == nil {
		t.Fatal("accepted a no-start receipt rewritten after Work settlement")
	}
}
