package publicingress

import (
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestGitRefreshStagedRestorationPreservesIncumbentAndActualManifest(t *testing.T) {
	ctx := t.Context()
	state, hold, pending := gitRefreshFixture(t)
	state.GitRefresh, state.Pending, state.LastIssued = &hold, pending, pending.Revision
	finished := gitRefreshTerminalWork(state, hold)
	task, item := finished.Task.Task, finished.Items[1].Item
	task.ExpectedItems = 3
	task.Progress = workexecution.Progress{Running: 1, Succeeded: 2}
	item.ID = workexecution.GitRefreshEdgeWorkID(task)
	item.Dependencies = append(item.Dependencies, ids.New(ids.KindWorkItem))
	item.Phase, item.Outcome, item.Result, item.ForwardRevoked = workexecution.Ready, "", nil, false
	digest, err := state.PendingPlan().SHA256()
	if err != nil {
		t.Fatal(err)
	}
	pending.ReviewToken = digest
	item.Input = &workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: digest}
	executor := workexecution.Identity{
		Executor: workexecution.Agent, HostID: state.HostID, AgentID: ids.New(ids.KindAgent), Generation: 1,
	}
	item, attempt, err := workexecution.Assign(item, executor, ids.New(ids.KindAttempt), workexecution.Forward,
		task.CreatedAt, task.Deadline)
	if err != nil {
		t.Fatal(err)
	}
	item, attempt, err = workexecution.Start(item, attempt, task.CreatedAt)
	if err != nil {
		t.Fatal(err)
	}
	observed, err := pending.PrivateEdge.Manifest.Observation()
	if err != nil {
		t.Fatal(err)
	}
	report := ingressexecution.Report{Result: ingressexecution.Restored, Receipt: &hold.Source, PrivateEdge: &observed}
	evidence, err := ingressexecution.ResultReference(attempt, report)
	if err != nil {
		t.Fatal(err)
	}
	guards := []keyvalue.Condition{
		{Key: workqueue.TaskKey(task.ID), ModRevision: 15},
		{Key: workqueue.ItemKey(item.ID), ModRevision: 15},
		{Key: workqueue.AttemptKey(attempt.ID), ModRevision: 15},
	}
	key := Key(state.HostID)
	raw, err := recordcodec.Encode(stateKind, state)
	if err != nil {
		t.Fatal(err)
	}
	store := &gitRefreshStore{revision: 15, records: map[string]*keyvalue.KeyValue{
		key: {Key: key, Value: raw, ModRevision: state.Revision},
	}}
	for _, guard := range guards {
		store.records[guard.Key] = &keyvalue.KeyValue{Key: guard.Key, ModRevision: guard.ModRevision}
	}
	repository := NewRepository(store)
	oldOnly := report
	oldOnly.PrivateEdge = &hold.Manifest
	if _, err := repository.PrepareGitRefreshStagedRestoration(ctx, state, task, item, attempt, oldOnly, evidence, guards); err == nil {
		t.Fatal("recorded partial restoration without evidence of a staged manifest")
	}
	if _, err := repository.PrepareGitRefreshStagedRestoration(ctx, state, task, item, attempt, report, evidence, guards[:2]); err == nil {
		t.Fatal("recorded partial restoration without the active attempt fence")
	}
	wrongEvidence := evidence
	wrongEvidence.ID = ids.New(ids.KindPlan)
	if _, err := repository.PrepareGitRefreshStagedRestoration(ctx, state, task, item, attempt, report, wrongEvidence, guards); err == nil {
		t.Fatal("recorded partial restoration with another attempt's evidence")
	}
	change, err := repository.PrepareGitRefreshStagedRestoration(
		ctx,
		state,
		task,
		item,
		attempt,
		report,
		evidence,
		guards,
	)
	if err != nil {
		t.Fatal(err)
	}
	if result, err := store.Transact(ctx, change.Conditions, change.Mutations); err != nil || !result.Succeeded {
		t.Fatalf("commit observed staged restoration: %v", err)
	}
	stored, err := repository.ReadAt(ctx, state.HostID, store.revision)
	if err != nil || stored.Active == nil || *stored.Active != *state.Active || stored.Applied == nil ||
		!sameGitRefreshPublication(stored.Applied, state.Applied) || stored.GitRefresh == nil ||
		!stored.GitRefresh.Equal(
			hold,
		) || stored.Pending != nil || stored.PrivateEdge == nil || *stored.PrivateEdge != observed {
		t.Fatalf("restored state did not preserve the original publication and actual manifest: %v", err)
	}
	retired := stored.GitStagedRestoration
	if retired == nil {
		t.Fatal("missing staged restoration proof")
	}
	if retired.WorkID != item.ID || retired.AttemptID != attempt.ID || retired.AttemptNumber != attempt.Number ||
		retired.Input != *item.Input ||
		retired.Evidence != evidence ||
		!sameGitRefreshPublication(pending, &retired.Publication) {
		t.Fatal("candidate and attempt evidence were lost before staged cleanup")
	}
	if _, err := repository.ReadGitRefreshSourceCondition(ctx, state.HostID, hold, store.revision); err == nil {
		t.Fatal("partially restored edge was authorized as the untouched source")
	}
	if _, err := repository.PrepareReplace(ctx, stored, stored, nil); err == nil {
		t.Fatal("generic ingress publication bypassed held staged restoration")
	}
}
