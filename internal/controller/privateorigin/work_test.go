package privateorigin

import (
	"context"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/workdispatch"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	storage "github.com/AlanD20/groundplane/internal/infra/etcd/privateorigin"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestStoppedPrivateOriginStillRecordsVerifiedAdditiveEffect(t *testing.T) {
	work, store, view, capture := privateOriginWorkFixture(t, true)
	attempt := view.Attempt.Attempt
	view.Work.Task.Task.Stop = &workexecution.StopRequest{
		Outcome:     workexecution.Cancelled,
		RequestedAt: *attempt.StartedAt,
	}
	observation, err := capture.Manifest.Observation()
	if err != nil {
		t.Fatal(err)
	}
	proof := ingressexecution.PrivateOriginReport{Result: ingressexecution.Applied,
		Observation: &observation, RuntimeID: strings.Repeat("a", 64)}
	evidence, err := ingressexecution.PrivateOriginResultReference(attempt, proof)
	if err != nil {
		t.Fatal(err)
	}
	wrong := observation
	wrong.Digest = "sha256:" + strings.Repeat("b", 64)
	mismatch := proof
	mismatch.Observation = &wrong
	if _, _, err := work.prepareResult(t.Context(), view, mismatch, evidence); err == nil {
		t.Fatal("a mismatched journal observation passed exact settlement")
	}
	change, result, err := work.prepareResult(t.Context(), view, proof, evidence)
	if err != nil || result.Outcome != workexecution.Cancelled || !result.EffectsSettled {
		t.Fatalf("effect lost its stop outcome or settlement: %v, %v", result, err)
	}
	store.apply(t, change)
	state, err := storage.ReadState(t.Context(), store, capture.HostID, store.revision)
	if err != nil || state.Record.PendingTaskID != "" || state.Record.Applied == nil ||
		state.Record.Applied.Observation != observation || state.Record.Applied.RuntimeID != proof.RuntimeID {
		t.Fatalf("stopped work lost the observed additive publication: %v", err)
	}
}

func TestUncertainPrivateOriginRecoveryRetainsExactPlan(t *testing.T) {
	work, _, view, capture := privateOriginWorkFixture(t, true)
	attempt := view.Attempt.Attempt
	proof := ingressexecution.PrivateOriginReport{Result: ingressexecution.Uncertain}
	evidence, err := ingressexecution.PrivateOriginResultReference(attempt, proof)
	if err != nil {
		t.Fatal(err)
	}
	change, result, err := work.prepareResult(t.Context(), view, proof, evidence)
	if err != nil || result.Outcome != workexecution.Failed || result.EffectsSettled || len(change.Mutations) != 0 {
		t.Fatalf("uncertain work was mistaken for a terminal effect: %v, %v", result, err)
	}
	now := attempt.AssignedAt.Add(time.Second)
	item, previous, err := workexecution.Finish(view.Work.Item.Item, attempt, result, now)
	if err != nil {
		t.Fatal(err)
	}
	item, err = workexecution.Retry(item, previous, workexecution.RetryDecision{
		Direction: workexecution.Recovery, Result: evidence, NotBefore: now, Deadline: now.Add(time.Minute),
	}, now)
	if err != nil {
		t.Fatal(err)
	}
	replacement := attempt.Executor
	replacement.Generation++
	item, recovery, err := workexecution.Assign(
		item,
		replacement,
		ids.New(ids.KindAttempt),
		workexecution.Recovery,
		now,
		item.Deadline,
	)
	if err != nil {
		t.Fatal(err)
	}
	view.Work.Item.Item, view.Attempt.Attempt = item, recovery
	assignment, err := work.LoadWorkAssignment(t.Context(), view)
	if err != nil {
		t.Fatal(err)
	}
	delivered, plan, err := ingressexecution.DecodePrivateOriginAssignment(assignment, replacement)
	if err != nil || delivered.Direction != workexecution.Recovery || plan.HostID != capture.HostID ||
		plan.Added != capture.Added {
		t.Fatalf("replacement did not receive exact read-only recovery authority: %v", err)
	}
	grant, err := work.AuthorizeAgentStart(t.Context(), view)
	if err != nil || len(grant.Mutations) != 0 || len(grant.Conditions) != 2 {
		t.Fatalf("recovery did not fence the retained authority: %v", err)
	}
	item, recovery, err = workexecution.Start(item, recovery, now)
	if err != nil {
		t.Fatal(err)
	}
	view.Work.Item.Item, view.Attempt.Attempt = item, recovery
	proof = ingressexecution.PrivateOriginReport{Result: ingressexecution.Restored, Observation: &capture.Previous}
	evidence, err = ingressexecution.PrivateOriginResultReference(recovery, proof)
	if err != nil {
		t.Fatal(err)
	}
	change, result, err = work.prepareResult(t.Context(), view, proof, evidence)
	if err != nil || result.Outcome != workexecution.Failed || !result.EffectsSettled || len(change.Mutations) != 1 {
		t.Fatalf("unchanged prior state did not close failed work: %v, %v", result, err)
	}
}

func TestPrivateOriginAdmissionSettlesChangedCapturedAuthority(t *testing.T) {
	work, store, view, capture := privateOriginWorkFixture(t, false)
	store.revision++
	store.values["/authority"] = keyvalue.KeyValue{Key: "/authority", ModRevision: store.revision}
	view.Work.ReadRevision = store.revision
	task, item := view.Work.Task, view.Work.Item
	store.values[workqueue.TaskKey(task.Task.ID)] = keyvalue.KeyValue{ModRevision: task.Revision}
	store.values[workqueue.ItemKey(item.Item.ID)] = keyvalue.KeyValue{ModRevision: item.Revision}
	plan, err := storage.ReadPlan(t.Context(), store, capture.TaskID, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	executor := workqueue.ExecutorSnapshot{Record: workqueue.ExecutorRecord{
		Identity: plan.Record.Executor, ProcessGeneration: plan.Record.ProcessGeneration,
	}}
	assigned, attempt, err := workexecution.Assign(item.Item, executor.Record.Identity, ids.New(ids.KindAttempt),
		workexecution.Forward, item.Item.CreatedAt, item.Item.Deadline)
	if err != nil {
		t.Fatal(err)
	}
	start := view
	start.Work.Item.Item, start.Attempt.Attempt = assigned, attempt
	start.ActiveAttempt, start.CurrentExecutor = true, true
	if _, err := work.AuthorizeAgentStart(t.Context(), start); err == nil {
		t.Fatal("stale captured authority permitted Start")
	}
	decision, err := work.Admit(t.Context(), workqueue.Assignment{
		ReadRevision: store.revision, Task: task, Item: item, Executor: executor, Direction: workexecution.Forward,
	}, item.Item.CreatedAt)
	if err != nil || decision.Disposition != workdispatch.Settle {
		t.Fatalf("stale authority did not settle unstarted work: %v", err)
	}
	store.apply(t, decision.Change)
	state, err := storage.ReadState(t.Context(), store, capture.HostID, store.revision)
	if err != nil || state.Record.PendingTaskID != "" || state.Record.Authorized {
		t.Fatalf("stale admission retained the reservation or granted host effects: %v", err)
	}
}

func privateOriginWorkFixture(
	t *testing.T,
	started bool,
) (*Work, *originWorkStore, workqueue.ResumeView, ingressexecution.PrivateOriginPlan) {
	t.Helper()
	return privateOriginActionFixture(t, started, workexecution.ActionApply)
}

func privateOriginActionFixture(t *testing.T, started bool, action workexecution.Action,
) (*Work, *originWorkStore, workqueue.ResumeView, ingressexecution.PrivateOriginPlan) {
	t.Helper()
	now := time.Now().UTC()
	host, environment, service, release := ids.New(ids.KindHost), ids.New(ids.KindEnvironment),
		ids.New(ids.KindService), ids.New(ids.KindDeployment)
	route := ingressexecution.PrivateOriginRoute{Host: "app.example.org", Path: "/*", Token: [32]byte{1},
		Revision: 1, ReleaseID: release, ProxyDigest: strings.Repeat("a", 64),
		Workload: netip.MustParseAddrPort("10.1.0.3:8080"), Serving: true}
	capture := ingressexecution.PrivateOriginPlan{
		HostID:        host,
		TaskID:        ids.New(ids.KindTask),
		EnvironmentID: environment,
		ServiceID:     service,
		ReleaseID:     release,
		Added:         route,
		OriginAddress: netip.MustParseAddrPort("10.1.2.4:29081"),
		OriginName:    "origin.example.org",
		OriginSPKI:    [32]byte{1},
		Manifest: ingressexecution.PrivateOriginManifest{
			Generation: 1,
			Routes:     []ingressexecution.PrivateOriginRoute{route},
		},
	}
	digest, err := capture.SHA256()
	if err != nil {
		t.Fatal(err)
	}
	ref := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: digest}
	task := workexecution.Task{
		ID:       capture.TaskID,
		Actor:    workexecution.SystemActor,
		TargetID: host,
		Action:   action,
		Scope: workexecution.Scope{
			TenantID:      ids.New(ids.KindTenant),
			ProjectID:     ids.New(ids.KindProject),
			EnvironmentID: environment,
		},
		ExpectedItems:       1,
		PublicationComplete: true,
		Intent:              ref,
		Progress:            workexecution.Progress{Ready: 1},
		CreatedAt:           now,
		UpdatedAt:           now,
		Deadline:            now.Add(time.Minute),
	}
	item := workexecution.Item{
		ID:        ids.New(ids.KindWorkItem),
		TaskID:    task.ID,
		TargetID:  host,
		Operation: workexecution.PrivateOrigin,
		Placement: workexecution.Placement{Executor: workexecution.Agent, HostID: host},
		Claims:    []workexecution.Claim{{HostID: host, ScopeID: host}},
		Input:     &ref,
		Phase:     workexecution.Ready,
		Cleanup:   workexecution.CleanupNone,
		CreatedAt: now,
		UpdatedAt: now,
		Deadline:  now.Add(time.Minute),
	}
	executor := workexecution.Identity{Executor: workexecution.Agent, HostID: host,
		AgentID: ids.New(ids.KindAgent), Generation: 1}
	store := &originWorkStore{
		revision: 1,
		values:   map[string]keyvalue.KeyValue{"/authority": {Key: "/authority", ModRevision: 1}},
	}
	plan := storage.Plan{Capture: capture, Executor: executor, ProcessGeneration: [16]byte{1},
		Guards: []keyvalue.Condition{{Key: "/authority", ModRevision: 1}}}
	if serviceOriginAction(action) {
		task.TargetID, task.ExpectedItems = service, 3
		task.Intent = workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("c", 64)}
		item.TargetName = ids.New(ids.KindRoute)
		item.Dependencies = []string{ids.New(ids.KindWorkItem)}
		ref.ID = privateOriginWorkInputID(task, item.ID)
		plan.WorkItemID = item.ID
	}
	prior := keyvalue.Versioned[storage.State]{Record: storage.State{HostID: host}, ReadRevision: 1}
	begin, err := storage.PrepareBegin(plan, prior, nil)
	if err != nil {
		t.Fatal(err)
	}
	store.apply(t, begin)
	if !started {
		view := workqueue.ResumeView{Work: workqueue.View{
			Task:         workqueue.TaskSnapshot{Task: task, Revision: store.revision},
			Item:         workqueue.ItemSnapshot{Item: item, Revision: store.revision},
			ReadRevision: store.revision,
		}}
		return &Work{reader: store}, store, view, capture
	}
	work := &Work{reader: store}
	stagedPlan, err := work.readPlan(t.Context(), task, item, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	stagedState, err := storage.ReadState(t.Context(), store, host, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	grant, err := storage.PrepareAuthorize(stagedPlan, stagedState, executor, plan.ProcessGeneration, nil)
	if err != nil {
		t.Fatal(err)
	}
	store.apply(t, grant)
	item, attempt, err := workexecution.Assign(
		item,
		executor,
		ids.New(ids.KindAttempt),
		workexecution.Forward,
		now,
		item.Deadline,
	)
	if err != nil {
		t.Fatal(err)
	}
	item, attempt, err = workexecution.Start(item, attempt, now)
	if err != nil {
		t.Fatal(err)
	}
	view := workqueue.ResumeView{Work: workqueue.View{Task: workqueue.TaskSnapshot{Task: task},
		Item: workqueue.ItemSnapshot{Item: item}, ReadRevision: store.revision},
		Attempt: workqueue.AttemptSnapshot{Attempt: attempt}, ActiveAttempt: true, CurrentExecutor: true}
	return work, store, view, capture
}

type originWorkStore struct {
	revision int64
	values   map[string]keyvalue.KeyValue
}

func (store *originWorkStore) GetMany(
	_ context.Context,
	request keyvalue.GetManyRequest,
) (*keyvalue.GetManyResult, error) {
	read := &keyvalue.GetManyResult{ReadRevision: store.revision, ResponseRevision: store.revision,
		Values: make([]*keyvalue.KeyValue, len(request.Keys))}
	for index, key := range request.Keys {
		if value, exists := store.values[key]; exists {
			value.Value = slices.Clone(value.Value)
			read.Values[index] = &value
		}
	}
	return read, nil
}

func (store *originWorkStore) apply(t *testing.T, change workqueue.Change) {
	t.Helper()
	defer keyvalue.ClearMutationValues(change.Mutations)
	for _, guard := range change.Conditions {
		if guard.Prefix || store.values[guard.Key].ModRevision != guard.ModRevision {
			t.Fatal("fixture could not commit the closed native change")
		}
	}
	store.revision++
	for _, mutation := range change.Mutations {
		switch mutation.Type {
		case keyvalue.MutationDelete:
			delete(store.values, mutation.Key)
		case keyvalue.MutationPut:
			store.values[mutation.Key] = keyvalue.KeyValue{Key: mutation.Key, ModRevision: store.revision,
				Value: slices.Clone(mutation.Value)}
		default:
			t.Fatalf("unexpected mutation: %v", mutation.Type)
		}
	}
}
