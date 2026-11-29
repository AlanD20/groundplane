package publicingress

import (
	"bytes"
	"context"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestMoveRestorationRetainsExactOriginalEdgeAndFailedResult(t *testing.T) {
	state, task, item, attempt, report := moveRestorationFixture(t)
	evidence, err := ingressexecution.ResultReference(attempt, report)
	if err != nil {
		t.Fatal(err)
	}
	foreign := attempt
	foreign.ID = ids.New(ids.KindAttempt)
	if _, err := PrepareMoveRestoration(state, task, item, foreign, report, evidence); err == nil {
		t.Fatal("a foreign attempt could record restoration")
	}
	change, err := PrepareMoveRestoration(state, task, item, attempt, report, evidence)
	if err != nil {
		t.Fatal(err)
	}
	store := &moveRestorationStore{values: map[string]keyvalue.KeyValue{
		change.Mutations[0].Key: {
			Key:         change.Mutations[0].Key,
			Value:       change.Mutations[0].Value,
			ModRevision: state.Revision + 1,
		},
	}}
	repository := NewRepository(store)
	state.Pending, state.LastFailedTaskID = nil, task.ID
	state.PrivateEdge = report.PrivateEdge
	state.Revision++
	item.Phase, item.Outcome, item.ActiveAttemptID = workexecution.Settled, workexecution.Failed, ""
	item.Cleanup, item.CleanupResult = workexecution.CleanupComplete, &evidence
	proof, err := repository.ReadMoveRestorationAt(t.Context(), state, task, item, state.Revision)
	if err != nil || proof.Revision != state.Revision ||
		proof.Record.Process != state.Move.Process ||
		proof.Record.CandidateRoute.ReleaseID == state.Move.SourceReleaseID ||
		proof.Record.Source != state.Move.Source ||
		proof.Record.PrivateEdge != *report.PrivateEdge {
		t.Fatalf("restoration lost the exact held incumbent or candidate route: %v", err)
	}
	drain, err := repository.ReadMoveReverseDrainAt(t.Context(), state, task, item, state.Revision)
	if err != nil || drain.Revision != 0 {
		t.Fatal("restoration alone authorized candidate discard")
	}
	zero, err := PrepareMoveReverseDrain(state,
		workqueue.TaskSnapshot{Task: task, Revision: state.Revision},
		workqueue.ItemSnapshot{Item: item, Revision: state.Revision}, proof)
	if err != nil {
		t.Fatal(err)
	}
	store.values[zero.Mutations[0].Key] = keyvalue.KeyValue{
		Key: zero.Mutations[0].Key, Value: zero.Mutations[0].Value, ModRevision: state.Revision + 1,
	}
	drain, err = repository.ReadMoveReverseDrainAt(t.Context(), state, task, item, state.Revision+1)
	if err != nil || drain.Revision != state.Revision+1 || drain.Record != proof.Record {
		t.Fatalf("zero-drain result did not retain the exact restored authority: %v", err)
	}
	otherEvidence := evidence
	otherEvidence.SHA256 = strings.Repeat("f", 64)
	item.CleanupResult = &otherEvidence
	if _, err := repository.ReadMoveReverseDrainAt(t.Context(), state, task, item, state.Revision+1); err == nil {
		t.Fatal("a different terminal result could reuse restoration drain")
	}
	item.CleanupResult = &evidence
	state.Revision++
	if _, err := repository.ReadMoveRestorationAt(t.Context(), state, task, item, state.Revision); err == nil {
		t.Fatal("a changed native edge revision could reuse restoration")
	}
}

type moveRestorationStore struct {
	Store
	values map[string]keyvalue.KeyValue
}

func (store *moveRestorationStore) GetMany(
	_ context.Context,
	request keyvalue.GetManyRequest,
) (*keyvalue.GetManyResult, error) {
	var value *keyvalue.KeyValue
	if entry, ok := store.values[request.Keys[0]]; ok && entry.ModRevision <= request.Revision {
		entry.Value = bytes.Clone(entry.Value)
		value = &entry
	}
	return &keyvalue.GetManyResult{
		Values: []*keyvalue.KeyValue{value}, ReadRevision: request.Revision,
	}, nil
}

func moveRestorationFixture(t *testing.T) (State, workexecution.Task, workexecution.Item,
	workexecution.Attempt, ingressexecution.Report,
) {
	t.Helper()
	now := time.Now().UTC().Truncate(time.Second)
	config := []byte("{}")
	source := ingressexecution.Receipt{
		RuntimeID: strings.Repeat("a", 64),
		Revision:  1,
		Digest:    Digest(config),
	}
	candidate := source
	candidate.Revision++
	sourceRoute := ingressexecution.PrivateEdgePublication{
		Capture: source, RouteKey: strings.Repeat("d", 64), Endpoint: netip.MustParseAddrPort("10.50.0.2:29081"),
		OriginName: "origin.example.com", OriginSPKI: [32]byte{1},
		Origin: ingressexecution.PrivateOriginRoute{
			Token: [32]byte{1}, Revision: 1, Host: "app.example.com", Path: "/*",
			ReleaseID: ids.New(ids.KindDeployment), ProxyDigest: strings.Repeat("c", 64),
			Workload: netip.MustParseAddrPort("10.5.2.3:8080"), Serving: true,
		},
	}
	destinationRoute := sourceRoute
	destinationRoute.Capture = candidate
	destinationRoute.Origin.ReleaseID = ids.New(ids.KindDeployment)
	prior := ingressexecution.PrivateEdgeManifest{
		Generation:   1,
		Publications: []ingressexecution.PrivateEdgePublication{sourceRoute},
	}
	next := ingressexecution.PrivateEdgeManifest{
		Generation: 2, Publications: []ingressexecution.PrivateEdgePublication{sourceRoute, destinationRoute},
	}
	observed, err := prior.Observation()
	if err != nil {
		t.Fatal(err)
	}
	staged, err := next.Observation()
	if err != nil {
		t.Fatal(err)
	}
	taskID, host := ids.New(ids.KindTask), ids.New(ids.KindHost)
	environment, service := ids.New(ids.KindEnvironment), ids.New(ids.KindService)
	active := Receipt(source)
	state := State{
		HostID: host, Revision: 10, LastIssued: candidate.Revision, Active: &active, PrivateEdge: &observed,
		Applied: &Publication{
			Claims:      []Claim{{Hostname: sourceRoute.Origin.Host, EnvironmentID: environment}},
			PrivateEdge: &ingressexecution.PrivateEdgeUpdate{Manifest: prior},
		},
		Pending: &Publication{
			TaskID: taskID, Revision: candidate.Revision, Digest: source.Digest, Configuration: config, Authorized: true,
			Desired: Desired{Addresses: []netip.Addr{netip.MustParseAddr("192.0.2.10")}},
			PrivateEdge: &ingressexecution.PrivateEdgeUpdate{
				PreviousGeneration: observed.Generation, PreviousDigest: observed.Digest, Manifest: next,
			},
		},
		Move: &MoveReservation{
			TaskID: taskID, EnvironmentID: environment, ServiceID: service,
			SourceHostID: ids.New(ids.KindHost), DestinationHostID: ids.New(ids.KindHost),
			SourceReleaseID: sourceRoute.Origin.ReleaseID, Source: source, Manifest: observed, Process: [16]byte{1},
		},
	}
	digest, err := state.PendingPlan().SHA256()
	if err != nil {
		t.Fatal(err)
	}
	input := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: digest}
	attempt := workexecution.Attempt{
		ID: ids.New(
			ids.KindAttempt,
		), WorkItemID: ids.New(ids.KindWorkItem), TaskID: taskID, Number: 2,
		Executor: workexecution.Identity{
			Executor:   workexecution.Agent,
			HostID:     host,
			AgentID:    ids.New(ids.KindAgent),
			Generation: 1,
		},
		Direction: workexecution.Recovery, Input: input, AssignedAt: now.Add(-time.Second), StartedAt: &now, Deadline: now.Add(time.Minute),
	}
	task := workexecution.Task{
		ID: taskID, Action: workexecution.ActionMove, Scope: workexecution.Scope{EnvironmentID: environment}, TargetID: service,
		MoveCutover: &workexecution.MoveCutoverGrant{
			WorkItemID: attempt.WorkItemID, AttemptID: ids.New(ids.KindAttempt), EdgeHostID: host,
			Input: input, StartedAt: now.Add(-time.Minute),
		},
	}
	item := workexecution.Item{
		ID: attempt.WorkItemID, TaskID: taskID, TargetID: host, Operation: workexecution.PublicIngress,
		Placement: workexecution.Placement{Executor: workexecution.Agent, HostID: host},
		Input:     &input, Phase: workexecution.Running, ActiveAttemptID: attempt.ID, AttemptNumber: attempt.Number,
	}
	return state, task, item, attempt, ingressexecution.Report{
		Result: ingressexecution.Restored, Receipt: &source, PrivateEdge: &staged,
	}
}
