package privateorigin

import (
	"net/netip"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestOriginSettlementRetainsExactIncumbentAndFencesNewStage(t *testing.T) {
	host := ids.New(ids.KindHost)
	executor := workexecution.Identity{Executor: workexecution.Agent, HostID: host,
		AgentID: ids.New(ids.KindAgent), Generation: 1}
	route := ingressexecution.PrivateOriginRoute{Token: [32]byte{1}, Revision: 1, Host: "app.example.test",
		Path: "/*", ReleaseID: ids.New(ids.KindDeployment), ProxyDigest: strings.Repeat("a", 64),
		Workload: netip.MustParseAddrPort("10.91.0.5:8080"), Serving: true}
	first := Plan{
		Capture: ingressexecution.PrivateOriginPlan{
			HostID: host, TaskID: ids.New(ids.KindTask), EnvironmentID: ids.New(ids.KindEnvironment),
			ServiceID: ids.New(ids.KindService), ReleaseID: route.ReleaseID, Added: route,
			Manifest: ingressexecution.PrivateOriginManifest{
				Generation: 1,
				Routes:     []ingressexecution.PrivateOriginRoute{route},
			},
			OriginAddress: netip.MustParseAddrPort(
				"10.92.0.4:29081",
			), OriginName: "host.example.test", OriginSPKI: [32]byte{2},
		},
		Executor: executor, ProcessGeneration: [16]byte{1}, Guards: []keyvalue.Condition{{Key: "/release", ModRevision: 1}},
	}
	state := keyvalue.Versioned[State]{ReadRevision: 1, Record: State{HostID: host}}
	reserved, err := PrepareBegin(first, state, nil)
	if err != nil {
		t.Fatal(err)
	}
	state = stateFromChange(t, reserved, host, 2)
	sealed := keyvalue.Versioned[Plan]{ReadRevision: 2, Revision: 2, Record: first}
	if _, err := PrepareAuthorize(sealed, state, executor, [16]byte{9}, nil); err == nil {
		t.Fatal("a replacement process acquired the old forward grant")
	}
	start, err := PrepareAuthorize(sealed, state, executor, first.ProcessGeneration, nil)
	if err != nil {
		t.Fatal(err)
	}
	state = stateFromChange(t, start, host, 3)
	sealed.ReadRevision = 3
	if _, err := PrepareCancel(sealed, state); err == nil {
		t.Fatal("cancellation cleared a started effect without an observation")
	}
	observed, err := first.Capture.Manifest.Observation()
	if err != nil {
		t.Fatal(err)
	}
	result := ingressexecution.PrivateOriginReport{Result: ingressexecution.Applied,
		Observation: &observed, RuntimeID: strings.Repeat("b", 64)}
	applied, err := PrepareSettle(sealed, state, result, executor)
	if err != nil {
		t.Fatal(err)
	}
	state = stateFromChange(t, applied, host, 4)
	if state.Record.PendingTaskID != "" || state.Record.Applied == nil || state.Record.Applied.Observation != observed {
		t.Fatal("settlement did not retain the exact staged observation")
	}
	next := first
	next.Capture.TaskID = ids.New(ids.KindTask)
	next.Capture.Previous = observed
	next.Capture.PreviousRuntimeID = result.RuntimeID
	next.Capture.Manifest.Generation++
	newRoute := route
	newRoute.Token[0]++
	newRoute.Revision++
	next.Capture.Added = newRoute
	altered := route
	altered.Workload = netip.MustParseAddrPort("10.91.0.6:8080")
	next.Capture.Manifest.Routes = []ingressexecution.PrivateOriginRoute{altered, newRoute}
	if _, err := PrepareBegin(next, state, nil); err == nil {
		t.Fatal("new publication rewrote an incumbent route")
	}
	next.Capture.Manifest.Routes[0] = route
	reserved, err = PrepareBegin(next, state, nil)
	if err != nil {
		t.Fatal(err)
	}
	state = stateFromChange(t, reserved, host, 5)
	sealed = keyvalue.Versioned[Plan]{ReadRevision: 5, Revision: 5, Record: next}
	start, err = PrepareAuthorize(sealed, state, executor, first.ProcessGeneration, nil)
	if err != nil {
		t.Fatal(err)
	}
	state = stateFromChange(t, start, host, 6)
	sealed.ReadRevision = 6
	unchanged := ingressexecution.PrivateOriginReport{Result: ingressexecution.Restored, Observation: &observed,
		RuntimeID: result.RuntimeID}
	recovered, err := PrepareSettle(sealed, state, unchanged, executor)
	if err != nil {
		t.Fatal(err)
	}
	state = stateFromChange(t, recovered, host, 7)
	if state.Record.PendingTaskID != "" || state.Record.Applied == nil ||
		state.Record.Applied.Observation != observed ||
		len(state.Record.Applied.Manifest.Routes) != 1 ||
		state.Record.Applied.Manifest.Routes[0] != route {
		t.Fatal("read-only restoration did not preserve the incumbent")
	}
}

func stateFromChange(t *testing.T, change workqueue.Change, host string, revision int64) keyvalue.Versioned[State] {
	t.Helper()
	defer keyvalue.ClearMutationValues(change.Mutations)
	for _, mutation := range change.Mutations {
		if mutation.Key == StateKey(host) {
			record, err := recordcodec.Decode[State](mutation.Value, stateKind)
			if err != nil || !record.valid() {
				t.Fatalf("invalid durable snapshot: %v", err)
			}
			return keyvalue.Versioned[State]{Record: record, Revision: revision, ReadRevision: revision}
		}
	}
	t.Fatal("no state mutation")
	return keyvalue.Versioned[State]{}
}

func TestDeployPrivateOriginKeepsSiblingPlansAndSerializesHostPublication(t *testing.T) {
	host := ids.New(ids.KindHost)
	task := ids.New(ids.KindTask)
	store := &peerTestStore{records: map[string][]keyvalue.KeyValue{}, revision: 1}
	executor := workexecution.Identity{Executor: workexecution.Agent, HostID: host,
		AgentID: ids.New(ids.KindAgent), Generation: 1}
	added := ingressexecution.PrivateOriginRoute{Token: [32]byte{1}, Revision: 1,
		Host: "app.example.test", Path: "/one/*", ReleaseID: ids.New(ids.KindDeployment),
		ProxyDigest: strings.Repeat("a", 64), Workload: netip.MustParseAddrPort("10.91.0.5:8080"), Serving: true}
	first := Plan{WorkItemID: ids.New(ids.KindWorkItem), Executor: executor, ProcessGeneration: [16]byte{2},
		Capture: ingressexecution.PrivateOriginPlan{
			HostID: host, TaskID: task, EnvironmentID: ids.New(ids.KindEnvironment),
			ServiceID: ids.New(ids.KindService), ReleaseID: added.ReleaseID, Added: added,
			Manifest: ingressexecution.PrivateOriginManifest{
				Generation: 1,
				Routes:     []ingressexecution.PrivateOriginRoute{added},
			},
			OriginAddress: netip.MustParseAddrPort(
				"10.92.0.4:29081",
			), OriginName: "origin.example.test", OriginSPKI: [32]byte{3},
		},
		Guards: []keyvalue.Condition{{Key: "/authority", ModRevision: 1}},
	}
	store.records["/authority"] = []keyvalue.KeyValue{{Key: "/authority", ModRevision: 1}}
	initial := keyvalue.Versioned[State]{Record: State{HostID: host}, ReadRevision: 1}
	begin, err := PrepareBegin(first, initial, nil)
	if err != nil || !store.apply(begin) {
		t.Fatalf("first Work could not reserve the Host: %v", err)
	}
	sealed, err := ReadWorkPlan(t.Context(), store, first.WorkItemID, store.revision)
	if err != nil || sealed.Record.WorkItemID != first.WorkItemID {
		t.Fatalf("incorrect exact Work plan: %v", err)
	}
	legacy, err := ReadPlan(t.Context(), store, task, store.revision)
	if err != nil || legacy.Revision != 0 {
		t.Fatalf("Deploy Work overwrote standalone Apply storage: %v", err)
	}
	pending, err := ReadState(t.Context(), store, host, store.revision)
	if err != nil || !pending.Record.OwnsPending(task, first.WorkItemID) {
		t.Fatalf("first Work does not own its exact reservation: %v", err)
	}
	sibling := sealed
	sibling.Record.WorkItemID = ids.New(ids.KindWorkItem)
	if _, err := PrepareCancel(sibling, pending); err == nil {
		t.Fatal("another Work in the same Task cancelled the first reservation")
	}
	grant, err := PrepareAuthorize(sealed, pending, executor, first.ProcessGeneration, nil)
	if err != nil || !store.apply(grant) {
		t.Fatalf("could not grant the first origin work: %v", err)
	}
	sealed.ReadRevision = store.revision
	pending, err = ReadState(t.Context(), store, host, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := first.Capture.Manifest.Observation()
	if err != nil {
		t.Fatal(err)
	}
	runtime := strings.Repeat("b", 64)
	result, err := PrepareSettle(
		sealed,
		pending,
		ingressexecution.PrivateOriginReport{
			Result:      ingressexecution.Applied,
			Observation: &receipt,
			RuntimeID:   runtime,
		},
		executor,
	)
	if err != nil || !store.apply(result) {
		t.Fatalf("settlement could not apply the first origin: %v", err)
	}
	settled, err := ReadState(t.Context(), store, host, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	second := sibling.Record
	second.Capture.Previous, second.Capture.PreviousRuntimeID = receipt, runtime
	second.Capture.Added.Path, second.Capture.Added.Token, second.Capture.Added.Revision = "/two/*", [32]byte{4}, 2
	second.Capture.Manifest = ingressexecution.PrivateOriginManifest{
		Generation: 2, Routes: []ingressexecution.PrivateOriginRoute{added, second.Capture.Added},
	}
	next, err := PrepareBegin(second, settled, nil)
	if err != nil || !store.apply(next) {
		t.Fatalf("second Work could not reserve its successor publication: %v", err)
	}
	protected, err := ReadState(t.Context(), store, host, store.revision)
	if err != nil || !protected.Record.OwnsPending(task, second.WorkItemID) ||
		protected.Record.Applied.Observation != receipt {
		t.Fatalf("sibling reservation did not preserve first active publication: %v", err)
	}
	retained, err := ReadWorkPlan(t.Context(), store, first.WorkItemID, store.revision)
	if err != nil || retained.Revision != sealed.Revision || retained.Record.Capture.Added != added {
		t.Fatalf("sibling reservation replaced the retained first plan: %v", err)
	}
}
