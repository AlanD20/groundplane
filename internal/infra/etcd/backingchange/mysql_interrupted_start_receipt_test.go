package backingchange

import (
	"bytes"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestMySQLInterruptedStartRecordsLateObservationAndReplaysExactReceipt(t *testing.T) {
	ctx := t.Context()
	store, repository, ref, witness, _ := mySQLCandidateEnabledFixture(t)
	replacement := ref.Executor
	replacement.Generation++
	replacement.AgentID = ids.New(ids.KindAgent)
	executor, err := workqueue.EncodeExecutor(
		workqueue.ExecutorRecord{Identity: replacement, ProcessGeneration: [16]byte{2},
			Ready: true, Capacity: 1, MaxConcurrentTasks: 1, MaxParallelOperationsPerTask: 1,
			Operations: []workexecution.Operation{workexecution.BackingChange}, BackingMySQLDirect: true},
	)
	if err != nil {
		t.Fatal(err)
	}
	executorKey := workqueue.ExecutorKey(replacement)
	lease := store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: executorKey, Value: executor,
	}}})
	loaded, err := repository.load(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	forward := loaded.view.Attempt.Attempt
	intent, err := executionplan.EncodeMySQLCandidateStartRequest(forward, executionplan.MySQLCandidateStartAdmit,
		executionplan.MySQLCandidateStartWireIntent{
			Grant: witness.Request.Grant, GrantRevision: witness.Request.GrantRevision,
			FinalDataProof: witness.FinalDataProof, Candidate: witness.Request.Started.Prepared,
		})
	if err != nil {
		t.Fatal(err)
	}
	admitted := forward.Deadline.Add(time.Minute)
	at := admitted.Add(time.Second)
	runtime := witness.Request.Started
	wire := &agentpb.BackingChangeMySQLStartReadbackReport{Scope: &agentpb.BackingChangeMySQLStartReadbackScope{
		Intent: intent, ForwardStartedAtUnixNano: forward.StartedAt.UnixNano(), ReplacementHostId: replacement.HostID,
		ReplacementAgentId: replacement.AgentID, ReplacementGeneration: replacement.Generation,
		DispatchRevision: witness.Request.DispatchRevision, DispatchAdmittedAtUnixNano: runtime.StartedAt.UnixNano(),
		LeaseRevision: lease, AdmittedAtUnixNano: admitted.UnixNano(), ExpiresAtUnixNano: admitted.Add(executionplan.MySQLReplacementReadbackTTL).UnixNano(),
	}, StartedAtUnixNano: runtime.StartedAt.UnixNano(), ObservedAtUnixNano: at.UnixNano(),
		Network: runtime.Network, EndpointId: runtime.EndpointID, Address: runtime.Address}
	_, observation, err := executionplan.OpenMySQLStartReadbackReport(wire, replacement)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(wire)
	if err != nil {
		t.Fatal(err)
	}
	witness.Request, witness.Recovery = mysqlStartReadbackRequest(observation), raw
	dispatch, err := repository.readMySQLStartedDispatch(ctx, ref, store.revision, witness)
	if err != nil {
		t.Fatal(err)
	}
	guards := append(loaded.guards(ref), dispatch, keyvalue.Condition{Key: executorKey, ModRevision: lease})
	// Production prepares the transition only after the lease and fenced
	// transcript verify. This fixture exercises the native checkpoint write
	// and authenticated replay separately from physical inspection.
	pending, err := prepareInterruptedMySQLStartTransition(loaded, ref, witness, guards, at)
	if err != nil {
		t.Fatal(err)
	}
	committed := store.commit(t, pending.Change)
	advanced, err := repository.load(ctx, ref, committed)
	if err != nil {
		t.Fatal(err)
	}
	saved, _, err := repository.readMySQLHistoricalCandidateEnabled(ctx, ref, committed, advanced)
	if err != nil || len(advanced.state.Cutover.Receipts) != 4 || advanced.state.Cutover.Pending != nil ||
		advanced.view.Checkpoint.Record.Sequence != 8 || saved.Receipt != pending.Receipt ||
		!bytes.Equal(saved.Recovery, raw) {
		t.Fatalf("recovered start did not persist at checkpoint 8: %+v %v", saved, err)
	}
	projected, err := encodeRetainedMySQLStartReport(forward, saved, at)
	if err != nil || !proto.Equal(projected.GetRecovered(), wire) {
		t.Fatalf("started transcript lost its late observation authority: %+v %v", projected, err)
	}
	ack, err := executionplan.EncodeMySQLCandidateStartedAck(projected, saved.Receipt, committed)
	if err != nil {
		t.Fatal(err)
	}
	if err := executionplan.ValidateMySQLStartReadbackAck(&agentpb.BackingChangeMySQLStartReadbackAck{
		Accepted: wire, Receipt: ack,
	}, wire, replacement); err != nil {
		t.Fatal(err)
	}
	replay, err := repository.PrepareInterruptedMySQLStartedReceipt(ctx, ref, committed, wire, replacement, at)
	if err != nil || replay.Receipt != pending.Receipt || replay.ReplayRevision != committed ||
		len(replay.Change.Mutations) != 0 {
		t.Fatalf("same report did not replay the exact receipt: %+v %v", replay, err)
	}
	changed := proto.CloneOf(wire)
	changed.Address = "10.1.2.9"
	if _, err := repository.PrepareInterruptedMySQLStartedReceipt(ctx, ref, committed, changed, replacement, at); err == nil {
		t.Fatal("different endpoint reused the recovered Start receipt")
	}
}
