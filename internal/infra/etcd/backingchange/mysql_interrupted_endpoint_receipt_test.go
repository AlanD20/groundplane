package backingchange

import (
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestMySQLInterruptedEndpointCommitsLateReadbackAndReplays(t *testing.T) {
	ctx := t.Context()
	store, repository, ref, record, grant := mySQLCandidateEnabledFixture(t)
	dispatch, err := repository.readMySQLStartedDispatch(ctx, ref, store.revision, record)
	if err != nil {
		t.Fatal(err)
	}
	start, err := repository.prepareMySQLCandidateEnabledWitness(
		ctx,
		ref,
		store.revision,
		record.Request.ObservedAt,
		grant,
		record,
		dispatch,
	)
	if err != nil {
		t.Fatal(err)
	}
	store.commit(t, start.Change)
	loaded, err := repository.load(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	started, _, err := repository.readMySQLHistoricalCandidateEnabled(ctx, ref, store.revision, loaded)
	if err != nil {
		t.Fatal(err)
	}
	attempt := loaded.view.Attempt.Attempt
	admitted := attempt.Deadline.Add(time.Minute)
	at := admitted.Add(time.Second)
	preparedGrant, err := prepareInterruptedMySQLEndpointGrant(ref, interruptedMySQLEndpointBasis{
		loaded: loaded, start: started, conditions: loaded.guards(ref),
	}, admitted)
	if err != nil {
		t.Fatal(err)
	}
	grantRevision := store.commit(t, preparedGrant.Change)
	replacement := ref.Executor
	replacement.Generation++
	rawExecutor, err := workqueue.EncodeExecutor(
		workqueue.ExecutorRecord{Identity: replacement, ProcessGeneration: [16]byte{2},
			Ready: true, Capacity: 1, MaxConcurrentTasks: 1, MaxParallelOperationsPerTask: 1,
			Operations: []workexecution.Operation{workexecution.BackingChange}, BackingMySQLDirect: true},
	)
	if err != nil {
		t.Fatal(err)
	}
	executor := workqueue.ExecutorKey(replacement)
	leaseRevision := store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: executor, Value: rawExecutor,
	}}})
	startReport, err := encodeRetainedMySQLStartReport(attempt, started, at)
	if err != nil {
		t.Fatal(err)
	}
	startAck, err := executionplan.EncodeMySQLCandidateStartedAck(startReport, started.Receipt, started.Revision)
	if err != nil {
		t.Fatal(err)
	}
	original, err := executionplan.DecodeMySQLCandidateStartedReport(startReport)
	if err != nil {
		t.Fatal(err)
	}
	wire, err := executionplan.EncodeMySQLEndpointReadbackReport(&agentpb.BackingChangeMySQLEndpointReadbackScope{
		Started: &agentpb.BackingChangeMySQLCommittedStarted{
			Report: startReport,
			Ack:    startAck,
		}, ForwardStartedAtUnixNano: attempt.StartedAt.UnixNano(),
		ReplacementHostId: replacement.HostID, ReplacementAgentId: replacement.AgentID, ReplacementGeneration: replacement.Generation,
		GrantRevision: grantRevision, LeaseRevision: leaseRevision, AdmittedAtUnixNano: admitted.UnixNano(),
		ExpiresAtUnixNano: admitted.Add(executionplan.MySQLReplacementReadbackTTL).UnixNano(),
	}, original, backingendpoint.New(loaded.state.Plan.Service), at)
	if err != nil {
		t.Fatal(err)
	}
	_, observation, err := executionplan.OpenMySQLEndpointReadbackReport(wire, replacement)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(wire)
	if err != nil {
		t.Fatal(err)
	}
	loaded, err = repository.load(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	witness := storedMySQLDirectEndpoint{Attempt: ref, Request: mysqlEndpointReadbackRequest(observation),
		StartedProof: started.Receipt.Proof, Recovery: raw}
	receipt, prepared, err := prepareMySQLReadbackTransition(loaded, ref, observation.Grant, grantRevision,
		mysqlDirectEndpointKey(ref.WorkID), mysqlDirectEndpointKind, witness,
		append(loaded.guards(ref), keyvalue.Condition{Key: executor, ModRevision: leaseRevision}), at)
	if err != nil {
		t.Fatal(err)
	}
	recorded := store.commit(t, prepared)
	loaded, err = repository.load(ctx, ref, recorded)
	if err != nil || loaded.view.Checkpoint.Record.Sequence != 10 {
		t.Fatalf("endpoint observation did not advance to checkpoint 10: %v", err)
	}
	replayed, err := repository.PrepareInterruptedMySQLEndpointReceipt(ctx, ref, recorded, wire, replacement, at)
	if err != nil || replayed.Receipt != receipt || replayed.ReplayRevision != recorded ||
		len(replayed.Change.Mutations) != 0 {
		t.Fatalf("same endpoint did not replay the exact committed receipt: %+v %v", replayed, err)
	}
	changed := proto.CloneOf(wire)
	changed.StableAlias = "another-alias"
	if _, err := repository.PrepareInterruptedMySQLEndpointReceipt(ctx, ref, recorded, changed, replacement, at); err == nil {
		t.Fatal("a different alias replayed the recorded endpoint")
	}
}
