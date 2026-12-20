package backingchange

import (
	"encoding/base64"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestMySQLInterruptedVerifyServingRetainsLateWitnessThroughSettlement(t *testing.T) {
	ctx := t.Context()
	store, repository, ref, _, prior, _ := mySQLDirectEndpointFixture(t)
	loaded, err := repository.load(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	endpoint, err := repository.readMySQLHistoricalDirectEndpoint(ctx, ref, store.revision, loaded)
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
	startWire, err := encodeRetainedMySQLStartReport(attempt, started, at)
	if err != nil {
		t.Fatal(err)
	}
	endpointWire, err := encodeRetainedMySQLEndpointReport(attempt, endpoint, startWire)
	if err != nil {
		t.Fatal(err)
	}
	endpointAck, err := executionplan.EncodeMySQLDirectEndpointAck(endpointWire, endpoint.Receipt, endpoint.Revision)
	if err != nil {
		t.Fatal(err)
	}
	grant, err := prepareInterruptedMySQLVerifyServingGrant(ref, interruptedMySQLVerifyServingBasis{
		loaded: loaded, endpoint: endpoint, conditions: loaded.guards(ref),
	}, admitted)
	if err != nil {
		t.Fatal(err)
	}
	grantRevision := store.commit(t, grant.Change)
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
	lease := store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: executor, Value: rawExecutor,
	}}})
	request := MySQLVerifyServingRequest{Grant: grant.Effect, GrantRevision: grantRevision, ObservedAt: at,
		ServerVersion: "8.4.4", ServerUUID: prior.Started.Started.Prepared.Storage.ServerUUID,
		Source: *loaded.state.Plan.RestoreArtifact, Consumers: loaded.state.Plan.Consumers}
	report, err := executionplan.EncodeMySQLVerifyServingReadbackReport(
		&agentpb.BackingChangeMySQLVerifyServingReadbackScope{
			Endpoint: &agentpb.BackingChangeMySQLCommittedEndpoint{
				Report: endpointWire,
				Ack:    endpointAck,
			},
			ForwardStartedAtUnixNano: attempt.StartedAt.UnixNano(), ReplacementHostId: replacement.HostID,
			ReplacementAgentId: replacement.AgentID, ReplacementGeneration: replacement.Generation,
			GrantRevision: grantRevision, LeaseRevision: lease, AdmittedAtUnixNano: admitted.UnixNano(),
			ExpiresAtUnixNano: admitted.Add(executionplan.MySQLReplacementReadbackTTL).UnixNano(),
		},
		executionplan.MySQLServingWireObservation(request),
	)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(report.GetObserved())
	if err != nil {
		t.Fatal(err)
	}
	witness := storedMySQLVerifyServing{
		Attempt:  environmentprojection.BackingMySQLRestoreAttempt(ref),
		Request:  request,
		Recovery: base64.RawStdEncoding.EncodeToString(raw),
	}
	loaded, err = repository.load(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	receipt, prepared, err := prepareMySQLReadbackTransition(loaded, ref, grant.Effect, grantRevision,
		mysqlVerifyServingKey(ref.WorkID), mysqlVerifyServingKind, witness,
		append(loaded.guards(ref), keyvalue.Condition{Key: executor, ModRevision: lease}), at)
	if err != nil {
		t.Fatal(err)
	}
	recorded := store.commit(t, prepared)
	loaded, err = repository.load(ctx, ref, recorded)
	if err != nil || loaded.view.Checkpoint.Record.Sequence != 12 {
		t.Fatalf("the replacement did not record the serving checkpoint: %v", err)
	}
	terminal, err := repository.readMySQLTerminalServing(
		ctx,
		ref,
		recorded,
		loaded.stateRevision,
		loaded.state,
		InstanceInputs{},
	)
	if err != nil || terminal.Witness != witness ||
		terminal.AccessGuard.Key != mysqlReplacementServingAccessKey(ref.WorkID, lease) {
		t.Fatalf("the retained proof lost the replacement or original endpoint: %+v %v", terminal, err)
	}
	wire, _, err := environmentprojection.OpenBackingMySQLRestoreRecovery(terminal.Witness, attempt)
	if err != nil || !proto.Equal(wire, report.GetObserved()) {
		t.Fatalf("the later publication could not reopen the committed report: %v", err)
	}
	replayed, err := repository.PrepareInterruptedMySQLVerifyServingReceipt(ctx, ref, recorded, report, replacement, at)
	if err != nil || replayed.Receipt != receipt || replayed.ReplayRevision != recorded ||
		len(replayed.Change.Mutations) != 0 {
		t.Fatalf("the replacement serving receipt was not replayed exactly: %+v %v", replayed, err)
	}
}
