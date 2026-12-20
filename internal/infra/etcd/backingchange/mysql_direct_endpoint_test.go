package backingchange

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
)

func TestMySQLDirectEndpointReceiptBindsTheExactStartedAliasAndReplaysReadOnly(t *testing.T) {
	store, repository, ref, prepared, request, committed := mySQLDirectEndpointFixture(t)
	ctx, at := t.Context(), request.ObservedAt
	replay, err := repository.PrepareMySQLDirectEndpoint(ctx, ref, store.revision, request, at)
	if err != nil || len(replay.Change.Mutations) != 0 || replay.ReplayRevision != committed ||
		replay.Receipt != prepared.Receipt {
		t.Fatalf("the exact endpoint receipt did not replay read-only: %+v %v", replay, err)
	}
	assignment, err := repository.ReadMySQLCommittedEndpointAssignment(ctx, ref, store.revision, at)
	if err != nil {
		t.Fatal(err)
	}
	report, err := executionplan.DecodeMySQLDirectEndpointReport(assignment.GetReport())
	if err != nil || report.Grant != request.Grant || report.StableAlias != request.StableAlias ||
		!report.ObservedAt.Equal(request.ObservedAt) {
		t.Fatalf("resumed assignment lost the committed observation: %+v %v", report, err)
	}
	receipt, err := executionplan.DecodeMySQLDirectEndpointAck(assignment.GetAck(), assignment.GetReport())
	if err != nil || receipt != prepared.Receipt || assignment.GetAck().GetReceiptRevision() != committed {
		t.Fatalf("resumed assignment lost the committed receipt: %+v %v", receipt, err)
	}
	for _, edit := range []func(*MySQLDirectEndpointRequest){
		func(value *MySQLDirectEndpointRequest) { value.StableAlias = "foreign.example.test" },
		func(value *MySQLDirectEndpointRequest) { value.Started.Started.EndpointID = strings.Repeat("b", 64) },
		func(value *MySQLDirectEndpointRequest) { value.Started.DispatchRevision++ },
		func(value *MySQLDirectEndpointRequest) { value.ObservedAt = value.ObservedAt.Add(-time.Nanosecond) },
	} {
		changed := request
		edit(&changed)
		if got, err := repository.PrepareMySQLDirectEndpoint(ctx, ref, store.revision, changed, at); err == nil ||
			len(got.Change.Mutations) != 0 {
			t.Fatal("foreign or changed endpoint proof was accepted")
		}
	}
}

func mySQLDirectEndpointFixture(
	t *testing.T,
) (*mvccStore, *Repository, AttemptRef, PreparedMySQLDirectEndpoint, MySQLDirectEndpointRequest, int64) {
	t.Helper()
	store, repository, ref, started, enable := mySQLCandidateEnabledFixture(t)
	ctx, at := t.Context(), started.Request.ObservedAt.Add(time.Second)
	dispatch, err := repository.readMySQLStartedDispatch(ctx, ref, store.revision, started)
	if err != nil {
		t.Fatal(err)
	}
	enabled, err := repository.prepareMySQLCandidateEnabledWitness(
		ctx,
		ref,
		store.revision,
		started.Request.ObservedAt,
		enable,
		started,
		dispatch,
	)
	if err != nil {
		t.Fatal(err)
	}
	store.commit(t, enabled.Change)
	grant, err := repository.PrepareGrant(ctx, ref, store.revision, 5, at)
	if err != nil {
		t.Fatal(err)
	}
	grant.ReplayRevision = store.commit(t, grant.Change)
	state, err := repository.Read(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	request := MySQLDirectEndpointRequest{
		Grant: grant.Effect, GrantRevision: grant.ReplayRevision, ObservedAt: at,
		StableAlias: backingendpoint.New(state.Plan.Service), Started: started.Request,
	}
	prepared, err := repository.prepareMySQLDirectEndpointWitness(ctx, ref, store.revision, storedMySQLDirectEndpoint{
		Attempt: ref, Request: request, StartedProof: enabled.Receipt.Proof,
	}, PreparedInstanceGrant{PreparedGrant: PreparedGrant{Effect: grant.Effect, ReplayRevision: grant.ReplayRevision}}, at)
	if err != nil {
		t.Fatal(err)
	}
	committed := store.commit(t, prepared.Change)
	return store, repository, ref, prepared, request, committed
}
