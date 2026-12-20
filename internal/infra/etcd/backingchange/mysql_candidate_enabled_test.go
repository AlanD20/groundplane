package backingchange

import (
	"slices"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestMySQLCandidateEnabledPersistsAndReplaysTheExactStartedObservation(t *testing.T) {
	store, repository, ref, record, grant := mySQLCandidateEnabledFixture(t)
	ctx, at := t.Context(), record.Request.ObservedAt
	guard, err := repository.readMySQLStartedDispatch(ctx, ref, store.revision, record)
	if err != nil {
		t.Fatal(err)
	}
	prepared, err := repository.prepareMySQLCandidateEnabledWitness(ctx, ref, store.revision, at, grant, record, guard)
	if err != nil {
		t.Fatal(err)
	}
	committed := store.commit(t, prepared.Change)
	observed, err := repository.ReadMySQLCandidateEnabled(ctx, ref, store.revision)
	if err != nil || observed.Revision != committed || observed.Receipt != prepared.Receipt ||
		observed.Request != record.Request ||
		!slices.Contains(observed.Conditions, guard) {
		t.Fatalf("committed observation lost the original endpoint or dispatch: %+v %v", observed, err)
	}
	projected, err := repository.ReadMySQLCommittedStartedAssignment(ctx, ref, store.revision, at.Add(time.Second))
	if err != nil || projected.GetAck().GetReceiptRevision() != committed ||
		projected.GetReport().GetDispatchRevision() != record.Request.DispatchRevision ||
		projected.GetReport().GetEndpointId() != record.Request.Started.EndpointID ||
		!projected.GetReport().GetObservedAt().AsTime().Equal(record.Request.ObservedAt) {
		t.Fatalf("read-only assignment projection lost the persisted endpoint or receipt: %+v %v", projected, err)
	}
	replay, err := repository.PrepareMySQLCandidateEnabled(ctx, ref, store.revision, record.Request, at)
	if err != nil || replay.Receipt != prepared.Receipt || replay.ReplayRevision != committed ||
		len(replay.Change.Mutations) != 0 {
		t.Fatalf("exact replay was not read-only: %+v %v", replay, err)
	}
	for _, edit := range []func(*MySQLCandidateEnabledRequest){
		func(value *MySQLCandidateEnabledRequest) { value.Grant.After = testInput("f") },
		func(value *MySQLCandidateEnabledRequest) { value.DispatchRevision++ },
		func(value *MySQLCandidateEnabledRequest) { value.Started.EndpointID = strings.Repeat("c", 64) },
		func(value *MySQLCandidateEnabledRequest) { value.Started.Address = "10.1.2.4" },
		func(value *MySQLCandidateEnabledRequest) {
			value.Started.Prepared.Storage.ServerUUID = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
		},
	} {
		changed := record.Request
		edit(&changed)
		if receipt, err := repository.PrepareMySQLCandidateEnabled(ctx, ref, store.revision, changed, at); err == nil ||
			len(receipt.Change.Mutations) != 0 {
			t.Fatal("foreign observation could replace the committed MySQL endpoint")
		}
	}
	key := mysqlCandidateStartKey(ref.WorkID)
	saved := store.at(key, store.revision)
	store.commit(
		t,
		workqueue.Change{Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: saved.Value}}},
	)
	if _, err := repository.ReadMySQLCandidateEnabled(ctx, ref, store.revision); err == nil {
		t.Fatal("a rewritten dispatch still allowed readback of its original observation")
	}
	if projected, err := repository.ReadMySQLCommittedStartedAssignment(ctx, ref, store.revision, at); err == nil ||
		projected != nil {
		t.Fatal("the assignment projected a started report after its durable dispatch was rewritten")
	}
}

func TestMySQLCandidateEnabledRejectsForeignOrPrematureDispatchEvidence(t *testing.T) {
	store, repository, ref, record, _ := mySQLCandidateEnabledFixture(t)
	for _, edit := range []func(*storedMySQLCandidateEnabled){
		func(value *storedMySQLCandidateEnabled) { value.Process[0]++ },
		func(value *storedMySQLCandidateEnabled) { value.Request.DispatchRevision++ },
		func(value *storedMySQLCandidateEnabled) {
			value.Request.Started.StartedAt = value.GrantAt.Add(-time.Nanosecond)
		},
		func(value *storedMySQLCandidateEnabled) {
			value.Request.Started.Prepared.Candidate.LocalImageID = "sha256:" + strings.Repeat("a", 64)
		},
	} {
		changed := record
		edit(&changed)
		if guard, err := repository.readMySQLStartedDispatch(t.Context(), ref, store.revision, changed); err == nil ||
			guard.Key != "" {
			t.Fatal("unobserved or foreign start obtained the original dispatch guard")
		}
	}
	logical := strings.TrimPrefix(record.Request.Started.Network, "gp_net_")
	prior := executionplan.BackingInstancePriorProof{Absence: &change.DirectPredecessorAbsence{
		ConsumerNetworkID: logical, ConsumerDockerID: record.Request.Started.Prepared.ConsumerDockerID,
	}}
	if err := validateMySQLStartedNetwork(record.Request.Started, prior); err != nil {
		t.Fatal(err)
	}
	prior.Absence.ConsumerDockerID = strings.Repeat("d", 64)
	if err := validateMySQLStartedNetwork(record.Request.Started, prior); err == nil {
		t.Fatal("another bridge was accepted as the approved replacement endpoint")
	}
	if result, err := repository.PrepareMySQLCandidateEnabled(t.Context(), ref, store.revision, record.Request, record.Request.ObservedAt); err == nil ||
		len(result.Change.Mutations) != 0 {
		t.Fatal("a native grant and dispatch alone bypassed the committed prior-fence and final-data witnesses")
	}
}

func mySQLCandidateEnabledFixture(
	t *testing.T,
) (*mvccStore, *Repository, AttemptRef, storedMySQLCandidateEnabled, PreparedInstanceGrant) {
	t.Helper()
	store, _, ref, at := nativeCutoverFixtureWithPublication(
		t,
		func(_ time.Time, plan *change.Plan) func(workexecution.Task, workexecution.Item) (workqueue.Change, error) {
			plan.Mode, plan.EndpointEpoch, plan.Maintenance = change.Direct, 0, true
			var err error
			plan.Consumers, err = InstanceConsumerReference(plan.Consumers.ID, nil)
			if err != nil {
				t.Fatal(err)
			}
			return nil
		},
	)
	repository, err := NewRepository(sourceStageRevisionStore{store})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	state, err := repository.load(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	verified := mySQLFinalDataRequestFixture(state.state.Plan)
	generation, err := verified.Observation.Candidate.Generation()
	if err != nil {
		t.Fatal(err)
	}
	var final change.Receipt
	for sequence := uint64(1); sequence <= 3; sequence++ {
		grant, err := repository.PrepareGrant(ctx, ref, store.revision, sequence, at)
		if err != nil {
			t.Fatal(err)
		}
		revision := store.commit(t, grant.Change)
		observed := generation
		if sequence == 2 {
			observed = grant.Effect.Target
		}
		final = change.Receipt{Effect: grant.Effect, Proof: testInput("b"), Observed: observed}
		prepared, err := repository.PrepareReceipt(
			ctx,
			ref,
			store.revision,
			Report{Receipt: final, GrantRevision: revision},
			at,
		)
		if err != nil {
			t.Fatal(err)
		}
		store.commit(t, prepared.Change)
	}
	enable, err := repository.PrepareGrant(ctx, ref, store.revision, 4, at)
	if err != nil {
		t.Fatal(err)
	}
	enable.ReplayRevision = store.commit(t, enable.Change)
	grant := PreparedInstanceGrant{
		PreparedGrant: PreparedGrant{Effect: enable.Effect, ReplayRevision: enable.ReplayRevision},
	}
	name, err := networkname.New(ids.New(ids.KindNetwork))
	if err != nil {
		t.Fatal(err)
	}
	process := [16]byte{1}
	admission, err := encode(
		mysqlCandidateStartKind,
		MySQLCandidateStartAdmission{Attempt: ref, Process: process, AdmittedAt: at,
			Request: MySQLCandidateStartRequest{
				Grant:          grant.Effect,
				GrantRevision:  grant.ReplayRevision,
				FinalDataProof: final.Proof,
				Candidate:      verified.Observation,
			}},
	)
	if err != nil {
		t.Fatal(err)
	}
	dispatch := store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut,
		Key: mysqlCandidateStartKey(ref.WorkID), Value: admission}}})
	record := storedMySQLCandidateEnabled{
		Attempt: ref, FinalDataProof: final.Proof, GrantAt: at, Process: process,
		Request: MySQLCandidateEnabledRequest{Grant: grant.Effect, GrantRevision: grant.ReplayRevision,
			DispatchRevision: dispatch, ObservedAt: at.Add(time.Second),
			Started: MySQLStartedCandidateObservation{Prepared: verified.Observation, StartedAt: at,
				Network: name, EndpointID: strings.Repeat("a", 64), Address: "10.1.2.3"}},
	}
	return store, repository, ref, record, grant
}
