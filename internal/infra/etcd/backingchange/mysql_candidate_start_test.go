package backingchange

import (
	"slices"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestMySQLCandidateStartAdmissionOnlyTheFirstCASGrantsDispatch(t *testing.T) {
	ctx := t.Context()
	store, repository, ref, request, authority, at := mySQLCandidateStartRecordFixture(t)
	key := mysqlCandidateStartKey(ref.WorkID)
	snapshot := store.revision
	lookup, err := repository.prepareMySQLCandidateStartRecord(ctx, ref, snapshot, request, authority, at, false)
	if err != nil || lookup.Admission != nil || lookup.ReplayRevision != 0 || len(lookup.Change.Mutations) != 0 ||
		!slices.Contains(lookup.Change.Conditions, keyvalue.Condition{Key: key}) {
		t.Fatalf("lookup did not return exact non-mutating absence: %+v %v", lookup, err)
	}
	first, err := repository.prepareMySQLCandidateStartRecord(ctx, ref, snapshot, request, authority, at, true)
	if err != nil || first.Admission == nil || first.ReplayRevision != 0 || len(first.Change.Mutations) != 1 {
		t.Fatalf("first start could not be staged: %+v %v", first, err)
	}
	concurrent, err := repository.prepareMySQLCandidateStartRecord(ctx, ref, snapshot, request, authority, at, true)
	if err != nil {
		t.Fatal(err)
	}
	committed := store.commit(t, first.Change)
	race, err := store.Transact(ctx, concurrent.Change.Conditions, concurrent.Change.Mutations)
	if err != nil || race.Succeeded {
		t.Fatalf("second attempt won the same admission: %+v %v", race, err)
	}
	for _, admit := range []bool{false, true} {
		replay, err := repository.prepareMySQLCandidateStartRecord(
			ctx,
			ref,
			store.revision,
			request,
			authority,
			at.Add(time.Second),
			admit,
		)
		if err != nil || replay.Admission == nil || *replay.Admission != *first.Admission ||
			replay.ReplayRevision != committed ||
			len(replay.Change.Mutations) != 0 ||
			!slices.Contains(replay.Change.Conditions, keyvalue.Condition{Key: key, ModRevision: committed}) {
			t.Fatalf("replay did not preserve the first admission as read-only: %+v %v", replay, err)
		}
	}
	changed := request
	changed.Candidate.Storage.Inode++
	if _, err := repository.prepareMySQLCandidateStartRecord(ctx, ref, store.revision, changed, authority, at, true); err == nil {
		t.Fatal("changed candidate inode obtained a second admission")
	}
	replacement := authority
	replacement.process[0]++
	if _, err := repository.prepareMySQLCandidateStartRecord(ctx, ref, store.revision, request, replacement, at, false); err == nil {
		t.Fatal("replacement process accessed the immutable first admission through the active-process route")
	}
}

func TestMySQLCandidateStartAdmissionFencesProcessChangeBeforeCommit(t *testing.T) {
	ctx := t.Context()
	store, repository, ref, request, authority, at := mySQLCandidateStartRecordFixture(t)
	prepared, err := repository.prepareMySQLCandidateStartRecord(ctx, ref, store.revision, request, authority, at, true)
	if err != nil {
		t.Fatal(err)
	}
	key := workqueue.ExecutorKey(ref.Executor)
	existing := store.at(key, store.revision)
	replaced, err := workqueue.DecodeExecutor(existing.Value)
	if err != nil {
		t.Fatal(err)
	}
	replaced.Identity.Generation++
	replaced.ProcessGeneration[0]++
	raw, err := workqueue.EncodeExecutor(replaced)
	if err != nil {
		t.Fatal(err)
	}
	replacementRevision := store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: key, Value: raw,
	}}})
	outcome, err := store.Transact(ctx, prepared.Change.Conditions, prepared.Change.Mutations)
	if err != nil || outcome.Succeeded || store.at(mysqlCandidateStartKey(ref.WorkID), store.revision) != nil {
		t.Fatalf("old process inserted an admission after executor replacement: %+v %v", outcome, err)
	}
	if _, _, err := repository.readMySQLCurrentStartProcess(ctx, ref, store.revision, replacementRevision); err == nil {
		t.Fatal("new executor generation could be mistaken for the original")
	}
}

func TestMySQLCandidateStartRejectsAnUncommittedEnableGrant(t *testing.T) {
	store, repository, ref, request, _, at := mySQLCandidateStartRecordFixture(t)
	result, err := repository.PrepareMySQLCandidateStart(t.Context(), ref, store.revision, request, at)
	if err == nil || len(result.Change.Mutations) != 0 || result.Admission != nil {
		t.Fatalf("an uncommitted grant produced a start intent: %+v %v", result, err)
	}
}

func mySQLCandidateStartRecordFixture(t *testing.T) (*mvccStore, *Repository, AttemptRef, MySQLCandidateStartRequest,
	mysqlCandidateStartAuthority, time.Time,
) {
	t.Helper()
	store, _, ref, now := nativeCutoverFixtureWithPublication(
		t,
		func(_ time.Time, plan *change.Plan) func(workexecution.Task, workexecution.Item) (workqueue.Change, error) {
			plan.Mode, plan.EndpointEpoch, plan.Maintenance = change.Direct, 0, true
			return nil
		},
	)
	repository, err := NewRepository(sourceStageRevisionStore{store})
	if err != nil {
		t.Fatal(err)
	}
	state, err := repository.load(t.Context(), ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	plan := state.state.Plan
	verified := mySQLFinalDataRequestFixture(plan)
	generation, err := verified.Observation.Candidate.Generation()
	if err != nil {
		t.Fatal(err)
	}
	proof, err := plan.Reference()
	if err != nil {
		t.Fatal(err)
	}
	effect := change.Effect{
		Plan:     proof,
		Sequence: 4,
		Step:     change.EnableCandidate,
		After:    testInput("b"),
		Target:   generation,
	}
	process, guard, err := repository.readMySQLCurrentStartProcess(
		t.Context(),
		ref,
		store.revision,
		state.view.ExecutorRevision,
	)
	if err != nil {
		t.Fatal(err)
	}
	request := MySQLCandidateStartRequest{Grant: effect, GrantRevision: store.revision,
		FinalDataProof: effect.After, Candidate: verified.Observation}
	authority := mysqlCandidateStartAuthority{
		grant: PreparedInstanceGrant{PreparedGrant: PreparedGrant{Effect: effect, ReplayRevision: store.revision,
			Change: workqueue.Change{Conditions: []keyvalue.Condition{guard}}}},
		final: change.Receipt{Proof: effect.After}, verified: verified, attempt: state.view.Attempt.Attempt,
		grantedAt: now, process: process,
	}
	return store, repository, ref, request, authority, now
}
