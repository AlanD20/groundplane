package backingchange

import (
	"slices"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// BAK-24: only the first acknowledged loader may run. Lost responses use a
// lookup under the original boot compare, without another store mutation.
func TestMySQLLoaderCheckpointKeepsFirstHelperAndStage(t *testing.T) {
	ctx := t.Context()
	store, _, ref, _ := nativeCutoverFixture(t)
	repository, err := NewRepository(sourceStageRevisionStore{store})
	if err != nil {
		t.Fatal(err)
	}
	bootKey := CandidateLaunchKey(ref.WorkID)
	bootRevision := store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: bootKey, Value: []byte("recorded boot"),
	}}})
	bootGuard := keyvalue.Condition{Key: bootKey, ModRevision: bootRevision}
	authority := workqueue.Change{Conditions: []keyvalue.Condition{bootGuard}}
	key := mysqlLoaderKey(ref.WorkID)
	observation := executionplan.MySQLLoaderObservation{ContainerID: strings.Repeat("1", 64),
		HelperID: strings.Repeat("2", 64), HelperRequestSHA256: strings.Repeat("3", 64),
		StageVolumeName: "gp-mysql-instance-" + strings.ToLower(ref.AttemptID), StageDevice: 7, StageInode: 17}
	validate := func(observed executionplan.MySQLLoaderObservation) error {
		if observed.StageVolumeName != observation.StageVolumeName {
			return conflict("MySQL tool stage was substituted")
		}
		return nil
	}
	first, err := prepareCandidateCheckpoint(ctx, repository, authority, key,
		store.revision, bootRevision, &observation, validate)
	if err != nil || first.ReplayRevision != 0 || !slices.Contains(first.Change.Conditions, bootGuard) ||
		len(first.Change.Mutations) != 1 {
		t.Fatalf("first pre-start checkpoint failed: %+v %v", first, err)
	}
	loaderRevision := store.commit(t, first.Change)
	lookup, err := prepareCandidateCheckpoint(ctx, repository, authority, key,
		store.revision, bootRevision, nil, validate)
	if err != nil || lookup.ReplayRevision != loaderRevision || lookup.Observation == nil ||
		*lookup.Observation != observation ||
		len(lookup.Change.Mutations) != 0 ||
		!slices.Contains(lookup.Change.Conditions, bootGuard) ||
		!slices.Contains(lookup.Change.Conditions, keyvalue.Condition{Key: key, ModRevision: loaderRevision}) {
		t.Fatalf("lost response could not recover the exact committed helper: %+v %v", lookup, err)
	}
	for _, change := range []func(*executionplan.MySQLLoaderObservation){
		func(value *executionplan.MySQLLoaderObservation) { value.HelperID = strings.Repeat("4", 64) },
		func(value *executionplan.MySQLLoaderObservation) { value.StageInode++ },
		func(value *executionplan.MySQLLoaderObservation) { value.StageDevice++ },
	} {
		changed := observation
		change(&changed)
		if _, err := prepareCandidateCheckpoint(ctx, repository, authority, key,
			store.revision, bootRevision, &changed, validate); err == nil {
			t.Fatal("checkpoint replay accepted replacement helper or stage")
		}
	}
	if result, err := store.Transact(ctx, first.Change.Conditions, first.Change.Mutations); err != nil ||
		result.Succeeded {
		t.Fatal("the first writer's stale CAS admitted another start")
	}
	if _, err := prepareCandidateCheckpoint(ctx, repository, authority, key, store.revision, loaderRevision,
		nil, validate); err == nil {
		t.Fatal("loader checkpoint accepted without an earlier boot record")
	}
}

func TestPrepareMySQLLoaderCannotInventBootOrGrant(t *testing.T) {
	store, repository, ref, now := nativeCutoverFixture(t)
	loaded, err := repository.load(t.Context(), ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	attempt, err := workexecution.EncodeAgentAttempt(loaded.view.Attempt.Attempt)
	if err != nil {
		t.Fatal(err)
	}
	scope := &agentpb.BackingChangeLaunchRequest{Attempt: attempt, EffectSequence: 1,
		GrantRevision: store.revision, Action: &agentpb.BackingChangeLaunchRequest_Lookup{Lookup: true}}
	before := store.revision
	if _, err := repository.PrepareMySQLLoader(t.Context(), ref, before, scope, nil, now); err == nil ||
		store.revision != before {
		t.Fatal("loader checkpoint admitted before VerifyCandidate grant or boot")
	}
}
