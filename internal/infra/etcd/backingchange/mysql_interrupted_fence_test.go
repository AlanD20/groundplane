package backingchange

import (
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestMySQLInterruptedFenceRequiresRecordedShutdownOrReviewedAbsence(t *testing.T) {
	ctx := t.Context()
	store, _, ref, now := nativeCutoverFixture(t)
	repository, err := NewRepository(sourceStageRevisionStore{store})
	if err != nil {
		t.Fatal(err)
	}
	grantRevision := store.revision
	target := mySQLFenceTestTarget(now)
	prior := executionplan.BackingInstancePriorProof{
		Runtime: &change.DirectPredecessor{Target: target, ServingRevision: grantRevision - 1},
	}
	absent := executionplan.BackingInstancePriorProof{
		Absence: &change.DirectPredecessorAbsence{ConsumerDockerID: strings.Repeat("a", 64)},
	}
	read := func(prior executionplan.BackingInstancePriorProof) (mysqlFenceActionSet, error) {
		return repository.readInterruptedMySQLFenceActions(ctx, ref, store.revision, grantRevision, prior)
	}
	missing, err := read(absent)
	if err != nil || len(missing.conditions) != 2 || missing.disabledRevision != 0 || missing.shutdownRevision != 0 {
		t.Fatalf("reviewed primary absence lacked exact no-action compares: %+v %v", missing, err)
	}
	running, err := read(prior)
	if err != nil || len(running.conditions) != 0 {
		t.Fatalf("present predecessor without a shutdown admission became inspectable: %+v %v", running, err)
	}
	disabled := change.MySQLFenceActionRequest{
		GrantRevision: grantRevision,
		Action:        change.MySQLFenceDisableRestart,
		Target:        target,
		Storage: change.MySQLFenceStorage{
			Device:     5,
			Inode:      11,
			ServerUUID: "11111111-2222-3333-4444-555555555555",
		},
	}
	first, err := repository.prepareMySQLFenceAction(ctx, ref, store.revision, disabled)
	if err != nil {
		t.Fatal(err)
	}
	disableRevision := store.commit(t, first.Change)
	running, err = read(prior)
	if err != nil || len(running.conditions) != 0 {
		t.Fatalf("restart exclusion alone became a shutdown admission: %+v %v", running, err)
	}
	if _, err := read(absent); err == nil {
		t.Fatal("reviewed absence accepted a predecessor mutation")
	}
	shutdown := disabled
	shutdown.Action, shutdown.RestartDisabled = change.MySQLFenceRequestShutdown, true
	shutdown.EngineLogPrefix = change.MySQLFenceLogPrefix{Size: 1, SHA256: [32]byte{1}}
	second, err := repository.prepareMySQLFenceAction(ctx, ref, store.revision, shutdown)
	if err != nil {
		t.Fatal(err)
	}
	shutdownRevision := store.commit(t, second.Change)
	exact, err := read(prior)
	if err != nil || exact.shutdown != shutdown || exact.shutdownRevision != shutdownRevision ||
		exact.disabledRevision != disableRevision {
		t.Fatalf("exact historical shutdown was lost: %+v %v", exact, err)
	}
	disableKey := mysqlFenceActionKey(ref.WorkID, change.MySQLFenceDisableRestart)
	store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationDelete, Key: disableKey,
	}}})
	if err := repository.ConfirmGrantReplay(ctx, exact.conditions); err == nil {
		t.Fatal("lost restart exclusion did not invalidate a prepared observation")
	}
	if _, err := read(prior); err == nil {
		t.Fatal("a retained shutdown bypassed its required restart exclusion")
	}
}

func TestMySQLInterruptedFenceComparesExactGrantAndLaterReceiptAbsence(t *testing.T) {
	ctx := t.Context()
	store, _, ref, now := nativeCutoverFixtureWithPublication(t,
		func(_ time.Time, plan *change.Plan) func(workexecution.Task, workexecution.Item) (workqueue.Change, error) {
			plan.Mode, plan.EndpointEpoch, plan.Maintenance = change.Direct, 0, true
			return nil
		})
	repository, err := NewRepository(sourceStageRevisionStore{store})
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := repository.load(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	observed, err := mySQLFinalDataRequestFixture(loaded.state.Plan).Observation.Candidate.Generation()
	if err != nil {
		t.Fatal(err)
	}
	verify, err := repository.PrepareGrant(ctx, ref, store.revision, 1, now)
	if err != nil {
		t.Fatal(err)
	}
	verifyRevision := store.commit(t, verify.Change)
	ack, err := repository.PrepareReceipt(
		ctx,
		ref,
		store.revision,
		Report{
			GrantRevision: verifyRevision,
			Receipt:       change.Receipt{Effect: verify.Effect, Observed: observed, Proof: testInput("b")},
		},
		now,
	)
	if err != nil {
		t.Fatal(err)
	}
	store.commit(t, ack.Change)
	fence, err := repository.PrepareGrant(ctx, ref, store.revision, 2, now)
	if err != nil {
		t.Fatal(err)
	}
	grantRevision := store.commit(t, fence.Change)
	loaded, err = repository.load(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	guards, err := repository.readInterruptedMySQLFenceGrantGuards(ctx, ref, loaded)
	if err != nil ||
		!slices.Contains(guards, keyvalue.Condition{Key: GrantKey(ref.WorkID, 2), ModRevision: grantRevision}) ||
		!slices.Contains(guards, keyvalue.Condition{Key: mysqlFenceReceiptKey(ref.WorkID)}) {
		t.Fatalf("the exact original fence or receipt compare was missing: %+v %v", guards, err)
	}
	raced := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
	revised := putRollbackJoined(t, raced, mysqlFinalDataKey(ref.WorkID), []byte("later effect"))
	if result, err := raced.Transact(ctx, guards, []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: "/test/interrupted-fence-observation", Value: []byte("lease"),
	}}); err != nil || result.Succeeded {
		t.Fatalf("later verification raced the original fence inspection: %+v %v", result, err)
	}
	reopened, err := NewRepository(sourceStageRevisionStore{raced})
	if err != nil {
		t.Fatal(err)
	}
	loaded.view.Work.ReadRevision = revised
	if _, err := reopened.readInterruptedMySQLFenceGrantGuards(ctx, ref, loaded); err == nil {
		t.Fatal("the current view recognized an earlier fence after later evidence appeared")
	}
}
