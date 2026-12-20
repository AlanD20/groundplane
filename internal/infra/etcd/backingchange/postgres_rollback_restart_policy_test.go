package backingchange

import (
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func verifyPostgresRollbackRestartPublication(
	t *testing.T,
	store *mvccStore,
	repo *Repository,
	loaded postgresRollbackSnapshot,
	ref AttemptRef,
	at time.Time,
) {
	t.Helper()
	ctx := t.Context()
	loaded.source.OriginalRuntime.Target.RestartPolicy = change.RestartPolicy{Name: "no"}
	if _, err := repo.postgresRollbackRestartPublicationGuards(ctx, loaded, ref); err != nil {
		t.Fatalf("already disabled original requires an unnecessary update: %v", err)
	}
	loaded.source.OriginalRuntime.Target.RestartPolicy = change.RestartPolicy{Name: "on-failure", MaximumRetryCount: 3}
	if _, err := repo.postgresRollbackRestartPublicationGuards(ctx, loaded, ref); err == nil {
		t.Fatal("terminal publication was prepared while automatic restart was disabled")
	}
	action := postgresRollbackExpectedRestartAction(loaded)
	changed := action
	changed.Policy.MaximumRetryCount++
	at = at.Add(time.Second)
	if err := validatePostgresRollbackRestartStage(loaded, changed, at); err == nil {
		t.Fatal("restart action accepted a changed retry limit")
	}
	if err := validatePostgresRollbackRestartStage(loaded, action, at); err != nil {
		t.Fatalf("exact original policy could not be committed: %v", err)
	}
	key, receiptKey := postgresRollbackRestartActionKey(ref.WorkID), postgresRollbackRestartReceiptKey(ref.WorkID)
	admission := storedPostgresRollbackRestartAction{Attempt: ref, Action: action, RecordedAt: at}
	value, err := encode(postgresRollbackRestartActionKind, admission)
	if err != nil {
		t.Fatal(err)
	}
	revision := store.commit(t, workqueue.Change{Conditions: []keyvalue.Condition{{Key: key}},
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: value}}})
	markFixtureFirstVersion(store, key)
	loaded.view.Work.ReadRevision = revision
	if _, err := repo.postgresRollbackRestartPublicationGuards(ctx, loaded, ref); err == nil {
		t.Fatal("an accepted policy update without readback allowed settlement")
	}
	receipt := storedPostgresRollbackRestartReceipt{Attempt: ref, RecordedAt: at.Add(time.Second),
		Report: PostgresRollbackRestartReport{
			ActionRevision: revision,
			Action:         action,
			ObservedAt:     at.Add(time.Second),
		}}
	value, err = encode(postgresRollbackRestartReceiptKind, receipt)
	if err != nil {
		t.Fatal(err)
	}
	committed := store.commit(
		t,
		workqueue.Change{Conditions: []keyvalue.Condition{{Key: key, ModRevision: revision}, {Key: receiptKey}},
			Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: receiptKey, Value: value}}},
	)
	markFixtureFirstVersion(store, receiptKey)
	loaded.view.Work.ReadRevision = committed
	guards, err := repo.postgresRollbackRestartPublicationGuards(ctx, loaded, ref)
	if err != nil || len(guards) != 2 || guards[0].ModRevision != revision || guards[1].ModRevision != committed {
		t.Fatalf("exact policy readback did not bind terminal CAS: %+v, %v", guards, err)
	}
	store.commit(
		t,
		workqueue.Change{Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: receiptKey, Value: value}}},
	)
	result, err := store.Transact(ctx, guards, nil)
	if err != nil || result.Succeeded {
		t.Fatalf("rewritten policy readback escaped terminal CAS: %+v, %v", result, err)
	}
}
