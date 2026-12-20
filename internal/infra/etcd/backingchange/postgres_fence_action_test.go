package backingchange

import (
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestPostgresFenceActionReopensLegacyAdmissionWithoutInferringTime(t *testing.T) {
	store, repository, ref, grantedAt := nativeCutoverFixture(t)
	request := PostgresFenceActionRequest{
		GrantRevision: store.revision,
		Action:        PostgresFenceDisableRestart,
		Target: change.FenceTarget{
			ContainerID:   "original",
			StartedAt:     grantedAt.Add(-time.Hour),
			RestartPolicy: change.RestartPolicy{Name: "unless-stopped"},
		},
		Storage: change.PostgresStorageIdentity{Device: 1, Inode: 2},
	}
	old, err := encode(postgresFenceActionKind, storedPostgresFenceAction{Attempt: ref, Request: request})
	if err != nil {
		t.Fatal(err)
	}
	disabledKey := postgresFenceActionKey(ref.WorkID, request.Action)
	disabledRevision := store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: disabledKey, Value: old,
	}}})
	markFixtureFirstVersion(store, disabledKey)
	at := grantedAt.Add(time.Second)
	replay, err := repository.preparePostgresFenceActionRecord(
		t.Context(),
		ref,
		disabledRevision,
		request,
		grantedAt,
		at,
	)
	if err != nil || replay.ReplayRevision != disabledRevision || !replay.AdmittedAt.IsZero() ||
		len(replay.Change.Mutations) != 0 {
		t.Fatalf("legacy admission replay = %#v, %v", replay, err)
	}
	request.Action, request.RestartDisabled = PostgresFenceRequestShutdown, true
	next, err := repository.preparePostgresFenceActionRecord(t.Context(), ref, disabledRevision, request, grantedAt, at)
	if err != nil || !next.AdmittedAt.Equal(at) || next.ReplayRevision != 0 {
		t.Fatalf("fresh shutdown after legacy disable = %#v, %v", next, err)
	}
	shutdownRevision := store.commit(t, next.Change)
	markFixtureFirstVersion(store, postgresFenceActionKey(ref.WorkID, request.Action))
	actions, err := repository.readPostgresFenceActions(t.Context(), ref, shutdownRevision, request.GrantRevision,
		request.Target, request.Storage)
	if err != nil || actions.DisabledRevision != disabledRevision || !actions.DisabledAt.IsZero() ||
		actions.ShutdownRevision != shutdownRevision || !actions.ShutdownAt.Equal(at) {
		t.Fatalf("mixed retained action evidence = %#v, %v", actions, err)
	}
	if _, err := repository.preparePostgresFenceActionRecord(t.Context(), ref, shutdownRevision, request,
		grantedAt, grantedAt); err == nil {
		t.Fatal("shutdown admission from the future was accepted on replay")
	}
}
