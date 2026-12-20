package backingchange

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestMySQLBootstrapDurableReplayAndMissingRecordedBoot(t *testing.T) {
	ctx := context.Background()
	store, _, ref, now := nativeCutoverFixture(t)
	repository, err := NewRepository(sourceStageRevisionStore{store})
	if err != nil {
		t.Fatal(err)
	}
	binding := MySQLBootstrapBinding{Attempt: ref, GrantRevision: store.revision,
		RuntimeInput: testInput("e"), ArtifactInput: testInput("d"), BootSHA256: strings.Repeat("b", 64),
		Deadline: now.AddDate(0, 0, 1)}
	bootKey := CandidateLaunchKey(ref.WorkID)
	authority := workqueue.Change{Conditions: []keyvalue.Condition{{Key: bootKey}}}
	seals := 0
	seal := func(_ context.Context, requested MySQLBootstrapBinding) (MySQLBootstrapCredential, error) {
		seals++
		ciphertext := []byte{0xc7, byte(seals), 0x4a}
		digest := sha256.Sum256(ciphertext)
		return MySQLBootstrapCredential{
			Binding:          requested,
			Ciphertext:       ciphertext,
			CiphertextSHA256: hex.EncodeToString(digest[:]),
		}, nil
	}
	first, err := repository.prepareMySQLBootstrapRecord(ctx, binding, store.revision, 0, authority, seal)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Credential.Clear()
	defer keyvalue.ClearMutationValues(first.Change.Mutations)
	concurrent, err := repository.prepareMySQLBootstrapRecord(ctx, binding, store.revision, 0, authority, seal)
	if err != nil {
		t.Fatal(err)
	}
	defer concurrent.Credential.Clear()
	defer keyvalue.ClearMutationValues(concurrent.Change.Mutations)
	originalRevision := store.commit(t, first.Change)
	race, err := store.Transact(ctx, concurrent.Change.Conditions, concurrent.Change.Mutations)
	if err != nil || race.Succeeded {
		t.Fatalf("concurrent issuance replaced the credential: %#v, %v", race, err)
	}
	bootRevision := store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: bootKey, Value: []byte("durable boot"),
	}}})
	authority.Conditions[0].ModRevision = bootRevision
	replay, err := repository.prepareMySQLBootstrapRecord(ctx, binding, store.revision, bootRevision, authority, seal)
	if err != nil {
		t.Fatal(err)
	}
	defer replay.Credential.Clear()
	if replay.ReplayRevision != originalRevision || len(replay.Change.Mutations) != 0 ||
		!bytes.Equal(replay.Credential.Ciphertext, first.Credential.Ciphertext) || seals != 2 {
		t.Fatal("boot replay did not use the first committed credential")
	}
	rebound := binding
	rebound.BootSHA256 = strings.Repeat("f", 64)
	if _, err := repository.prepareMySQLBootstrapRecord(ctx, rebound, store.revision, bootRevision, authority, seal); err == nil {
		t.Fatal("credential was replayed for a different boot digest")
	}
	store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationDelete, Key: mysqlBootstrapKey(ref),
	}}})
	if _, err := repository.prepareMySQLBootstrapRecord(ctx, binding, store.revision, bootRevision, authority, seal); err == nil ||
		seals != 2 {
		t.Fatal("missing credential was regenerated for a recorded boot")
	}
}
