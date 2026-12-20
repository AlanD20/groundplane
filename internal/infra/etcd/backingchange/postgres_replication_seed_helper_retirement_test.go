package backingchange

import (
	"maps"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func verifyInterruptedPostgresReplicationSeedHelperRetirement(
	t *testing.T,
	source *mvccStore,
	ref AttemptRef,
	actor workexecution.Identity,
	scope InterruptedPostgresReplicationSlot,
	at time.Time,
) {
	t.Helper()
	ctx := t.Context()
	ctxStore := &mvccStore{records: maps.Clone(source.records), revision: source.revision}
	repository, err := NewRepository(ctxStore)
	if err != nil {
		t.Fatal(err)
	}
	stage, err := change.PostgresReplicationSeedStageVolume(ref.AttemptID)
	if err != nil {
		t.Fatal(err)
	}
	before := change.PostgresReplicationSeedHelperPreflight{SlotReceiptRevision: scope.ReceiptRevision, ObservedAt: at,
		Helper: change.PostgresReplicationSeedLaunch{
			SlotReceiptEvidence: scope.ReceiptEvidence, SlotReceiptRevision: scope.ReceiptRevision,
			CandidateInput: scope.Plan.CandidateInput, CandidateVolume: scope.Plan.CandidateVolume,
			HelperContainerID: strings.Repeat("3", 64), HelperConfigSHA256: strings.Repeat("c", 64),
			StageVolume: stage, StageStorage: change.PostgresStorageIdentity{Device: 1, Inode: 80},
			ToolRepository: scope.Slot.SeedTools.RepositoryDigest, ToolImageID: scope.Slot.SeedTools.ImageID,
			ObservedAt: at, CreatedOnly: true,
		}}
	for _, edit := range []func(*change.PostgresReplicationSeedHelperPreflight){
		func(bad *change.PostgresReplicationSeedHelperPreflight) { bad.Helper.ToolRepository += "-other" },
		func(bad *change.PostgresReplicationSeedHelperPreflight) {
			bad.Helper.ToolImageID = "sha256:" + strings.Repeat("f", 64)
		},
		func(bad *change.PostgresReplicationSeedHelperPreflight) {
			bad.Helper.HelperContainerID = scope.Slot.Source.Target.ContainerID
		},
		func(bad *change.PostgresReplicationSeedHelperPreflight) {
			bad.Helper.StageStorage = scope.Slot.Source.Storage
		},
		func(bad *change.PostgresReplicationSeedHelperPreflight) { bad.Helper.CreatedOnly = false },
		func(bad *change.PostgresReplicationSeedHelperPreflight) {
			bad.Helper.SlotReceiptEvidence.SHA256 = strings.Repeat("f", 64)
		},
		func(bad *change.PostgresReplicationSeedHelperPreflight) {
			bad.Helper.ObservedAt = scope.Forward.Deadline.Add(-time.Nanosecond)
		},
	} {
		bad := before
		edit(&bad)
		if _, err := repository.PrepareInterruptedPostgresReplicationSeedHelperRetirement(ctx, ref, ctxStore.revision, actor,
			scope.ReceiptRevision, &bad, at); err == nil {
			t.Fatal("foreign or started seed helper received cleanup authority")
		}
	}
	grantRevision := commitTestPostgresSeedHelperRetirementGrant(t, ctxStore, repository, ref, actor, before, at)
	next := actor
	next.Generation++
	installPostgresReplicationInterruptionReplacement(t, ctxStore, next)
	expiry := at.Add(change.PostgresReplicationSeedHelperRetirementWindow)
	if _, err := repository.PrepareInterruptedPostgresReplicationSeedHelperRetirement(ctx, ref, ctxStore.revision, next, scope.ReceiptRevision,
		nil, expiry.Add(-time.Nanosecond)); err == nil {
		t.Fatal("replacement reopened the unresolved helper grant before expiry")
	}
	replay, err := repository.PrepareInterruptedPostgresReplicationSeedHelperRetirement(
		ctx,
		ref,
		ctxStore.revision,
		next,
		scope.ReceiptRevision,
		nil,
		expiry,
	)
	if err != nil || replay.GrantRevision != grantRevision || replay.ReplayRevision != grantRevision ||
		!replay.Grant.Replay ||
		replay.Grant.Preflight != before ||
		len(replay.Change.Mutations) != 0 {
		t.Fatalf("positive grant replay exceeded immutable helper custody: %+v %v", replay, err)
	}
	observed := change.PostgresReplicationSeedHelperRetired{
		GrantRevision: grantRevision,
		Actor:         next,
		ObservedAt:    expiry,
	}
	result, err := repository.PrepareInterruptedPostgresReplicationSeedHelperRetired(
		ctx,
		ref,
		ctxStore.revision,
		next,
		scope.ReceiptRevision,
		grantRevision,
		&observed,
		expiry,
	)
	if err != nil || len(result.Change.Mutations) != 1 || result.Evidence.Validate() != nil {
		t.Fatalf("positive absence of the consumed helper was not prepared: %+v %v", result, err)
	}
	raced := &mvccStore{records: maps.Clone(ctxStore.records), revision: ctxStore.revision}
	raced.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: postgresReplicationSeedLaunchKey(ref.WorkID), Value: []byte("late Seed launch"),
	}}})
	if committed, err := raced.Transact(ctx, result.Change.Conditions, result.Change.Mutations); err != nil ||
		committed.Succeeded {
		t.Fatalf("a competing Seed launch raced the helper absence proof: %+v %v", committed, err)
	}
	receipt := ctxStore.commit(t, result.Change)
	markFixtureFirstVersion(ctxStore, postgresReplicationSeedHelperRetiredKey(ref.WorkID))
	later := expiry.Add(time.Hour)
	saved, err := repository.PrepareInterruptedPostgresReplicationSeedHelperRetired(
		ctx,
		ref,
		ctxStore.revision,
		next,
		scope.ReceiptRevision,
		grantRevision,
		&observed,
		later,
	)
	if err != nil || saved.ReplayRevision != receipt || saved.Evidence != result.Evidence ||
		saved.Retired != observed ||
		len(saved.Change.Mutations) != 0 {
		t.Fatalf("old helper receipt replay lost exact proof: %+v %v", saved, err)
	}
}

func commitTestPostgresSeedHelperRetirementGrant(
	t *testing.T,
	store *mvccStore,
	repository *Repository,
	ref AttemptRef,
	actor workexecution.Identity,
	before change.PostgresReplicationSeedHelperPreflight,
	at time.Time,
) int64 {
	t.Helper()
	ctx := t.Context()
	lookup, err := repository.PrepareInterruptedPostgresReplicationSeedHelperRetirement(
		ctx,
		ref,
		store.revision,
		actor,
		before.SlotReceiptRevision,
		nil,
		at,
	)
	if err != nil || !lookup.Absent || len(lookup.Change.Mutations) != 0 {
		t.Fatalf("helper lookup claimed unrecorded authority: %+v %v", lookup, err)
	}
	grant, err := repository.PrepareInterruptedPostgresReplicationSeedHelperRetirement(
		ctx,
		ref,
		store.revision,
		actor,
		before.SlotReceiptRevision,
		&before,
		at,
	)
	if err != nil || len(grant.Change.Mutations) != 1 || grant.Grant.Replay || grant.Grant.Preflight != before {
		t.Fatalf("exact helper preflight did not receive one cleanup grant: %+v %v", grant, err)
	}
	revision := store.commit(t, grant.Change)
	markFixtureFirstVersion(store, postgresReplicationSeedHelperRetirementKey(ref.WorkID))
	if result, err := store.Transact(ctx, grant.Change.Conditions, grant.Change.Mutations); err != nil ||
		result.Succeeded {
		t.Fatalf("helper grant rewrote committed one-use authority: %+v %v", result, err)
	}
	return revision
}
