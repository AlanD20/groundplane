package backingchange

import (
	"encoding/hex"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestPostgresReplicationSlotAdmissionUsesOneNativeCAS(t *testing.T) {
	t.Parallel()
	verifyPostgresReplicationSlotAdmission(t, false, false)
}

func TestPostgresReplicationDirectEndpointUsesServingReadback(t *testing.T) {
	t.Parallel()
	verifyPostgresReplicationSlotAdmission(t, true, false, seedReviewedPostgresReplicationPredecessor(t))
}

func TestPostgresReplicationProtectedCleanupThroughBoundedWAL(t *testing.T) {
	t.Parallel()
	verifyPostgresReplicationSlotAdmission(t, true, true)
}

func verifyPostgresReplicationSlotAdmission(
	t *testing.T,
	direct, installBound bool,
	ownerSetup ...nativeCutoverOwnerSetup,
) {
	t.Helper()
	ctx := t.Context()
	store, repository, ref, now := postgresReplicationBridgeFixtureWithRuntime(t, true, direct, ownerSetup...)
	reviewKey := postgresReplicationSlotReviewKey(ref.WorkID)
	markFixtureFirstVersion(store, reviewKey)
	if _, err := repository.PreparePostgresReplicationSlotAdmission(ctx, ref, store.revision, store.revision, nil, now); err == nil {
		t.Fatal("replication slot lookup did not require a pending VerifyCandidate grant")
	}
	parent, err := repository.PrepareGrant(ctx, ref, store.revision, 1, now)
	if err != nil {
		t.Fatal(err)
	}
	parentRevision := store.commit(t, parent.Change)
	markFixtureFirstVersion(store, GrantKey(ref.WorkID, 1))
	loaded, err := repository.load(ctx, ref, parentRevision)
	if err != nil {
		t.Fatal(err)
	}
	plan := loaded.state.Plan
	intent, err := change.NewPostgresReplicationSlotIntent(loaded.view.Attempt.Attempt, parent.Effect,
		change.RuntimeGeneration{Runtime: *plan.PriorRuntime, VolumeID: plan.PriorVolume}, [16]byte{12}, 1024*1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	bridgeAt := now
	walLimit := int64(256 * 1024 * 1024)
	if installBound {
		installed, _, _, _ := commitTestPostgresReplicationWAL(t, store, repository, ref, parentRevision, now)
		bridgeAt, walLimit = installed.ObservedAt.Add(time.Second), installed.WALKeepLimit
	}
	observed := change.PostgresReplicationSlotPreflight{Intent: intent, SlotAbsent: true,
		Source:     postgres16protocol.ReplicationIdentity{SystemID: "886621221", Timeline: 1, FlushLSN: "0/1234"},
		ObservedAt: bridgeAt.Add(time.Second), WALKeepLimit: walLimit}
	admittedAt := bridgeAt.Add(2 * time.Second)
	if _, err := repository.PreparePostgresReplicationSlotAdmission(ctx, ref, store.revision, parentRevision, &observed, admittedAt); err == nil {
		t.Fatal("slot dispatch was admitted without a committed bridge attachment")
	}
	commitStandbyTestBridge(t, store, repository, ref, parentRevision, bridgeAt)
	if _, err := repository.PreparePostgresReplicationSlotAdmission(ctx, ref, store.revision, parentRevision, nil, admittedAt); err == nil {
		t.Fatal("lookup manufactured an admission for a slot with no commit")
	}
	for _, mutate := range []func(*change.PostgresReplicationSlotPreflight){
		func(value *change.PostgresReplicationSlotPreflight) { value.Intent.Slot += "a" },
		func(value *change.PostgresReplicationSlotPreflight) { value.SlotAbsent = false },
		func(value *change.PostgresReplicationSlotPreflight) { value.ObservedAt = now.Add(-time.Millisecond) },
		func(value *change.PostgresReplicationSlotPreflight) { value.WALKeepLimit = -1 },
		func(value *change.PostgresReplicationSlotPreflight) { value.WALKeepLimit = 1024*1024*1024 + 1 },
	} {
		wrong := observed
		mutate(&wrong)
		if _, err := repository.PreparePostgresReplicationSlotAdmission(ctx, ref, store.revision, parentRevision, &wrong, admittedAt); err == nil {
			t.Fatalf("unsafe or changed slot preflight was admitted: %+v", wrong)
		}
	}
	verifyPostgresReplicationSlotCAS(t, store, repository, ref, parentRevision, observed, admittedAt)
}

func verifyPostgresReplicationSlotCAS(
	t *testing.T,
	store *mvccStore,
	repository *Repository,
	ref AttemptRef,
	parentRevision int64,
	observed change.PostgresReplicationSlotPreflight,
	at time.Time,
) {
	t.Helper()
	ctx := t.Context()
	prepare := func() PreparedPostgresReplicationSlotAdmission {
		t.Helper()
		action, err := repository.PreparePostgresReplicationSlotAdmission(
			ctx,
			ref,
			store.revision,
			parentRevision,
			&observed,
			at,
		)
		if err != nil || len(action.Change.Mutations) != 1 || action.ReplayRevision != 0 ||
			!action.RecordedAt.Equal(at) {
			t.Fatalf("exact fresh slot action was not prepared: %+v %v", action, err)
		}
		return action
	}
	first, competing := prepare(), prepare()
	committed := store.commit(t, first.Change)
	actionKey := postgresReplicationSlotActionKey(ref.WorkID)
	markFixtureFirstVersion(store, actionKey)
	result, err := store.Transact(ctx, competing.Change.Conditions, competing.Change.Mutations)
	if err != nil || result.Succeeded {
		t.Fatalf("concurrent authority admitted duplicate SQL dispatch: %+v %v", result, err)
	}
	replayed, err := repository.PreparePostgresReplicationSlotAdmission(
		ctx,
		ref,
		store.revision,
		parentRevision,
		nil,
		at.Add(time.Minute),
	)
	if err != nil || replayed.ReplayRevision != committed || len(replayed.Change.Mutations) != 0 ||
		replayed.Preflight != observed || !replayed.RecordedAt.Equal(at) {
		t.Fatalf("saved checkpoint replay lost immutable preflight: %+v %v", replayed, err)
	}
	wrong := observed
	wrong.Source.Timeline++
	if _, err := repository.PreparePostgresReplicationSlotAdmission(ctx, ref, store.revision, parentRevision, &wrong, at.Add(time.Second)); err == nil {
		t.Fatal("exact replay accepted a different WAL timeline")
	}
	if err := repository.ConfirmGrantReplay(ctx, replayed.Change.Conditions); err != nil {
		t.Fatal(err)
	}
	seedBinding := verifyPostgresReplicationSlotReceipt(
		t,
		store,
		repository,
		ref,
		parentRevision,
		committed,
		observed,
		at,
	)
	launch := verifyPostgresReplicationSeedLaunch(
		t,
		store,
		repository,
		ref,
		parentRevision,
		seedBinding,
		at.Add(3*time.Second),
	)
	seed := verifyPostgresReplicationSeedReceipt(t, store, repository, ref, parentRevision, seedBinding, launch)
	standby := verifyPostgresReplicationStandbyLaunch(t, store, repository, ref, parentRevision, seed)
	observation := verifyPostgresReplicationStandbyObservation(t, store, repository, ref, parentRevision, standby)
	store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: workqueue.HostForwardFenceKey(ref.Executor.HostID), Value: []byte("host no longer admits forward effects"),
	}}})
	if err := repository.ConfirmGrantReplay(ctx, replayed.Change.Conditions); err == nil {
		t.Fatal("historical replay bypassed the live host forward fence")
	}
	if err := repository.ConfirmGrantReplay(ctx, seedBinding.Conditions); err == nil {
		t.Fatal("saved seed binding bypassed the live host forward fence")
	}
	if err := repository.ConfirmGrantReplay(ctx, launch.Change.Conditions); err == nil {
		t.Fatal("read-only launch replay bypassed the live host forward fence")
	}
	if err := repository.ConfirmGrantReplay(ctx, seed.Change.Conditions); err == nil {
		t.Fatal("read-only seed receipt replay bypassed the live host forward fence")
	}
	if err := repository.ConfirmGrantReplay(ctx, standby.Change.Conditions); err == nil {
		t.Fatal("read-only standby launch replay bypassed the live host forward fence")
	}
	if err := repository.ConfirmGrantReplay(ctx, observation.Change.Conditions); err == nil {
		t.Fatal("read-only standby observation replay bypassed the live host forward fence")
	}
}

func configurePostgresReplicationSlotTestPlan(
	t *testing.T,
) func(time.Time, *change.Plan) func(workexecution.Task, workexecution.Item) (workqueue.Change, error) {
	t.Helper()
	return func(now time.Time, plan *change.Plan) func(workexecution.Task, workexecution.Item) (workqueue.Change, error) {
		plan.Operation, plan.RecoveryPoint, plan.RestoreArtifact, plan.PriorAbsence = change.ChangeRuntime, "", nil, nil
		pin := change.PostgresReplicationRuntimePin{
			Target:  postgresReplicationOriginalFixtureTarget(*plan, now),
			Storage: change.PostgresStorageIdentity{Device: 1, Inode: 2}, ConfigHash: strings.Repeat("c", 64),
		}
		source, err := pin.Reference(ids.New(ids.KindPlan))
		if err != nil {
			t.Fatal(err)
		}
		plan.PriorRuntime = &source.Runtime
		review := PostgresReplicationSlotReview{
			Source:                  pin,
			AllocationNonce:         [16]byte{12},
			MaximumRetainedWALBytes: 1024 * 1024 * 1024,
			SeedTools:               postgresReplicationToolFixture(),
		}
		return func(task workexecution.Task, item workexecution.Item) (workqueue.Change, error) {
			return PreparePostgresReplicationSlotReview(task, item, *plan, review)
		}
	}
}

func postgresReplicationOriginalFixtureTarget(plan change.Plan, at time.Time) change.FenceTarget {
	return change.FenceTarget{Engine: change.Postgres, ContainerID: strings.Repeat("a", 64),
		ImageID: "sha256:" + strings.Repeat("b", 64), StartedAt: at.Add(-time.Hour),
		ProjectID: plan.BackingProject, EnvironmentID: plan.Environment, ServiceID: plan.Service,
		AppliedPlanID: ids.DeriveAt(
			ids.KindPlan,
			at,
			plan.ID,
			"prior-runtime",
		), RenderGeneration: 1, ComposeName: "postgres",
		DataVolumeID: plan.PriorVolume, DataVolumeKey: "pgdata"}
}

func postgresReplicationToolFixture() postgres16protocol.ManagedReleaseImage {
	hash := strings.Repeat("a", 64)
	profile := postgres16protocol.ManagedLaunchProfileSHA256()
	return postgres16protocol.ManagedReleaseImage{
		RepositoryDigest: "ghcr.io/fixture/postgres16-tools@sha256:" + strings.Repeat("b", 64),
		ImageID:          "sha256:" + strings.Repeat("d", 64),
		Manifest: postgres16protocol.ManagedReleaseManifest{
			Schema: 1, OS: "linux", Architecture: "amd64", PostgreSQLMajor: 16,
			HelperSHA256: hash, GateSHA256: hash, PGDumpSHA256: hash, PGRestoreSHA256: hash,
			PSQLSHA256: hash, LaunchProfileSHA256: hex.EncodeToString(profile[:]), GateSeccompSHA256: hash,
		},
	}
}
