package backingchange

import (
	"crypto/sha256"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestPostgresRollbackFenceGrantCommitsOnceWithNativeCheckpoint(t *testing.T) {
	for _, race := range []bool{false, true} {
		name := "co-committed replay"
		if race {
			name = "original lock changed before commit"
		}
		t.Run(name, func(t *testing.T) {
			store, repository, ref, at := nativeCutoverFixture(t)
			forward, err := repository.load(t.Context(), ref, store.revision)
			if err != nil {
				t.Fatal(err)
			}
			source, progress := postgresRollbackFenceFixture(t, forward.state.Plan, at)
			stateKey, grantKey := postgresRollbackStateKey(ref.WorkID), postgresRollbackFenceGrantKey(ref.WorkID)
			state := storedPostgresRollback{
				TaskID:   ref.TaskID,
				WorkID:   ref.WorkID,
				Plan:     source.Plan,
				Progress: progress,
				Locks:    forward.state.Locks,
			}
			raw, err := encode(postgresRollbackStateKind, state)
			if err != nil {
				t.Fatal(err)
			}
			ownerLock := hierarchy.EnvironmentOperationLockKey(state.Locks[0].EnvironmentID)
			previous := store.at(ownerLock, store.revision)
			published := store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{
				{Type: keyvalue.MutationPut, Key: stateKey, Value: raw},
				{Type: keyvalue.MutationPut, Key: ownerLock, Value: previous.Value},
			}})
			preflight := PostgresRollbackPreflight{
				Original:   source.OriginalFence,
				Serving:    source.Serving.Candidate,
				ObservedAt: at.Add(time.Second),
			}
			guards := []keyvalue.Condition{
				{Key: stateKey, ModRevision: published},
				{Key: grantKey},
				{Key: ownerLock, ModRevision: published},
			}
			loaded := postgresRollbackSnapshot{
				view:          forward.view,
				state:         state,
				stateRevision: published,
				source:        source,
			}
			prepared, err := preparePostgresRollbackFenceTransition(
				loaded,
				ref,
				preflight,
				at.Add(2*time.Second),
				guards,
			)
			if err != nil || prepared.ReplayRevision != 0 || prepared.Effect.Step != change.FenceCurrent {
				t.Fatalf("first fence grant could not be prepared: %+v, %v", prepared, err)
			}
			if race {
				store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
					Type: keyvalue.MutationPut, Key: ownerLock, Value: previous.Value,
				}}})
				result, err := store.Transact(t.Context(), prepared.Change.Conditions, prepared.Change.Mutations)
				if err != nil || result.Succeeded || store.at(grantKey, store.revision) != nil ||
					store.at(workqueue.CheckpointKey(ref.AttemptID), store.revision) != nil {
					t.Fatalf("recreated identical lock authorized a partial grant: %+v, %v", result, err)
				}
				return
			}
			committed := store.commit(t, prepared.Change)
			markFixtureFirstVersion(store, grantKey)
			duplicate, err := store.Transact(t.Context(), prepared.Change.Conditions, prepared.Change.Mutations)
			if err != nil || duplicate.Succeeded {
				t.Fatalf("duplicate fresh grant reauthorized fence: %+v, %v", duplicate, err)
			}
			view, err := repository.work.ReadResumeAt(
				t.Context(),
				ref.TaskID,
				ref.WorkID,
				ref.AttemptID,
				ref.Executor,
				committed,
			)
			if err != nil {
				t.Fatal(err)
			}
			record, err := decode[storedPostgresRollback](
				postgresRollbackStateKind,
				store.at(stateKey, committed),
				stateKey,
				committed,
			)
			if err != nil {
				t.Fatal(err)
			}
			grant, lockRevision, err := openPostgresRollbackFenceGrant(
				ref,
				view,
				record,
				committed,
				store.at(grantKey, committed),
				committed,
			)
			if err != nil || grant == nil || lockRevision != published || grant.Preflight != preflight ||
				view.Checkpoint.Revision != committed || view.Checkpoint.Record.Sequence != 1 {
				t.Fatalf(
					"replay did not reopen the co-committed grant without restoring the lock revision: %+v, %v",
					grant,
					err,
				)
			}
			verifyCommittedPostgresRollbackFenceReceipt(t, store, repository, ref, view, record, grant, committed, at)
			view.Checkpoint.Record.Evidence = testInput("8")
			if grant, _, err := openPostgresRollbackFenceGrant(ref, view, record, committed, store.at(grantKey, committed), committed); err == nil ||
				grant != nil {
				t.Fatal("replay accepted a substituted native checkpoint")
			}
		})
	}
}

func verifyCommittedPostgresRollbackFenceReceipt(
	t *testing.T,
	store *mvccStore,
	repository *Repository,
	ref AttemptRef,
	view workqueue.ResumeView,
	state storedPostgresRollback,
	grant *storedPostgresRollbackFenceGrant,
	revision int64,
	at time.Time,
) {
	t.Helper()
	ctx := t.Context()
	for _, kind := range []PostgresFenceAction{PostgresFenceDisableRestart, PostgresFenceRequestShutdown} {
		raw, err := encode(
			postgresRollbackFenceActionKind,
			storedPostgresRollbackFenceAction{Attempt: ref, Request: PostgresRollbackFenceActionRequest{
				GrantRevision: revision, Action: kind, Candidate: grant.Preflight.Serving,
			}},
		)
		if err != nil {
			t.Fatal(err)
		}
		key := postgresRollbackFenceActionKey(ref.WorkID, kind)
		store.commit(
			t,
			workqueue.Change{Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}},
		)
		markFixtureFirstVersion(store, key)
	}
	loaded := postgresRollbackSnapshot{
		view:          view,
		state:         state,
		stateRevision: revision,
		grant:         grant,
		grantRevision: revision,
	}
	actions, err := repository.readPostgresRollbackFenceActions(ctx, ref, store.revision, loaded)
	if err != nil {
		t.Fatal(err)
	}
	candidate := grant.Preflight.Serving
	request := PostgresRollbackFenceReceiptRequest{
		GrantRevision: revision,
		Original:      grant.Preflight.Original,
		ObservedAt:    at.Add(4 * time.Second),
		Candidate: PostgresFencePresent{ContainerID: candidate.Prepared.ContainerID, StartedAt: candidate.StartedAt,
			FinishedAt: at.Add(3 * time.Second), Status: "exited", RestartDisabled: true,
			Storage: change.PostgresStorageIdentity{
				Device: candidate.Prepared.DataDevice,
				Inode:  candidate.Prepared.DataInode,
			}},
	}
	altered := request
	altered.Original.Storage.Inode++
	if err := validatePostgresRollbackFenceReceipt(altered, *grant, actions, request.ObservedAt, view.Attempt.Attempt.Deadline); err == nil {
		t.Fatal("accepted a different original inode while fencing the rollback candidate")
	}
	if err := validatePostgresRollbackFenceReceipt(request, *grant, postgresFenceActions{}, request.ObservedAt, view.Attempt.Attempt.Deadline); err == nil {
		t.Fatal("accepted candidate shutdown without durable action admission")
	}
	if err := validatePostgresRollbackFenceReceipt(request, *grant, actions, request.ObservedAt, view.Attempt.Attempt.Deadline); err != nil {
		t.Fatal(err)
	}
	prepared, err := preparePostgresRollbackFenceReceipt(
		loaded,
		ref,
		storedPostgresRollbackFenceReceipt{Attempt: ref, Request: request,
			DisabledRevision: actions.DisabledRevision, ShutdownRevision: actions.ShutdownRevision, RecordedAt: request.ObservedAt},
		append(
			actions.Conditions,
			keyvalue.Condition{Key: postgresRollbackStateKey(ref.WorkID), ModRevision: revision},
			keyvalue.Condition{Key: postgresRollbackFenceReceiptKey(ref.WorkID)},
		),
	)
	if err != nil {
		t.Fatal(err)
	}
	committed := store.commit(t, prepared.Change)
	markFixtureFirstVersion(store, postgresRollbackFenceReceiptKey(ref.WorkID))
	result, err := store.Transact(ctx, prepared.Change.Conditions, prepared.Change.Mutations)
	if err != nil || result.Succeeded {
		t.Fatalf("duplicate fence result wrote a second checkpoint: %+v, %v", result, err)
	}
	view, err = repository.work.ReadResumeAt(ctx, ref.TaskID, ref.WorkID, ref.AttemptID, ref.Executor, committed)
	if err != nil {
		t.Fatal(err)
	}
	stateKey, receiptKey := postgresRollbackStateKey(ref.WorkID), postgresRollbackFenceReceiptKey(ref.WorkID)
	state, err = decode[storedPostgresRollback](
		postgresRollbackStateKind,
		store.at(stateKey, committed),
		stateKey,
		committed,
	)
	if err != nil {
		t.Fatal(err)
	}
	_, saved, _, err := openPostgresRollbackFenceState(
		ref,
		view,
		state,
		committed,
		store.at(postgresRollbackFenceGrantKey(ref.WorkID), committed),
		store.at(receiptKey, committed),
		committed,
	)
	if err != nil || saved.Request != request || view.Checkpoint.Record.Sequence != 2 {
		t.Fatalf("did not reopen the exact atomically committed fence receipt: %+v, %v", saved, err)
	}
	materialView := postgresRollbackSnapshot{view: view, receipt: saved, fenceRevision: committed}
	if err := validatePostgresRollbackInspectionMaterial(materialView, committed, request.ObservedAt); err != nil {
		t.Fatalf("exact fenced inspection was denied: %v", err)
	}
	if err := validatePostgresRollbackInspectionMaterial(materialView, 0, request.ObservedAt); err == nil {
		t.Fatal("preflight configuration delivery unexpectedly remained available after the fence")
	}
	if err := validatePostgresRollbackInspectionMaterial(materialView, committed, view.Attempt.Attempt.Deadline); err == nil {
		t.Fatal("expired attempt retained access to private inspection material")
	}
	progress, err := state.Progress.Begin(state.Plan)
	if err != nil || progress.Pending.Step != change.VerifyOriginal ||
		progress.Pending.After != prepared.Receipt.Proof {
		t.Fatalf("next rollback stage did not require the exact candidate fence: %+v, %v", progress.Pending, err)
	}
	verifyPostgresRollbackOriginalCheckpoint(t, store, repository, ref, view, state, saved, committed)
}

func verifyPostgresRollbackOriginalCheckpoint(
	t *testing.T,
	store *mvccStore,
	repository *Repository,
	ref AttemptRef,
	view workqueue.ResumeView,
	state storedPostgresRollback,
	fence *storedPostgresRollbackFenceReceipt,
	fencedRevision int64,
) {
	t.Helper()
	observedAt := fence.RecordedAt.Add(time.Second)
	image := "sha256:" + strings.Repeat("d", 64)
	digest := strings.Repeat("e", 64)
	source := PostgresRollbackSource{
		OriginalFence: fence.Request.Original,
		Forward:       change.Plan{Service: view.Work.Item.Item.TargetID},
		OriginalRuntime: change.DirectPredecessor{
			Target: change.FenceTarget{
				ContainerID: fence.Request.Original.ContainerID,
				ImageID:     image,
			}, AppliedArtifactSHA256: digest,
		},
		Serving: executionplan.PostgresServingObservation{Candidate: executionplan.StartedBackingPostgresCandidate{
			Network: "gp_net_" + ids.New(
				ids.KindNetwork,
			), NetworkID: strings.Repeat("a", 64), EndpointID: strings.Repeat("b", 64),
		}},
	}
	request := PostgresRollbackOriginalRequest{FenceRevision: fencedRevision, Original: fence.Request.Original,
		Candidate: fence.Request.Candidate, OriginalImageID: image, OriginalArtifactSHA256: digest, ObservedAt: observedAt}
	changed := request
	changed.OriginalArtifactSHA256 = strings.Repeat("f", 64)
	if err := validatePostgresRollbackOriginal(changed, source, fence.Request, fence.RecordedAt, observedAt); err == nil {
		t.Fatal("original runtime verification accepted a substituted artifact digest")
	}
	changed = request
	changed.Candidate.RestartDisabled = false
	if err := validatePostgresRollbackOriginal(changed, source, fence.Request, fence.RecordedAt, observedAt); err == nil {
		t.Fatal("original runtime verification accepted a candidate no longer protected from restart")
	}
	if err := validatePostgresRollbackOriginal(request, source, fence.Request, fence.RecordedAt, observedAt); err != nil {
		t.Fatal(err)
	}
	stateKey, originalKey := postgresRollbackStateKey(ref.WorkID), postgresRollbackOriginalKey(ref.WorkID)
	prepared, err := preparePostgresRollbackOriginal(postgresRollbackSnapshot{view: view, state: state}, ref,
		storedPostgresRollbackOriginal{Attempt: ref, Request: request, RecordedAt: observedAt},
		[]keyvalue.Condition{{Key: stateKey, ModRevision: fencedRevision}, {Key: originalKey}})
	if err != nil {
		t.Fatal(err)
	}
	committed := store.commit(t, prepared.Change)
	markFixtureFirstVersion(store, originalKey)
	view, err = repository.work.ReadResumeAt(
		t.Context(),
		ref.TaskID,
		ref.WorkID,
		ref.AttemptID,
		ref.Executor,
		committed,
	)
	if err != nil {
		t.Fatal(err)
	}
	state, err = decode[storedPostgresRollback](
		postgresRollbackStateKind,
		store.at(stateKey, committed),
		stateKey,
		committed,
	)
	if err != nil {
		t.Fatal(err)
	}
	fenceRow, row := store.at(postgresRollbackFenceReceiptKey(ref.WorkID), committed), store.at(originalKey, committed)
	_, _, _, err = openPostgresRollbackFenceState(
		ref,
		view,
		state,
		committed,
		store.at(postgresRollbackFenceGrantKey(ref.WorkID), committed),
		fenceRow,
		committed,
	)
	if err != nil {
		t.Fatal(err)
	}
	saved, revision, err := openPostgresRollbackOriginal(ref, view, state, source, committed, fenceRow, row, committed)
	if err != nil || revision != committed || saved.Request != request {
		t.Fatalf("original proof did not reopen with the co-committed checkpoint: %+v, %v", saved, err)
	}
	progress, err := state.Progress.Begin(state.Plan)
	if err != nil || progress.Pending.Step != change.EnableOriginal ||
		progress.Pending.After != prepared.Receipt.Proof {
		t.Fatalf("original restart authority was not chained to exact verification: %+v, %v", progress.Pending, err)
	}
	verifyPostgresRollbackEnableCheckpoint(t, store, repository, ref, view, state, saved, committed, fenceRow, source)
}

func TestPostgresRollbackFencePreflightRequiresExactLivePair(t *testing.T) {
	_, _, _, at := nativeCutoverFixture(t)
	plan := change.Plan{
		ID:              ids.New(ids.KindPlan),
		BackingProject:  ids.New(ids.KindProject),
		Environment:     ids.New(ids.KindEnvironment),
		Service:         ids.New(ids.KindService),
		CandidateVolume: ids.New(ids.KindVolume),
		Operation:       change.RestoreInstance,
		RecoveryPoint:   ids.New(ids.KindRecoveryPoint),
		CandidateInput:  testInput("d"),
		Consumers:       testInput("e"),
	}
	artifact := testInput("f")
	plan.RestoreArtifact = &artifact
	source, _ := postgresRollbackFenceFixture(t, plan, at)
	exact := PostgresRollbackPreflight{
		Original:   source.OriginalFence,
		Serving:    source.Serving.Candidate,
		ObservedAt: at.Add(time.Second),
	}
	if err := validatePostgresRollbackPreflight(source, exact, at, at.Add(2*time.Second)); err != nil {
		t.Fatalf("exact pair could not be recognized: %v", err)
	}
	for _, edit := range []func(*PostgresRollbackPreflight){
		func(value *PostgresRollbackPreflight) { value.Original.Storage.Inode++ },
		func(value *PostgresRollbackPreflight) { value.Original.RestartDisabled = false },
		func(value *PostgresRollbackPreflight) { value.Serving.EndpointID = strings.Repeat("3", 64) },
		func(value *PostgresRollbackPreflight) {
			value.Serving.StartedAt = value.Serving.StartedAt.Add(time.Second)
		},
		func(value *PostgresRollbackPreflight) { value.ObservedAt = at.Add(-time.Second) },
	} {
		changed := exact
		edit(&changed)
		if err := validatePostgresRollbackPreflight(source, changed, at, at.Add(2*time.Second)); err == nil {
			t.Fatalf("changed or stale rollback preflight accepted: %+v", changed)
		}
	}
}

func postgresRollbackFenceFixture(
	t *testing.T,
	plan change.Plan,
	at time.Time,
) (PostgresRollbackSource, change.RollbackCutover) {
	t.Helper()
	prior, oldID := testInput("a"), strings.Repeat("1", 64)
	plan.PriorAbsence, plan.PriorRuntime, plan.PriorVolume = nil, &prior, ids.New(ids.KindVolume)
	plan.Mode, plan.Maintenance, plan.EndpointEpoch = change.Direct, true, 0
	ref, err := plan.Reference()
	if err != nil {
		t.Fatal(err)
	}
	cutover, err := plan.NewCutover(ref)
	if err != nil {
		t.Fatal(err)
	}
	prepared := executionplan.DormantBackingCandidate{Input: plan.CandidateInput, ArtifactID: ids.New(ids.KindConfig),
		ContainerID: strings.Repeat(
			"2",
			64,
		), LocalImageID: "sha256:" + strings.Repeat("b", 64), ConfigSHA256: sha256.Sum256([]byte("exact runtime configuration")),
		DataVolumeID: plan.CandidateVolume, DataDockerName: "gp_vol_" + strings.ToLower(plan.CandidateVolume), DataDevice: 1, DataInode: 20}
	generation, err := prepared.Generation()
	if err != nil {
		t.Fatal(err)
	}
	for range 6 {
		cutover, err = cutover.Begin(plan)
		if err != nil {
			t.Fatal(err)
		}
		observed := cutover.Pending.Target
		if cutover.Pending.Step == change.VerifyCandidate {
			observed = generation
		}
		cutover, err = cutover.Acknowledge(
			plan,
			change.Receipt{Effect: *cutover.Pending, Observed: observed, Proof: testInput("c")},
		)
		if err != nil {
			t.Fatal(err)
		}
	}
	rollback, err := change.PlanRollback(plan, cutover, change.RollbackRequest{ID: ids.New(ids.KindPlan),
		Retained: change.RuntimeGeneration{Runtime: prior, VolumeID: plan.PriorVolume}, DiscardCandidateWrites: true})
	if err != nil {
		t.Fatal(err)
	}
	approval, err := rollback.Reference()
	if err != nil {
		t.Fatal(err)
	}
	progress, err := rollback.NewCutover(approval)
	if err != nil {
		t.Fatal(err)
	}
	original := PostgresFencePresent{
		ContainerID:     oldID,
		Status:          "exited",
		RestartDisabled: true,
		StartedAt:       at.Add(-5 * time.Minute),
		FinishedAt:      at.Add(-3 * time.Minute),
		Storage:         change.PostgresStorageIdentity{Device: 1, Inode: 10},
	}
	started := executionplan.StartedBackingPostgresCandidate{
		Prepared:   prepared,
		StartedAt:  at.Add(-2 * time.Minute),
		Network:    "gp_net_" + ids.New(ids.KindNetwork),
		NetworkID:  strings.Repeat("f", 64),
		EndpointID: strings.Repeat("d", 64),
		Address:    "172.30.11.5",
	}
	return PostgresRollbackSource{Plan: rollback, Forward: plan, Cutover: cutover,
		OriginalRuntime: change.DirectPredecessor{
			Target: change.FenceTarget{ContainerID: oldID, StartedAt: original.StartedAt},
		},
		OriginalFence: original, Serving: executionplan.PostgresServingObservation{Candidate: started,
			ServerVersion: "16.2", PostmasterStartedAt: started.StartedAt, ObservedAt: at.Add(-time.Minute)},
	}, progress
}
