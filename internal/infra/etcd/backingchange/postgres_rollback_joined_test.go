package backingchange

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/desiredauthoring"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/services"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"google.golang.org/protobuf/proto"
)

func TestPostgresRollbackJoinedPublicationAndPublicTaskFinish(t *testing.T) {
	ctx := t.Context()
	store, repository, ref, at := nativeCutoverFixture(t)
	base, err := repository.load(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	source, original := rollbackJoinedSource(t, base.state.Plan, ref, at)
	loaded, pins, marker := seedRollbackJoinedSeam(t, store, repository, base, ref, source, at)
	compiled, desired := rollbackJoinedDesired(t, store, loaded, ref, marker)
	if err := validateInstanceRestoreDesiredPublication(compiled, desired, loaded.source.Conditions); err != nil {
		t.Fatal(err)
	}
	receipt, err := postgresRollbackPublicationReceipt(loaded, loaded.state.Progress.Receipts[4].Proof)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := postgresRollbackPublicationReceipt(loaded, loaded.state.Progress.Receipts[3].Proof); err == nil {
		t.Fatal("terminal publication accepted endpoint evidence in place of its serving checkpoint")
	}
	completion, err := repository.work.ReadCompletionAt(ctx, loaded.view)
	if err != nil {
		t.Fatal(err)
	}
	completion.At = at.Add(15 * time.Second)
	completion.Result = workexecution.Completion{
		Outcome:        workexecution.Succeeded,
		EffectsSettled: true,
		Evidence:       receipt.Proof,
	}
	_, terminal, err := workexecution.Finish(
		loaded.view.Work.Item.Item,
		loaded.view.Attempt.Attempt,
		completion.Result,
		completion.At,
	)
	if err != nil {
		t.Fatal(err)
	}
	settled, err := workqueue.PrepareCompletion(completion)
	if err != nil {
		t.Fatal(err)
	}
	applied := compiled
	applied.BackingRuntime, err = makePostgresRollbackRuntimeProof(loaded, terminal)
	if err != nil {
		t.Fatal(err)
	}
	runtime, err := backingpostgresruntime.FromRollback(applied)
	if err != nil {
		t.Fatal(err)
	}
	records, err := repository.preparePostgresRollbackPublicationRecords(
		ctx,
		loaded,
		ref,
		compiled,
		applied,
		runtime,
		receipt.Proof,
	)
	if err != nil {
		t.Fatal(err)
	}
	locks, err := repository.prepareOwnedLockRelease(ctx, snapshot{view: loaded.view, state: storedState{
		Locks: base.state.Locks, LockRevision: loaded.grant.LockRevision,
	}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	retired := seedJoinedPostgresRetiredPhysical(t, loaded, ref, terminal)
	publication, err := workqueue.JoinChanges(settled, records, desired, locks, retired)
	if err != nil {
		t.Fatal(err)
	}
	appliedKey := environmentprojection.EnvironmentComposeProjectionStorageKey(source.Forward.Environment)
	lockKey := hierarchy.EnvironmentOperationLockKey(source.Forward.Environment)
	race := forkRollbackJoinedStore(store)
	putRollbackJoined(t, race, appliedKey, store.at(appliedKey, store.revision).Value)
	result, err := race.Transact(ctx, publication.Conditions, publication.Mutations)
	if err != nil || result.Succeeded || race.at(lockKey, race.revision) == nil ||
		race.at(postgresRollbackPublicationKey(ref.WorkID), race.revision) != nil ||
		race.at(workqueue.AttemptKey(ref.AttemptID), race.revision).ModRevision != loaded.view.Attempt.Revision {
		t.Fatalf("racing applied projection permitted partial publication: %+v, %v", result, err)
	}
	committed := store.commit(t, publication)
	rollbackJoinedMarkVersions(store, publication)
	runtimeKey := backingpostgresruntime.Key(source.Forward.Environment, source.Forward.Service)
	active, err := backingpostgresruntime.Decode(store.at(runtimeKey, committed).Value)
	if err != nil || active.Rollback == nil || active.Rollback.Attempt.ID != ref.AttemptID ||
		active.Rollback.Attempt.Result == nil ||
		*active.Rollback.Attempt.Result != receipt.Proof ||
		!bytes.Equal(active.Artifact, original) ||
		active.Rollback.RenderGeneration >= compiled.RenderGeneration ||
		store.at(appliedKey, committed).ModRevision != committed ||
		store.at(lockKey, committed) != nil {
		t.Fatalf("publication failed to settle the exact original runtime and release its lock: %v", err)
	}
	headKey := blueprints.EnvironmentBlueprintHeadKey(source.Forward.Environment)
	head := store.at(headKey, committed)
	selected, err := idempotency.DecodeTaskReference(head.Value)
	if err != nil || selected != ref.TaskID || head.ModRevision != committed {
		t.Fatalf("Blueprint head did not advance with the serving publication: %s, %v", selected, err)
	}
	for _, lock := range base.state.Locks {
		if store.at(hierarchy.EnvironmentOperationLockKey(lock.EnvironmentID), committed) != nil {
			t.Fatalf("native settlement kept lifecycle lock for %s", lock.EnvironmentID)
		}
	}
	for _, pin := range pins {
		if store.at(pin, committed) == nil {
			t.Fatalf("native settlement prematurely released history pin %s", pin)
		}
	}
	// A later live observation must not invalidate the immutable publication.
	putRollbackJoined(t, store, appliedKey, store.at(appliedKey, committed).Value)
	finishedView, finishedAttempt, err := repository.work.ReadAttempt(ctx, ref.TaskID, ref.WorkID, 1, store.revision)
	if err != nil || finishedAttempt.Attempt.Outcome != workexecution.Succeeded ||
		finishedAttempt.Revision != committed ||
		finishedView.Task.Task.FinishedAt != nil {
		t.Fatalf("native settlement did not precede public Task finish: %+v, %v", finishedAttempt, err)
	}
	finished := workqueue.FinishedWork{
		Task: finishedView.Task, Items: []workqueue.ItemSnapshot{finishedView.Item}, ReadRevision: finishedView.ReadRevision,
	}
	aggregate, err := repository.PreparePostgresRollbackTaskFinish(ctx, finished)
	if err != nil {
		t.Fatal(err)
	}
	finishAt := completion.At.Add(time.Second)
	public, err := repository.work.PrepareTaskFinish(
		ctx,
		finished.Task,
		finishAt,
		finishAt.Add(workexecution.TaskHistoryRetention),
	)
	if err != nil {
		t.Fatal(err)
	}
	finish, err := workqueue.JoinChanges(aggregate, public)
	if err != nil {
		t.Fatal(err)
	}
	effectiveKey := blueprints.EnvironmentBlueprintEffectiveProjectionKey(source.Forward.Environment, ref.TaskID)
	race = forkRollbackJoinedStore(store)
	putRollbackJoined(t, race, effectiveKey, store.at(effectiveKey, store.revision).Value)
	result, err = race.Transact(ctx, finish.Conditions, finish.Mutations)
	if err != nil || result.Succeeded ||
		race.at(workqueue.TaskKey(ref.TaskID), race.revision).ModRevision != committed {
		t.Fatalf("racing immutable projection permitted public finish: %+v, %v", result, err)
	}
	for _, pin := range pins {
		if race.at(pin, race.revision) == nil {
			t.Fatalf("failed public finish released history pin %s", pin)
		}
	}
	finalRevision := store.commit(t, finish)
	final, _, err := repository.work.ReadTask(ctx, ref.TaskID, 0)
	if err != nil || final.Revision != finalRevision || final.Task.Outcome != workexecution.Succeeded ||
		final.Task.FinishedAt == nil {
		t.Fatalf("public Task lost its final outcome: %+v, %v", final, err)
	}
	for _, pin := range pins {
		if store.at(pin, finalRevision) != nil {
			t.Fatalf("public Task kept the recovery history pin %s", pin)
		}
	}
	markerKey, err := idempotency.IdempotencyMarkerKey(marker.Locator)
	if err != nil {
		t.Fatal(err)
	}
	finalMarker := store.at(markerKey, finalRevision)
	saved, err := idempotency.DecodeIdempotencyMarker(finalMarker.Value, marker.Locator)
	if err != nil || finalMarker.ModRevision != finalRevision ||
		saved.State != idempotency.IdempotencyMarkerCompleted ||
		!bytes.Equal(saved.Response.Body, marker.Response.Body) {
		t.Fatalf("Task finish did not settle the exact protected replay: %v", err)
	}
	verifyPostgresRollbackRetention(
		t,
		store,
		repository,
		final,
		ref,
		retired.Mutations[0].Key,
		appliedKey,
		runtimeKey,
		effectiveKey,
	)
}

func forkRollbackJoinedStore(store *mvccStore) *mvccStore {
	fork := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
	for key, versions := range fork.records {
		fork.records[key] = slices.Clone(versions)
	}
	return fork
}

func rollbackJoinedSource(
	t *testing.T,
	forward change.Plan,
	ref AttemptRef,
	at time.Time,
) (PostgresRollbackSource, []byte) {
	t.Helper()
	forward.Mode, forward.EndpointEpoch, forward.PriorAbsence, forward.Maintenance = change.Direct, 0, nil, true
	networkID := ids.New(ids.KindNetwork)
	target := change.FenceTarget{Engine: change.Postgres, ContainerID: strings.Repeat("a", 64),
		ImageID: "sha256:" + strings.Repeat("b", 64), StartedAt: at.Add(-time.Hour), ProjectID: forward.BackingProject,
		EnvironmentID: forward.Environment, ServiceID: forward.Service, ComposeName: "postgres",
		AppliedPlanID: ids.New(
			ids.KindPlan,
		), RenderGeneration: 7, DataVolumeID: forward.PriorVolume, DataVolumeKey: "retained",
		RestartPolicy: change.RestartPolicy{Name: "unless-stopped"}}
	artifact := publicationFixtureRetainedArtifact(t, target, networkID)
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(artifact)
	if err != nil {
		t.Fatal(err)
	}
	predecessor, priorRef, err := executionplan.CaptureBackingInstancePredecessor(
		ids.New(ids.KindPlan),
		environmentpath.DefaultVolumeRoot,
		executionplan.BackingInstancePredecessorCapture{
			Target:            target,
			HostID:            ref.Executor.HostID,
			ServingRevision:   42,
			ConsumerNetworkID: networkID,
			Applied:           artifact,
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	forward.PriorRuntime = &priorRef
	original, err := executionplan.OpenBackingInstancePredecessor(
		predecessor,
		forward,
		ref.Executor.HostID,
		environmentpath.DefaultVolumeRoot,
	)
	if err != nil {
		t.Fatal(err)
	}
	forwardRef, err := forward.Reference()
	if err != nil {
		t.Fatal(err)
	}
	history, err := forward.NewCutover(forwardRef)
	if err != nil {
		t.Fatal(err)
	}
	for range 6 {
		history, err = history.Begin(forward)
		if err != nil {
			t.Fatal(err)
		}
		observed := history.Pending.Target
		if history.Pending.Step == change.VerifyCandidate {
			observed.Runtime = testInput("c")
		}
		history, err = history.Acknowledge(
			forward,
			change.Receipt{Effect: *history.Pending, Observed: observed, Proof: testInput("c")},
		)
		if err != nil {
			t.Fatal(err)
		}
	}
	plan, err := change.PlanRollback(forward, history, change.RollbackRequest{ID: ids.New(ids.KindPlan),
		Retained: change.RuntimeGeneration{
			Runtime:  priorRef,
			VolumeID: forward.PriorVolume,
		}, DiscardCandidateWrites: true})
	if err != nil {
		t.Fatal(err)
	}
	network, err := networkname.New(networkID)
	if err != nil {
		t.Fatal(err)
	}
	return PostgresRollbackSource{Plan: plan, Forward: forward, Cutover: history, OriginalRuntime: original,
		OriginalPostgres: backingpostgresruntime.Record{Artifact: raw, CatalogSHA256: strings.Repeat("a", 64)},
		Serving: executionplan.PostgresServingObservation{
			Candidate: executionplan.StartedBackingPostgresCandidate{Network: network},
		}}, raw
}

func putRollbackJoined(t *testing.T, store *mvccStore, key string, value []byte) int64 {
	t.Helper()
	return store.commit(
		t,
		workqueue.Change{Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: value}}},
	)
}

func rollbackJoinedMarkVersions(store *mvccStore, change workqueue.Change) {
	for _, mutation := range change.Mutations {
		if mutation.Type == keyvalue.MutationPut {
			markFixtureFirstVersion(store, mutation.Key)
		}
	}
}

// Start at an already prepared, running rollback. The fixture shares the real
// native executor and claim graph and records the last serving observation
// through the same transition used by the rollback ledger.
func seedRollbackJoinedSeam(t *testing.T, store *mvccStore, repository *Repository, base snapshot, ref AttemptRef,
	source PostgresRollbackSource, at time.Time,
) (postgresRollbackSnapshot, []string, idempotency.IdempotencyMarker) {
	t.Helper()
	ctx := t.Context()
	intent, err := source.Plan.Reference()
	if err != nil {
		t.Fatal(err)
	}
	task := base.view.Work.Task.Task
	task.Action = workexecution.ActionRollback
	accepted := workexecution.CloneTask(task)
	accepted.Intent, accepted.ExpectedItems, accepted.PublicationComplete, accepted.Progress = workexecution.Input{}, 0, false, workexecution.Progress{}
	// Replace the restore fixture's Task with a protected rollback acceptance
	// before restoring the fixture's already established execution ownership.
	store.commit(
		t,
		workqueue.Change{
			Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationDelete, Key: workqueue.TaskKey(task.ID)}},
		},
	)
	payload := []byte("protected rollback request fixture")
	digest := sha256.Sum256(payload)
	marker := idempotency.IdempotencyMarker{
		Kind:   idempotency.IdempotencyMarkerTask,
		State:  idempotency.IdempotencyMarkerPending,
		TaskID: task.ID,
		Locator: idempotency.IdempotencyLocator{Method: http.MethodPost, Route: change.PostgresRollbackApplyRoute,
			Key: "postgres-joined-publication", ScopeKind: idempotency.IdempotencyScopeProject, ScopeID: task.Scope.ProjectID},
		Intent: idempotency.ProtectedIntentRecord{
			EnvelopeVersion:  1,
			Cipher:           "age-x25519",
			DigestAlgorithm:  "sha256",
			Ciphertext:       payload,
			CiphertextDigest: hex.EncodeToString(digest[:]),
		},
		Response: idempotency.IdempotencyResponse{Status: http.StatusAccepted, ContentKind: "application/json",
			Body: []byte(fmt.Sprintf(`{"task_id":%q}`, task.ID))},
		CreatedAt: at,
		UpdatedAt: at,
	}
	acceptance, err := repository.work.PrepareAcceptedTask(ctx, accepted, marker)
	if err != nil {
		t.Fatal(err)
	}
	markerKey, err := idempotency.IdempotencyMarkerKey(marker.Locator)
	if err != nil {
		t.Fatal(err)
	}
	value, err := idempotency.EncodeIdempotencyMarker(marker)
	if err != nil {
		t.Fatal(err)
	}
	acceptance.Mutations = append(
		acceptance.Mutations,
		keyvalue.Mutation{Type: keyvalue.MutationPut, Key: markerKey, Value: value},
	)
	acceptedRevision := store.commit(t, acceptance)
	forward := ref
	forward.TaskID, forward.WorkID, forward.AttemptID = ids.New(
		ids.KindTask,
	), ids.New(
		ids.KindWorkItem,
	), ids.New(
		ids.KindAttempt,
	)
	previous := task
	previous.ID, previous.Action, previous.AcceptedIntent = forward.TaskID, workexecution.ActionRestore, nil
	previous.Progress, previous.Outcome = workexecution.Progress{Succeeded: 1}, workexecution.Succeeded
	finishedAt, retention := at.Add(-time.Second), at.Add(workexecution.TaskHistoryRetention)
	previous.CreatedAt, previous.UpdatedAt, previous.FinishedAt, previous.RetainUntil = at.Add(
		-time.Minute,
	), finishedAt, &finishedAt, &retention
	raw, err := workqueue.EncodeTask(previous)
	if err != nil {
		t.Fatal(err)
	}
	sourceRevision := putRollbackJoined(t, store, workqueue.TaskKey(forward.TaskID), raw)
	hold, err := workqueue.PrepareBackingRollbackRetention(
		workqueue.TaskSnapshot{Task: previous, Revision: sourceRevision},
		workqueue.TaskSnapshot{Task: accepted, Revision: acceptedRevision},
		at,
	)
	if err != nil {
		t.Fatal(err)
	}
	store.commit(t, hold)
	rollbackJoinedMarkVersions(store, hold)
	pins := make([]string, 0, len(hold.Mutations))
	for _, mutation := range hold.Mutations {
		pins = append(pins, mutation.Key)
	}
	task.Intent = intent
	promotion := workexecution.CloneTask(task)
	promotion.PublicationComplete, promotion.Progress = false, workexecution.Progress{}
	var consumers []workexecution.Scope
	for _, lock := range base.state.Locks {
		if lock.EnvironmentID == task.Scope.EnvironmentID {
			continue
		}
		environment, err := hierarchy.DecodeEnvironment(
			store.at(hierarchy.EnvironmentKey(lock.EnvironmentID), store.revision).Value,
		)
		if err != nil {
			t.Fatal(err)
		}
		project, err := hierarchy.DecodeProject(
			store.at(hierarchy.ProjectKey(environment.ProjectID), store.revision).Value,
		)
		if err != nil {
			t.Fatal(err)
		}
		consumers = append(
			consumers,
			workexecution.Scope{TenantID: project.TenantID, ProjectID: project.ID, EnvironmentID: lock.EnvironmentID},
		)
	}
	reservations, err := workqueue.PrepareAcceptedBackingTaskReservation(
		workqueue.TaskSnapshot{Task: accepted, Revision: acceptedRevision}, promotion, consumers)
	if err != nil {
		t.Fatal(err)
	}
	item := base.view.Work.Item.Item
	item.Input = &intent
	attempt := base.view.Attempt.Attempt
	attempt.Input = intent
	prepared := workqueue.Change{Mutations: reservations.Mutations}
	seed := func(key string, raw []byte, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		prepared.Mutations = append(
			prepared.Mutations,
			keyvalue.Mutation{Type: keyvalue.MutationPut, Key: key, Value: raw},
		)
	}
	raw, err = workqueue.EncodeTask(task)
	seed(workqueue.TaskKey(task.ID), raw, err)
	raw, err = workqueue.EncodeItem(item)
	seed(workqueue.ItemKey(item.ID), raw, err)
	raw, err = workqueue.EncodeAttempt(attempt)
	seed(workqueue.AttemptKey(attempt.ID), raw, err)
	raw, err = recordcodec.Encode(
		"execution_slot",
		workqueue.Slot{TaskID: ref.TaskID, WorkItemID: ref.WorkID, AttemptID: ref.AttemptID},
	)
	seed(workqueue.AttemptIndexKey(ref.WorkID, 1), raw, err)
	for _, lock := range base.state.Locks {
		key := hierarchy.EnvironmentOperationLockKey(lock.EnvironmentID)
		seed(key, store.at(key, store.revision).Value, nil)
	}
	for _, key := range []string{backingpostgresruntime.Key(source.Forward.Environment, source.Forward.Service),
		environmentprojection.EnvironmentComposeProjectionStorageKey(source.Forward.Environment),
		blueprints.EnvironmentBlueprintHeadKey(source.Forward.Environment)} {
		seed(key, []byte("previous serving generation"), nil)
	}
	predecessorRevision := store.commit(t, prepared)
	for _, key := range []string{backingpostgresruntime.Key(source.Forward.Environment, source.Forward.Service),
		environmentprojection.EnvironmentComposeProjectionStorageKey(source.Forward.Environment),
		blueprints.EnvironmentBlueprintHeadKey(source.Forward.Environment)} {
		source.Conditions = append(source.Conditions, keyvalue.Condition{Key: key, ModRevision: predecessorRevision})
	}
	progress, err := source.Plan.NewCutover(intent)
	if err != nil {
		t.Fatal(err)
	}
	state := storedPostgresRollback{TaskID: ref.TaskID, WorkID: ref.WorkID, Forward: forward, Plan: source.Plan,
		Progress: progress, Locks: base.state.Locks}
	for _, step := range []change.RollbackStep{change.FenceCurrent, change.VerifyOriginal, change.EnableOriginal} {
		state.Progress, _, err = acknowledgePostgresRollbackObservation(state, step, []byte(step))
		if err != nil {
			t.Fatal(err)
		}
	}
	target := source.OriginalRuntime.Target
	enabled := &storedPostgresRollbackOriginalStarted{Attempt: ref, RecordedAt: at.Add(11 * time.Second),
		Request: PostgresRollbackOriginalStartedRequest{ObservedAt: at.Add(10 * time.Second),
			Original: PostgresRollbackStartedRuntime{ContainerID: target.ContainerID, LocalImageID: target.ImageID,
				ArtifactSHA256: source.OriginalRuntime.AppliedArtifactSHA256, Storage: change.PostgresStorageIdentity{Device: 1, Inode: 20},
				StartedAt: at.Add(8 * time.Second), NetworkID: strings.Repeat("d", 64),
				EndpointID: strings.Repeat("e", 64), Address: "10.0.10.3"},
			Candidate: PostgresFencePresent{
				ContainerID:     strings.Repeat("f", 64),
				Status:          "exited",
				RestartDisabled: true,
				StartedAt: at.Add(
					-time.Minute,
				),
				FinishedAt: at.Add(5 * time.Second),
				Storage:    change.PostgresStorageIdentity{Device: 1, Inode: 21},
			}}}
	// The preceding observations are prepared fixture state. Seed the real
	// checkpoint 5 record so the final transaction enforces its ordinal.
	checkpoint, err := recordcodec.Encode(
		"execution_checkpoint",
		workexecution.Checkpoint{AttemptID: ref.AttemptID, Sequence: 5,
			StageID: postgresRollbackStageID(
				task,
				change.EnableOriginal,
			), Evidence: state.Progress.Receipts[2].Proof, RecordedAt: enabled.RecordedAt},
	)
	if err != nil {
		t.Fatal(err)
	}
	startedRevision := putRollbackJoined(t, store, workqueue.CheckpointKey(ref.AttemptID), checkpoint)
	view, err := repository.work.ReadResumeAt(ctx, ref.TaskID, ref.WorkID, ref.AttemptID, ref.Executor, startedRevision)
	if err != nil {
		t.Fatal(err)
	}
	loaded := postgresRollbackSnapshot{
		view:            view,
		state:           state,
		source:          source,
		enabled:         enabled,
		enabledRevision: startedRevision,
		grant:           &storedPostgresRollbackFenceGrant{LockRevision: predecessorRevision},
	}
	request := PostgresRollbackOriginalServingRequest{
		StartedRevision:     startedRevision,
		Original:            enabled.Request.Original,
		Candidate:           enabled.Request.Candidate,
		StableAlias:         backingendpoint.New(source.Forward.Service),
		NetworkName:         source.Serving.Candidate.Network,
		Primary:             true,
		ServerVersion:       "16.2",
		PostmasterStartedAt: at.Add(9 * time.Second),
		CheckedAt:           enabled.Request.ObservedAt,
		ObservedAt:          at.Add(12 * time.Second),
	}
	serving, err := preparePostgresRollbackOriginalServingReceipts(loaded, ref, request, at.Add(14*time.Second), nil)
	if err != nil {
		t.Fatal(err)
	}
	loaded.servingRevision = store.commit(t, serving.Change)
	rollbackJoinedMarkVersions(store, serving.Change)
	loaded.view, err = repository.work.ReadResumeAt(
		ctx,
		ref.TaskID,
		ref.WorkID,
		ref.AttemptID,
		ref.Executor,
		loaded.servingRevision,
	)
	if err != nil {
		t.Fatal(err)
	}
	stateKey, servingKey := postgresRollbackStateKey(ref.WorkID), postgresRollbackOriginalServingKey(ref.WorkID)
	loaded.state, err = decode[storedPostgresRollback](
		postgresRollbackStateKind,
		store.at(stateKey, loaded.servingRevision),
		stateKey,
		loaded.servingRevision,
	)
	if err != nil {
		t.Fatal(err)
	}
	event, err := decode[storedPostgresRollbackOriginalServing](postgresRollbackOriginalServingKind,
		store.at(servingKey, loaded.servingRevision), servingKey, loaded.servingRevision)
	if err != nil {
		t.Fatal(err)
	}
	loaded.serving = &event
	return loaded, pins, marker
}

func rollbackJoinedDesired(t *testing.T, store *mvccStore, loaded postgresRollbackSnapshot, ref AttemptRef,
	marker idempotency.IdempotencyMarker,
) (environmentprojection.EnvironmentComposeProjection, workqueue.Change) {
	t.Helper()
	source, prior := loaded.source, loaded.source.OriginalRuntime
	env, service, volume := source.Forward.Environment, source.Forward.Service, prior.Target.DataVolumeID
	compiled := environmentprojection.EnvironmentComposeProjection{
		EnvironmentID: env, RevisionID: ref.TaskID, RenderGeneration: 12, ComposeArtifact: source.OriginalPostgres.Artifact,
		NormalizedCompose: []byte("services: {postgres: {image: postgres:16.2-alpine}}"),
		DesiredServices: []services.EnvironmentServiceProjection{
			{EnvironmentID: env, BackingNetworkID: prior.ConsumerNetworkID,
				Desired: core.Service{
					ID:             service,
					Name:           "postgres",
					Adapter:        "postgres",
					AdapterVersion: "16",
					Image:          "postgres:16.2-alpine",
					Mounts:         []core.Mount{{Volume: volume, Mount: change.Postgres.DataPath()}},
				}},
		},
		Volumes: []environmentprojection.EnvironmentVolumeIdentity{
			{ID: volume, Key: prior.Target.DataVolumeKey, Slug: "postgres-data"},
		},
		VolumeMounts: []environmentprojection.EnvironmentServiceVolumeMount{
			{ServiceID: service, VolumeID: volume, Target: change.Postgres.DataPath()},
		},
	}
	input, err := environmentprojection.NewEnvironmentDesiredInput(env, ref.TaskID, compiled.RenderGeneration,
		core.BlueprintDesiredInput{NormalizedCompose: compiled.NormalizedCompose, NetworkPool: "172.30.0.0/16"})
	if err != nil {
		t.Fatal(err)
	}
	owned, err := environmentprojection.OwnedIdentitiesFromProjection(compiled)
	if err != nil {
		t.Fatal(err)
	}
	dependency, _, err := blueprints.EnvironmentBlueprintProjectionEvidence(compiled)
	if err != nil {
		t.Fatal(err)
	}
	priorRevision := store.at(blueprints.EnvironmentBlueprintHeadKey(env), store.revision).ModRevision
	environmentRevision := store.at(hierarchy.EnvironmentKey(env), store.revision).ModRevision
	published, err := desiredauthoring.PrepareValues(input, &compiled, owned, marker, loaded.state.Forward.TaskID,
		priorRevision, environmentRevision, dependency)
	if err != nil {
		t.Fatal(err)
	}
	return compiled, workqueue.Change{Conditions: published.Conditions, Mutations: published.Mutations}
}
