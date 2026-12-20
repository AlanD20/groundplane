package etcd

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core"
	ledger "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresrelease"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/desiredauthoring"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func publishPostgresAcceptedRecoveryFixture(
	t *testing.T,
	queue *workqueue.Repository,
	task workexecution.Task,
) workqueue.TaskSnapshot {
	t.Helper()
	route := change.RestoreInstanceRoute
	if task.Action == workexecution.ActionRollback {
		route = change.PostgresRollbackApplyRoute
	}
	ciphertext := []byte("protected PostgreSQL recovery request")
	digest := sha256.Sum256(ciphertext)
	marker := idempotency.IdempotencyMarker{
		Kind:   idempotency.IdempotencyMarkerTask,
		State:  idempotency.IdempotencyMarkerPending,
		TaskID: task.ID,
		Locator: idempotency.IdempotencyLocator{Method: http.MethodPost, Route: route,
			Key: "postgres-terminal-fixture", ScopeKind: idempotency.IdempotencyScopeProject, ScopeID: task.Scope.ProjectID},
		Intent: idempotency.ProtectedIntentRecord{EnvelopeVersion: 1, Cipher: "age-x25519", DigestAlgorithm: "sha256",
			Ciphertext: ciphertext, CiphertextDigest: hex.EncodeToString(digest[:])},
		Response: idempotency.IdempotencyResponse{Status: http.StatusAccepted, ContentKind: "application/json",
			Body: []byte(fmt.Sprintf(`{"task_id":%q}`, task.ID))},
		CreatedAt: task.CreatedAt,
		UpdatedAt: task.CreatedAt,
	}
	value, err := idempotency.EncodeIdempotencyMarker(marker)
	if err != nil {
		t.Fatal(err)
	}
	markerKey, err := idempotency.IdempotencyMarkerKey(marker.Locator)
	if err != nil {
		t.Fatal(err)
	}
	acceptance, err := queue.PrepareAcceptedTask(t.Context(), task, marker)
	if err != nil {
		t.Fatal(err)
	}
	saved, err := queue.Commit(
		t.Context(),
		acceptance,
		workqueue.Change{Conditions: []keyvalue.Condition{{Key: markerKey}},
			Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: markerKey, Value: value}}},
	)
	if err != nil || !saved.Succeeded {
		t.Fatalf("commit protected recovery acceptance: %#v, %v", saved, err)
	}
	return workqueue.TaskSnapshot{Task: task, Revision: saved.Revision}
}

func preparePostgresTerminalFixture(
	t *testing.T,
	store *memoryHierarchyStore,
	runtime *agentpb.BackingInstanceRuntime,
) {
	t.Helper()
	candidate := runtime.GetCompose().GetServices()[0]
	volume := runtime.GetCompose().GetVolumes()[0]
	runtime.RenderGeneration = 2
	candidate.ComposeName = "instance-" + volume.GetComposeName()
	for _, label := range candidate.GetExpectedLabels() {
		if label.GetKey() == "com.groundplane.render-generation" {
			label.Value = "2"
		}
	}
	artifact := runtime.GetCompose()
	artifact.CanonicalYaml = bytes.Replace(
		artifact.CanonicalYaml,
		[]byte("  postgres:\n"),
		[]byte("  "+candidate.ComposeName+":\n"),
		1,
	)
	hash := sha256.Sum256(artifact.CanonicalYaml)
	artifact.YamlSha256 = hash[:]
	release, err := postgres16protocol.DecodeManagedReleaseIndex(
		[]byte(strings.ReplaceAll(testBackupManagedRelease(), testBackupDigest, strings.Repeat("d", 64))))
	if err != nil {
		t.Fatal(err)
	}
	release.DatabaseImage = runtime.ImageReference
	managed := backingpostgresrelease.Record{
		EnvironmentID: artifact.OwnerId,
		ServiceID:     candidate.ServiceId,
		Release:       release,
	}
	encoded, err := backingpostgresrelease.Encode(managed)
	if err != nil {
		t.Fatal(err)
	}
	result, err := store.Transact(t.Context(), nil, []keyvalue.Mutation{{Type: keyvalue.MutationPut,
		Key: backingpostgresrelease.Key(managed.EnvironmentID, managed.ServiceID), Value: encoded}})
	if err != nil || !result.Succeeded {
		t.Fatalf("publish managed PostgreSQL toolbox authority: %#v, %v", result, err)
	}
}

func verifyPostgresAbsentPrimaryAndPublish(t *testing.T, store *memoryHierarchyStore, queue *workqueue.Repository,
	repository *ledger.Repository, ref ledger.AttemptRef, fence ledger.PreparedInstanceGrant, revision int64,
	candidate executionplan.DormantBackingCandidate, at time.Time, commit func(...workqueue.Change) int64, reprobe bool,
) {
	t.Helper()
	ctx := t.Context()
	state, err := repository.Read(ctx, ref, revision)
	if err != nil {
		t.Fatal(err)
	}
	plan := state.Plan
	absent, err := executionplan.OpenBackingInstanceAbsence(fence.Inputs.PriorAbsence, plan, ref.Executor.HostID,
		environmentpath.DefaultVolumeRoot)
	if err != nil {
		t.Fatal(err)
	}
	proof, err := repository.PreparePostgresFenceReceipt(
		ctx,
		ref,
		revision,
		ledger.PostgresFenceReceiptRequest{
			GrantRevision: revision,
			ObservedAt:    at,
			Absence: &ledger.PostgresFenceAbsence{
				ProjectID: plan.BackingProject, EnvironmentID: plan.Environment, ServiceID: plan.Service,
				ConsumerNetworkID: absent.ConsumerNetworkID, DormantCandidateID: candidate.ContainerID, ObservedVolumeIDs: []string{plan.CandidateVolume},
			},
		},
		at,
	)
	if err != nil || proof.Receipt.Effect.Step != change.FenceOriginal {
		t.Fatalf("sealed absence did not produce real fence receipt: %#v, %v", proof, err)
	}
	verified := commit(proof.Change)
	verifyPostgresFinalDataAndStart(
		t,
		queue,
		repository,
		ref,
		verified,
		candidate,
		*plan.RestoreArtifact,
		absent.ConsumerNetworkID,
		at.Add(time.Second),
		commit,
		postgresRestoreTerminalFixture{store: store, reprobe: reprobe},
	)
}

func verifyPostgresTerminalPublication(
	t *testing.T,
	store *memoryHierarchyStore,
	queue *workqueue.Repository,
	repository *ledger.Repository,
	ref ledger.AttemptRef,
	view workqueue.ResumeView,
	serving change.Receipt,
	at time.Time,
	commit func(...workqueue.Change) int64,
	checkRollback bool,
) {
	t.Helper()
	ctx := t.Context()
	compiled, desired, prior := preparePostgresTerminalDesiredFixture(t, store, queue, repository, ref, view)
	prepared, err := repository.PrepareSuccessfulPostgresRestore(ctx, view, compiled, desired, at)
	if err != nil {
		t.Fatalf("prepare exact serving and desired CAS: %v", err)
	}
	state, err := repository.Read(ctx, ref, view.Work.ReadRevision)
	if err != nil {
		t.Fatal(err)
	}
	var committed int64
	if state.Plan.PriorRuntime == nil {
		committed = commit(prepared)
	} else {
		budget, err := queue.Measure(ctx, prepared)
		if err != nil || budget.Operations <= keyvalue.MaximumOperations {
			t.Fatalf("present-primary fixture did not exercise the closed terminal lane: %+v %v", budget, err)
		}
		t.Logf("closed native settlement uses %d operations and %d bytes", budget.Operations, budget.Bytes)
		if denied, err := queue.Commit(ctx, prepared); err == nil || denied.Succeeded {
			t.Fatal("ordinary work accepted the oversized serving transaction")
		}
		saved, err := repository.PublishSuccessfulPostgresRestore(ctx, view, compiled, desired, nil, at)
		if err != nil || !saved.Succeeded {
			t.Fatalf("closed serving settlement changed exact authority or failed to commit: %#v %v", saved, err)
		}
		committed = saved.Revision
	}
	replay, err := repository.PublishSuccessfulPostgresRestore(ctx, view, compiled, desired, nil, at)
	if err != nil || replay.Succeeded {
		t.Fatalf("stale publication committed a second terminal generation: %#v, %v", replay, err)
	}
	// Report replay consumes the settled attempt at its original result.
	for range 2 {
		terminal, err := queue.ReadResult(ctx, ref.TaskID, ref.WorkID, ref.AttemptID, ref.Executor, true)
		if err != nil || terminal.Attempt.Revision != committed ||
			terminal.Attempt.Attempt.Outcome != workexecution.Succeeded ||
			terminal.Attempt.Attempt.Result == nil ||
			*terminal.Attempt.Attempt.Result != serving.Proof ||
			terminal.Work.Item.Item.Phase != workexecution.Settled {
			t.Fatalf("terminal result was lost or changed: %#v, %v", terminal.Attempt, err)
		}
	}
	verifyPostgresTerminalRecords(t, store, compiled, prior, ref, serving, committed, state.Plan.PriorRuntime != nil)
	if checkRollback {
		verifyPostgresPublicTaskFinish(
			t,
			store,
			queue,
			repository,
			ref.TaskID,
			workexecution.Succeeded,
			at.Add(time.Second),
		)
		verifyDistinctPostgresRollbackFixture(
			t,
			store,
			queue,
			repository,
			ref.TaskID,
			state.Plan.BackingProject,
			state.Plan.Environment,
			at.Add(2*time.Second),
		)
		return
	}
	// A later write to a current selector must never affect archived
	// publication authority for the already settled attempt.
	activeKey := backingpostgresruntime.Key(compiled.EnvironmentID, compiled.DesiredServices[0].Desired.ID)
	active, err := store.Get(ctx, activeKey)
	if err != nil || active.Entry == nil {
		t.Fatalf("read serving selector before subsequent write: %v", err)
	}
	commit(workqueue.Change{Conditions: []keyvalue.Condition{{Key: activeKey, ModRevision: committed}},
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: activeKey, Value: active.Entry.Value}}})
	verifyPostgresPublicTaskFinish(
		t,
		store,
		queue,
		repository,
		ref.TaskID,
		workexecution.Succeeded,
		at.Add(time.Second),
	)
	verifyPostgresRestoreRetention(t, store, queue, repository, ref, compiled, view)
}

func verifyPostgresPublicTaskFinish(
	t *testing.T,
	store *memoryHierarchyStore,
	queue *workqueue.Repository,
	repository *ledger.Repository,
	taskID string,
	expected workexecution.Outcome,
	at time.Time,
) {
	t.Helper()
	ctx := t.Context()
	finished, err := queue.ReadFinishedWork(ctx, taskID)
	if err != nil {
		t.Fatal(err)
	}
	original, _, err := queue.ReadAcceptedTaskReplay(ctx, finished.Task, finished.ReadRevision)
	if err != nil {
		t.Fatal(err)
	}
	authority, err := repository.PrepareInstanceTaskFinish(ctx, finished)
	if err != nil {
		t.Fatalf("prepare Backing restore aggregate completion: %v", err)
	}
	completion, err := queue.PrepareTaskFinish(ctx, finished.Task, at, at.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	result, err := queue.Commit(ctx, authority, completion)
	if err != nil || !result.Succeeded {
		t.Fatalf("finish public Backing restore Task: %#v, %v", result, err)
	}
	task, _, err := queue.ReadTask(ctx, taskID, result.Revision)
	if err != nil || task.Task.Outcome != expected || task.Task.FinishedAt == nil || !task.Task.FinishedAt.Equal(at) {
		t.Fatalf("public Backing restore Task did not reach %s: %#v, %v", expected, task, err)
	}
	key, err := idempotency.IdempotencyMarkerKey(original.Locator)
	if err != nil {
		t.Fatal(err)
	}
	read, err := store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{key}, Revision: result.Revision})
	if err != nil || read.Values[0] == nil || read.Values[0].ModRevision != result.Revision {
		t.Fatalf("protected replay did not finalize with the public Task: %v", err)
	}
	final, err := idempotency.DecodeIdempotencyMarker(read.Values[0].Value, original.Locator)
	if err != nil || final.State == original.State || final.TaskID != original.TaskID ||
		!bytes.Equal(
			final.Response.Body,
			original.Response.Body,
		) || final.Intent.CiphertextDigest != original.Intent.CiphertextDigest {
		t.Fatalf("protected replay changed its accepted response or intent: %v", err)
	}
}

func verifyPostgresNeverAssignedCancellation(t *testing.T, store *memoryHierarchyStore, queue *workqueue.Repository,
	item workexecution.Item, at time.Time,
) {
	t.Helper()
	ctx := t.Context()
	repository, err := ledger.NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	commit := func(changes ...workqueue.Change) {
		t.Helper()
		result, err := queue.Commit(ctx, changes...)
		if err != nil || !result.Succeeded {
			t.Fatalf("publish unassigned cancellation fixture: %#v, %v", result, err)
		}
	}
	task, _, err := queue.ReadTask(ctx, item.TaskID, 0)
	if err != nil {
		t.Fatal(err)
	}
	stop, err := workqueue.PrepareStop(task, workexecution.Cancelled, at)
	if err != nil {
		t.Fatal(err)
	}
	commit(stop)
	view, err := queue.ReadWork(ctx, item.TaskID, item.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	revoke, err := workqueue.PrepareRevocation(view.Task, view.Item, workexecution.Cancelled, at.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	commit(revoke)
	if sealed, err := queue.SealRevocationResult(ctx, item.TaskID, at.Add(2*time.Second)); !sealed || err != nil {
		t.Fatalf("seal exact unassigned revocation proof: %t, %v", sealed, err)
	}
	finished, err := queue.ReadFinishedWork(ctx, item.TaskID)
	if err != nil {
		t.Fatal(err)
	}
	cleanup, err := repository.PrepareInstanceTaskFinish(ctx, finished)
	if err != nil || len(cleanup.Mutations) == 0 {
		t.Fatalf("unassigned cancellation lacked exact fenced cleanup: %v", err)
	}
	grant := ledger.GrantKey(item.ID, 1)
	foreign, err := queue.Commit(ctx, workqueue.Change{Conditions: []keyvalue.Condition{{Key: grant}},
		Mutations: []keyvalue.Mutation{
			{Type: keyvalue.MutationPut, Key: grant, Value: []byte("competing effect grant")},
		}})
	if err != nil || !foreign.Succeeded {
		t.Fatalf("publish competing grant fixture: %#v, %v", foreign, err)
	}
	if result, err := queue.Commit(ctx, cleanup); err != nil || result.Succeeded {
		t.Fatalf("unassigned cleanup ignored a first-grant CAS collision: %#v, %v", result, err)
	}
	lockKey := hierarchy.EnvironmentOperationLockKey(task.Task.Scope.EnvironmentID)
	if lock, err := store.Get(ctx, lockKey); err != nil || lock.Entry == nil {
		t.Fatalf("unassigned cleanup lost its lifecycle lock despite a race: %v", err)
	}
	commit(workqueue.Change{Conditions: []keyvalue.Condition{{Key: grant, ModRevision: foreign.Revision}},
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationDelete, Key: grant}}})
	verifyPostgresPublicTaskFinish(
		t,
		store,
		queue,
		repository,
		item.TaskID,
		workexecution.Cancelled,
		at.Add(3*time.Second),
	)
	if lock, err := store.Get(ctx, lockKey); err != nil || lock.Entry != nil {
		t.Fatalf("settled unassigned cancellation ignored its original lifecycle lock: %v", err)
	}
}

func preparePostgresTerminalDesiredFixture(t *testing.T, store *memoryHierarchyStore, queue *workqueue.Repository,
	repository *ledger.Repository, ref ledger.AttemptRef, view workqueue.ResumeView,
) (environmentprojection.EnvironmentComposeProjection, workqueue.Change, string) {
	t.Helper()
	ctx, revision := t.Context(), view.Work.ReadRevision
	state, err := repository.Read(ctx, ref, revision)
	if err != nil {
		t.Fatal(err)
	}
	inputs, _, err := repository.ReadInstanceInputs(ctx, ref, revision)
	if err != nil {
		t.Fatal(err)
	}
	runtime, err := executionplan.OpenBackingInstanceRuntime(inputs.Runtime, state.Plan)
	if err != nil {
		t.Fatal(err)
	}
	env, candidate := state.Plan.Environment, runtime.GetCompose().GetVolumes()[0]
	old, found, err := blueprints.ReadCurrentDesiredInput(ctx, store, env, revision)
	if err != nil || !found {
		t.Fatalf("read authored predecessor Blueprint: %v", err)
	}
	latest, found, err := blueprints.ReadCurrentProjection(ctx, store, env, revision)
	if err != nil || !found {
		t.Fatalf("read effective predecessor Blueprint: %v", err)
	}
	owned, found, err := blueprints.ReadCurrentOwnedIdentities(ctx, store, env, revision)
	if err != nil || !found {
		t.Fatalf("read original Blueprint identities: %v", err)
	}
	compiled := latest.Record
	compiled.RevisionID, compiled.RenderGeneration = ref.TaskID, runtime.GetRenderGeneration()
	compiled.DesiredServices[0].Desired.Image = runtime.ImageReference
	compiled.DesiredServices[0].Desired.Mounts = []core.Mount{
		{Volume: candidate.VolumeId, Mount: change.Postgres.DataPath()},
	}
	compiled.Volumes = []environmentprojection.EnvironmentVolumeIdentity{
		{ID: candidate.VolumeId, Key: candidate.ComposeName, Slug: "postgres-data"},
	}
	compiled.VolumeMounts = []environmentprojection.EnvironmentServiceVolumeMount{{ServiceID: state.Plan.Service,
		VolumeID: candidate.VolumeId, Target: change.Postgres.DataPath()}}
	compiled.NormalizedCompose = []byte(
		fmt.Sprintf("services:\n  postgres:\n    image: %s\n    volumes: [%s:%s]\nvolumes:\n  %s: {}\n",
			runtime.ImageReference, candidate.ComposeName, change.Postgres.DataPath(), candidate.ComposeName),
	)
	compiled.ComposeArtifact, err = (proto.MarshalOptions{Deterministic: true}).Marshal(runtime.Compose)
	if err != nil {
		t.Fatal(err)
	}
	owned.Record.RevisionID, owned.Record.RenderGeneration = compiled.RevisionID, compiled.RenderGeneration
	owned.Record.Volumes = []environmentprojection.OwnedIdentity{{ID: candidate.VolumeId, Name: candidate.ComposeName,
		Slug: "postgres-data", BirthRevisionID: ref.TaskID}}
	next := old.Record
	next.RevisionID, next.RenderGeneration, next.Input.NormalizedCompose = compiled.RevisionID, compiled.RenderGeneration, compiled.NormalizedCompose
	envRead, err := store.GetMany(
		ctx,
		keyvalue.GetManyRequest{Revision: revision, Keys: []string{hierarchy.EnvironmentKey(env)}},
	)
	if err != nil || len(envRead.Values) != 1 || envRead.Values[0] == nil {
		t.Fatalf("read exact Environment record: %v", err)
	}
	marker, guards, err := queue.ReadAcceptedTaskReplay(ctx, view.Work.Task, revision)
	if err != nil {
		t.Fatal(err)
	}
	dependency, _, err := blueprints.EnvironmentBlueprintProjectionEvidence(compiled)
	if err != nil {
		t.Fatal(err)
	}
	desired, err := desiredauthoring.PrepareValues(next, &compiled, owned.Record, marker,
		old.Record.RevisionID, old.Revision, envRead.Values[0].ModRevision, dependency)
	if err != nil {
		t.Fatal(err)
	}
	return compiled, workqueue.Change{
		Conditions: append(desired.Conditions, guards...),
		Mutations:  desired.Mutations,
	}, old.Record.RevisionID
}

func verifyPostgresTerminalRecords(
	t *testing.T,
	store *memoryHierarchyStore,
	compiled environmentprojection.EnvironmentComposeProjection,
	prior string,
	ref ledger.AttemptRef,
	serving change.Receipt,
	committed int64,
	presentPrimary bool,
) {
	t.Helper()
	ctx, env := t.Context(), compiled.EnvironmentID
	servingService := compiled.DesiredServices[0].Desired.ID
	keys := []string{
		backingpostgresruntime.Key(env, servingService),
		environmentprojection.EnvironmentComposeProjectionStorageKey(env),
		blueprints.EnvironmentBlueprintHeadKey(env),
		ledger.PostgresServingPublicationKey(ref.WorkID),
		hierarchy.EnvironmentOperationLockKey(env),
		blueprints.EnvironmentBlueprintRootKey(env, prior),
	}
	read, err := store.GetMany(ctx, keyvalue.GetManyRequest{Keys: keys, Revision: committed})
	if err != nil || len(read.Values) != len(keys) {
		t.Fatalf("read atomically published runtime authority: %v", err)
	}
	for _, value := range read.Values[:4] {
		if value == nil || value.ModRevision != committed {
			t.Fatalf("publication did not commit all owners in one revision: %#v", value)
		}
	}
	if read.Values[4] != nil || read.Values[5] == nil || read.Values[5].ModRevision >= committed {
		t.Fatal("terminal commit did not release its lifecycle lock or preserve its original Blueprint")
	}
	lineage, err := recordcodec.Decode[ledger.PostgresServingPublication](
		read.Values[3].Value,
		"backing-change-postgres-serving-publication",
	)
	if err != nil || lineage.Attempt != ref || lineage.ServingProof != serving.Proof ||
		lineage.OriginalDesiredID != prior || lineage.OriginalDesiredRev != read.Values[5].ModRevision ||
		(len(lineage.OriginalRuntime) != 0) != presentPrimary || (len(lineage.OriginalAbsence) != 0) == presentPrimary {
		t.Fatalf("restore lineage lost the prior Blueprint or exact predecessor proof: %v", err)
	}
	postgres, err := backingpostgresruntime.Decode(read.Values[0].Value)
	if err != nil || postgres.Restore == nil || postgres.Restore.Attempt.Result == nil ||
		*postgres.Restore.Attempt.Result != serving.Proof || postgres.Restore.RenderGeneration != compiled.RenderGeneration {
		t.Fatalf("standard PostgreSQL runtime selector did not retain the verified restored generation: %v", err)
	}
	projection, err := environmentprojection.DecodeEnvironmentComposeProjectionStorage(read.Values[1].Value)
	if err != nil || projection.BackingRuntime == nil || projection.BackingRuntime.Restore == nil ||
		projection.RevisionID != compiled.RevisionID || len(projection.Volumes) != 1 || projection.Volumes[0] != compiled.Volumes[0] {
		t.Fatalf("standard applied projection did not retain the exact restored volume and receipt: %v", err)
	}
	desired, found, err := blueprints.ReadCurrentDesiredInput(ctx, store, env, committed)
	if err != nil || !found || desired.Record.RevisionID != compiled.RevisionID ||
		!bytes.Equal(desired.Record.Input.NormalizedCompose, compiled.NormalizedCompose) {
		t.Fatalf("standard Blueprint head did not select the new logical configuration: %v", err)
	}
}
