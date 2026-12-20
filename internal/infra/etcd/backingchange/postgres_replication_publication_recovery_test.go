package backingchange

import (
	"bytes"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/services"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"google.golang.org/protobuf/proto"
)

func verifyRecoveredPostgresReplicationPublication(t *testing.T, store *mvccStore, ref AttemptRef,
	actor workexecution.Identity, proof workexecution.Input, at time.Time,
) {
	t.Helper()
	ctx := t.Context()
	repository, err := NewRepository(&protectedPostgresCleanupStore{mvccStore: store})
	if err != nil {
		t.Fatal(err)
	}
	view, err := repository.work.ReadResult(ctx, ref.TaskID, ref.WorkID, ref.AttemptID, ref.Executor, true)
	if err != nil {
		t.Fatal(err)
	}
	selected, err := repository.ReadInterruptedPostgresReplicationSettlementRuntime(ctx, view, actor, proof, at)
	if err != nil || selected.Runtime == nil || selected.RestartRev <= selected.RestartGrant.Revision {
		t.Fatalf("recovered policy did not reopen its exact publication runtime: %v", err)
	}
	verificationKey := postgresReplicationServingRecoveryKey(ref.WorkID)
	if row := store.at(verificationKey, view.Work.ReadRevision); row != nil &&
		!slices.Contains(selected.Conditions, keyvalue.Condition{Key: verificationKey, ModRevision: row.ModRevision}) {
		t.Fatal("publication omitted the exact recovered serving witness")
	}
	loaded, err := repository.load(ctx, ref, view.Work.ReadRevision)
	if err != nil {
		t.Fatal(err)
	}
	completion, err := repository.work.ReadCompletionAt(ctx, view)
	if err != nil {
		t.Fatal(err)
	}
	completion.At = at.Add(time.Second)
	completion.Result = workexecution.Completion{
		Outcome:        workexecution.Succeeded,
		EffectsSettled: true,
		Evidence:       proof,
	}
	_, terminal, err := workexecution.Finish(
		view.Work.Item.Item,
		view.Attempt.Attempt,
		completion.Result,
		completion.At,
	)
	if err != nil || terminal.FinishedAt == nil || !terminal.FinishedAt.After(terminal.Deadline) {
		t.Fatalf("recovered result could not complete its retained original attempt: %v", err)
	}
	settled, err := workqueue.PrepareCompletion(completion)
	if err != nil {
		t.Fatal(err)
	}
	defer keyvalue.ClearMutationValues(settled.Mutations)
	artifact, err := (proto.MarshalOptions{Deterministic: true}).Marshal(selected.Runtime.GetCompose())
	if err != nil {
		t.Fatal(err)
	}
	captured := projectPostgresReplicationRuntimeChange(loaded, selected)
	published, err := environmentprojection.NewBackingPostgresRuntimeChangeReceipt(
		artifact, strings.Repeat("a", 64), terminal, *view.Checkpoint.Record, captured)
	if err != nil || published == nil || published.Attempt.Result == nil || *published.Attempt.Result != proof {
		t.Fatalf("exact late grant/receipt could not produce applied authority: %v", err)
	}
	_, service, err := environmentprojection.SelectBackingPostgresRuntimeChange(*published, artifact)
	if err != nil || service.GetServiceId() != loaded.state.Plan.Service ||
		published.AcknowledgedAt != completion.At || published.LocalImageID != selected.Restart.Serving.Candidate.Prepared.LocalImageID {
		t.Fatalf("published evidence did not reopen the serving runtime: %v", err)
	}
	plan := loaded.state.Plan
	current, err := backingpostgresruntime.FromRuntimeChange(environmentprojection.EnvironmentComposeProjection{
		EnvironmentID: plan.Environment, BackingRuntime: published, ComposeArtifact: artifact,
		RenderGeneration: published.RenderGeneration,
		DesiredServices: []services.EnvironmentServiceProjection{
			{
				EnvironmentID:    plan.Environment,
				BackingNetworkID: selected.RestartGrant.OriginalGrant.Basis.Fence.Intent.Binding.Serving.Network,
				Desired: core.Service{
					ID:             plan.Service,
					Adapter:        "postgres",
					AdapterVersion: "16",
					Restart:        selected.Restart.Policy.Name,
				},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := backingpostgresruntime.Encode(current)
	if err != nil {
		t.Fatal(err)
	}
	defer clear(encoded)
	persisted, err := backingpostgresruntime.Decode(encoded)
	if err != nil || persisted.RuntimeChange == nil || persisted.RuntimeChange.Attempt.Result == nil ||
		*persisted.RuntimeChange.Attempt.Result != proof {
		t.Fatalf("persisted PostgreSQL runtime did not retain the recovered proof: %v", err)
	}
	branch := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
	restartKey := postgresReplicationReplacementRestartKey(ref.WorkID)
	putRollbackJoined(t, branch, restartKey, []byte("changed restart grant"))
	rival, err := NewRepository(&protectedPostgresCleanupStore{mvccStore: branch})
	if err != nil {
		t.Fatal(err)
	}
	if err := rival.confirmGrantReplay(
		ctx,
		selected.Conditions,
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
	); err == nil {
		t.Fatal("changed restart authorization could race publication")
	}
	if captured.OriginalRetirementRecovery != nil && captured.ReplacementRestartRecovery != nil &&
		store.at(blueprints.EnvironmentBlueprintHeadKey(plan.Environment), store.revision) != nil {
		t.Run("atomic_publication", func(t *testing.T) {
			verifyAtomicRecoveredPostgresReplicationPublication(t, store, repository, loaded, ref, view, actor,
				selected, artifact, proof, completion.At)
		})
	}
}

func verifyAtomicRecoveredPostgresReplicationPublication(t *testing.T, store *mvccStore, repository *Repository,
	loaded snapshot, ref AttemptRef, view workqueue.ResumeView, actor workexecution.Identity,
	selected PostgresReplicationSettlementRuntime, artifact []byte, proof workexecution.Input, at time.Time,
) {
	t.Helper()
	ctx := t.Context()
	plan := loaded.state.Plan
	previous, found, err := blueprints.ReadCurrentDesiredInput(ctx, store, plan.Environment, store.revision)
	if err != nil || !found {
		t.Fatalf("the reviewed predecessor Blueprint did not reopen: %v", err)
	}
	runtime := selected.Runtime
	projection := postgresReplicationPublicationFixtureProjection(plan.Environment,
		selected.RestartGrant.OriginalGrant.Basis.Fence.Intent.Binding.Serving.Network, ref.TaskID,
		runtime.GetRenderGeneration(), plan.Service, runtime.GetImageReference(), selected.Restart.Policy.Name,
		plan.CandidateVolume, runtime.GetCompose().GetVolumes()[0].GetComposeName(), artifact)
	desired := preparePostgresReplicationPublicationFixtureBlueprint(
		t, store, plan.BackingProject, projection, previous.Record.RevisionID, view.Work.Task.Task.CreatedAt)
	defer keyvalue.ClearMutationValues(desired.Mutations)
	session := []keyvalue.Condition{{Key: workqueue.ExecutorKey(actor), ModRevision: view.ExecutorRevision}}

	runtimeKey := backingpostgresruntime.Key(plan.Environment, plan.Service)
	appliedKey := environmentprojection.EnvironmentComposeProjectionStorageKey(plan.Environment)
	originalRuntime := store.at(runtimeKey, store.revision)
	originalApplied := store.at(appliedKey, store.revision)
	retainedKey := PostgresRetainedPhysicalKey(plan.Environment, plan.PriorVolume, ref.WorkID)
	historyKey := postgresReplicationPublicationKey(ref.WorkID)
	race := forkRollbackJoinedStore(store)
	putRollbackJoined(t, race, appliedKey, originalApplied.Value)
	rival, err := NewRepository(&protectedPostgresCleanupStore{mvccStore: race})
	if err != nil {
		t.Fatal(err)
	}
	result, err := rival.PublishInterruptedPostgresReplicationChange(
		ctx,
		view,
		actor,
		proof,
		projection,
		desired,
		session,
		at,
	)
	if err != nil || result.Succeeded || race.at(historyKey, race.revision) != nil ||
		race.at(retainedKey, race.revision) != nil ||
		race.at(runtimeKey, race.revision).ModRevision != originalRuntime.ModRevision ||
		race.at(workqueue.AttemptKey(ref.AttemptID), race.revision).ModRevision != view.Attempt.Revision ||
		race.at(hierarchy.EnvironmentOperationLockKey(plan.Environment), race.revision) == nil {
		t.Fatalf("changed applied projection allowed partial recovered publication: %+v %v", result, err)
	}
	result, err = repository.PublishInterruptedPostgresReplicationChange(
		ctx,
		view,
		actor,
		proof,
		projection,
		desired,
		session,
		at,
	)
	if err != nil || !result.Succeeded {
		t.Fatalf("exact recovered policy did not publish atomically: %+v %v", result, err)
	}
	rollbackJoinedMarkVersions(store, desired)
	revision := result.Revision
	headKey := blueprints.EnvironmentBlueprintHeadKey(plan.Environment)
	for _, key := range []string{headKey, runtimeKey, appliedKey, retainedKey, historyKey, workqueue.AttemptKey(ref.AttemptID)} {
		if row := store.at(key, revision); row == nil || row.ModRevision != revision {
			t.Fatalf("recovered settlement did not publish %s at the same revision", key)
		}
	}
	active, err := backingpostgresruntime.Decode(store.at(runtimeKey, revision).Value)
	if err != nil || active.RuntimeChange == nil ||
		active.RuntimeChange.RuntimeChange.OriginalRetirementRecovery == nil ||
		active.RuntimeChange.RuntimeChange.ReplacementRestartRecovery == nil ||
		active.RuntimeChange.Attempt.Result == nil || *active.RuntimeChange.Attempt.Result != proof ||
		!bytes.Equal(artifact, active.Artifact) {
		t.Fatalf("runtime record did not persist the exact selected config and recovered grant provenance: %v", err)
	}
	applied, err := environmentprojection.DecodeEnvironmentComposeProjectionStorage(
		store.at(appliedKey, revision).Value,
	)
	if err != nil || applied.RevisionID != ref.TaskID || applied.BackingRuntime == nil ||
		!bytes.Equal(
			artifact,
			applied.ComposeArtifact,
		) || applied.DesiredServices[0].Desired.Restart != selected.Restart.Policy.Name {
		t.Fatalf("applied environment did not reopen the exact serving configuration: %v", err)
	}
	head, found, err := blueprints.ReadCurrentDesiredInput(ctx, store, plan.Environment, revision)
	if err != nil || !found || head.Record.RevisionID != ref.TaskID ||
		head.Record.RenderGeneration != projection.RenderGeneration {
		t.Fatalf("desired Blueprint head did not advance to the candidate: %v", err)
	}
	retained, err := decode[PostgresRetainedPhysical](
		postgresRetainedPhysicalKind,
		store.at(retainedKey, revision),
		retainedKey,
		revision,
	)
	if err != nil || retained.ServingProof != proof || retained.Volume.ID != plan.PriorVolume ||
		retained.Fence == nil || retained.Fence.Storage != selected.RestartGrant.OriginalRetired.Storage ||
		retained.Fence.ContainerID != selected.RestartGrant.OriginalRetired.ContainerID {
		t.Fatalf("publication did not retain the exact retired original: %v", err)
	}
	history, err := decode[postgresReplicationPublication](
		postgresReplicationPublicationKind,
		store.at(historyKey, revision),
		historyKey,
		revision,
	)
	if err != nil || history.OriginalDesiredID != previous.Record.RevisionID || history.Proof != proof ||
		!bytes.Equal(
			history.OriginalApplied,
			originalApplied.Value,
		) || !bytes.Equal(history.OriginalPostgres, originalRuntime.Value) {
		t.Fatalf("publication did not preserve the reviewed predecessor bundle: %v", err)
	}
	_, final, err := repository.work.ReadAttempt(ctx, ref.TaskID, ref.WorkID, 1, revision)
	if err != nil || final.Revision != revision || final.Attempt.Outcome != workexecution.Succeeded ||
		final.Attempt.Result == nil || *final.Attempt.Result != proof || final.Attempt.FinishedAt == nil ||
		!final.Attempt.FinishedAt.After(final.Attempt.Deadline) {
		t.Fatalf("publication did not settle the original Work: %v", err)
	}
	for _, lock := range loaded.state.Locks {
		if store.at(hierarchy.EnvironmentOperationLockKey(lock.EnvironmentID), revision) != nil {
			t.Fatal("successful settlement retained an Environment operation lock")
		}
	}
	for _, claim := range view.Work.Item.Item.Claims {
		if store.at(workqueue.ClaimKey(claim), revision) != nil {
			t.Fatal("successful settlement retained a Work claim")
		}
	}
}
