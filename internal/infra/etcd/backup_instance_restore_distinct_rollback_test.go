package etcd

import (
	"bytes"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	ledger "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/blueprints"
	"github.com/AlanD20/groundplane/internal/infra/etcd/desiredauthoring"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func verifyDistinctPostgresRollbackOriginalServing(t *testing.T, repository *ledger.Repository,
	ref ledger.AttemptRef, material ledger.PostgresRollbackAssignmentInputs, grantRevision int64, at time.Time,
	commit func(...workqueue.Change) int64,
) (workexecution.Input, int64) {
	t.Helper()
	ctx := t.Context()
	revision := grantRevision
	for _, action := range []ledger.PostgresFenceAction{ledger.PostgresFenceDisableRestart, ledger.PostgresFenceRequestShutdown} {
		at = at.Add(time.Second)
		prepared, err := repository.PrepareDirectPostgresRollbackFenceAction(
			ctx,
			ref,
			revision,
			ledger.PostgresRollbackFenceActionRequest{
				GrantRevision: grantRevision, Action: action, Candidate: material.Serving.Candidate,
			},
			at,
		)
		if err != nil {
			t.Fatal(err)
		}
		revision = commit(prepared.Change)
	}
	at = at.Add(time.Second)
	prior := material.OriginalFence
	serving := material.Serving.Candidate
	candidate := ledger.PostgresFencePresent{ContainerID: serving.Prepared.ContainerID, StartedAt: serving.StartedAt,
		FinishedAt: at, Status: "exited", RestartDisabled: true,
		Storage: change.PostgresStorageIdentity{Device: serving.Prepared.DataDevice, Inode: serving.Prepared.DataInode}}
	fenced, err := repository.PrepareDirectPostgresRollbackFenceReceipt(
		ctx,
		ref,
		revision,
		ledger.PostgresRollbackFenceReceiptRequest{
			GrantRevision: grantRevision, Original: prior, Candidate: candidate, ObservedAt: at,
		},
		at,
	)
	if err != nil {
		t.Fatal(err)
	}
	fencedRevision := commit(fenced.Change)
	at = at.Add(time.Second)
	verification := ledger.PostgresRollbackOriginalRequest{FenceRevision: fencedRevision, Original: prior,
		Candidate: candidate, OriginalImageID: material.OriginalRuntime.Target.ImageID,
		OriginalArtifactSHA256: material.OriginalRuntime.AppliedArtifactSHA256, ObservedAt: at}
	original, err := repository.PrepareDirectPostgresRollbackOriginal(ctx, ref, fencedRevision, verification, at)
	if err != nil {
		t.Fatal(err)
	}
	verifiedRevision := commit(original.Change)
	at = at.Add(time.Second)
	enable, err := repository.PrepareDirectPostgresRollbackEnableOriginal(
		ctx,
		ref,
		verifiedRevision,
		ledger.PostgresRollbackEnableOriginalRequest{
			VerifyRevision: verifiedRevision, Observation: verification,
		},
		at,
	)
	if err != nil {
		t.Fatal(err)
	}
	enableRevision := commit(enable.Change)
	at = at.Add(time.Second)
	resumed := ledger.PostgresRollbackStartedRuntime{
		ContainerID:    prior.ContainerID,
		LocalImageID:   verification.OriginalImageID,
		ArtifactSHA256: verification.OriginalArtifactSHA256,
		Storage:        prior.Storage,
		StartedAt:      at,
		NetworkID:      serving.NetworkID,
		EndpointID:     strings.Repeat("9", 64),
		Address:        "172.20.1.7",
	}
	at = at.Add(time.Second)
	started, err := repository.PrepareDirectPostgresRollbackOriginalStarted(
		ctx,
		ref,
		enableRevision,
		ledger.PostgresRollbackOriginalStartedRequest{
			GrantRevision: enableRevision, Candidate: candidate, Original: resumed, ObservedAt: at,
		},
		at,
	)
	if err != nil {
		t.Fatal(err)
	}
	startedRevision := commit(started.Change)
	at = at.Add(time.Second)
	proof, err := repository.PrepareDirectPostgresRollbackOriginalServing(
		ctx,
		ref,
		startedRevision,
		ledger.PostgresRollbackOriginalServingRequest{
			StartedRevision: startedRevision, Original: resumed, Candidate: candidate, Primary: true,
			StableAlias: backingendpoint.New(
				material.ForwardPlan.Service,
			), NetworkName: serving.Network, ServerVersion: "16.13",
			PostmasterStartedAt: resumed.StartedAt.Truncate(time.Microsecond), CheckedAt: at, ObservedAt: at,
		},
		at,
	)
	if err != nil {
		t.Fatal(err)
	}
	servingRevision := commit(proof.Change)
	policy := ledger.PostgresRollbackRestartAction{
		ServingRevision: servingRevision,
		Original:        resumed,
		Candidate:       candidate,
		Policy:          material.OriginalRuntime.Target.RestartPolicy,
	}
	at = at.Add(time.Second)
	action, err := repository.PrepareDirectPostgresRollbackRestartAction(ctx, ref, servingRevision, policy, at)
	if err != nil {
		t.Fatal(err)
	}
	actionRevision := commit(action.Change)
	at = at.Add(time.Second)
	restart, err := repository.PrepareDirectPostgresRollbackRestartReport(
		ctx,
		ref,
		actionRevision,
		ledger.PostgresRollbackRestartReport{
			ActionRevision: actionRevision, Action: policy, ObservedAt: at,
		},
		at,
	)
	if err != nil {
		t.Fatal(err)
	}
	return proof.Serving.Proof, commit(restart.Change)
}

func verifyDistinctPostgresRollbackSettlement(
	t *testing.T,
	store *memoryHierarchyStore,
	queue *workqueue.Repository,
	repository *ledger.Repository,
	ref ledger.AttemptRef,
	proof workexecution.Input,
	revision int64,
	at time.Time,
) {
	t.Helper()
	ctx := t.Context()
	view, err := queue.ReadResult(ctx, ref.TaskID, ref.WorkID, ref.AttemptID, ref.Executor, true)
	if err != nil || view.Work.ReadRevision != revision {
		t.Fatalf("read live rollback result authority: %v", err)
	}
	source, err := repository.ReadPostgresRollbackPublicationSource(ctx, view, proof)
	if err != nil {
		t.Fatal(err)
	}
	compiled, desired := prepareDistinctPostgresRollbackDesiredFixture(t, store, queue, view, source)
	prepared, err := repository.PrepareSuccessfulPostgresRollback(ctx, view, proof, compiled, desired, at)
	if err != nil {
		t.Fatalf("prepare exact two-Environment rollback terminal authority: %v", err)
	}
	// Exercise all four authenticated-condition slots in the physical budget.
	session := []keyvalue.Condition{
		{Key: "/test/rollback-agent/credential"},
		{Key: "/test/rollback-agent/forward-binding"},
		{Key: "/test/rollback-agent/reverse-binding"},
		{Key: "/test/rollback-agent/executor"},
	}
	budget, err := queue.Measure(ctx, prepared, workqueue.Change{Conditions: session})
	if err != nil || budget.Operations <= keyvalue.MaximumOperations || budget.Operations > 128 {
		t.Fatalf("fixture did not exercise the closed rollback terminal budget: %+v %v", budget, err)
	}
	t.Logf(
		"closed rollback settlement with session compares uses %d operations and %d bytes",
		budget.Operations,
		budget.Bytes,
	)
	if saved, err := queue.Commit(ctx, prepared, workqueue.Change{Conditions: session}); err == nil || saved.Succeeded {
		t.Fatal("ordinary work accepted the oversized rollback settlement")
	}
	injected, err := queue.Commit(ctx, workqueue.Change{Conditions: session[:1],
		Mutations: []keyvalue.Mutation{
			{Type: keyvalue.MutationPut, Key: session[0].Key, Value: []byte("new session")},
		}})
	if err != nil || !injected.Succeeded {
		t.Fatalf("prepare changed session fence: %+v %v", injected, err)
	}
	if saved, err := repository.PublishSuccessfulPostgresRollback(ctx, view, proof, compiled, desired, session, at); err != nil ||
		saved.Succeeded {
		t.Fatalf("rollback settled despite changed session fence: %+v %v", saved, err)
	}
	activeKey := backingpostgresruntime.Key(source.Forward.Environment, source.Forward.Service)
	active, err := store.Get(ctx, activeKey)
	if err != nil || active.Entry == nil || active.Entry.ModRevision >= injected.Revision {
		t.Fatalf("failed session comparison partially changed serving runtime: %v", err)
	}
	// The retained result can be retried under the currently authenticated CAS.
	session[0].ModRevision = injected.Revision
	saved, err := repository.PublishSuccessfulPostgresRollback(ctx, view, proof, compiled, desired, session, at)
	if err != nil || !saved.Succeeded {
		t.Fatalf("settle exact two-Environment rollback: %+v %v", saved, err)
	}
	if replay, err := repository.PublishSuccessfulPostgresRollback(ctx, view, proof, compiled, desired, session, at); err != nil ||
		replay.Succeeded {
		t.Fatalf("stale rollback publication wrote a second generation: %+v %v", replay, err)
	}
	verifyDistinctPostgresRollbackPublished(
		t,
		store,
		queue,
		repository,
		ref,
		proof,
		compiled,
		activeKey,
		saved.Revision,
		at.Add(time.Second),
	)
}

func verifyDistinctPostgresRollbackPublished(
	t *testing.T,
	store *memoryHierarchyStore,
	queue *workqueue.Repository,
	repository *ledger.Repository,
	ref ledger.AttemptRef,
	proof workexecution.Input,
	compiled environmentprojection.EnvironmentComposeProjection,
	activeKey string,
	settledRevision int64,
	at time.Time,
) {
	t.Helper()
	ctx := t.Context()
	terminal, err := queue.ReadResult(ctx, ref.TaskID, ref.WorkID, ref.AttemptID, ref.Executor, true)
	if err != nil || terminal.Attempt.Revision != settledRevision ||
		terminal.Attempt.Attempt.Outcome != workexecution.Succeeded ||
		terminal.Attempt.Attempt.Result == nil ||
		*terminal.Attempt.Attempt.Result != proof ||
		terminal.Work.Item.Item.Phase != workexecution.Settled {
		t.Fatalf("terminal rollback result differs from settlement: %v", err)
	}
	keys := []string{activeKey, environmentprojection.EnvironmentComposeProjectionStorageKey(compiled.EnvironmentID),
		blueprints.EnvironmentBlueprintHeadKey(compiled.EnvironmentID)}
	for _, claim := range terminal.Work.Item.Item.Claims {
		if claim.ScopeID != terminal.Work.Item.Item.TargetID {
			keys = append(keys, hierarchy.EnvironmentOperationLockKey(claim.ScopeID))
		}
	}
	rows, err := store.GetMany(ctx, keyvalue.GetManyRequest{Revision: settledRevision, Keys: keys})
	if err != nil || len(rows.Values) != 6 {
		t.Fatalf("read all three exact Environment fences and rollback publication: %v", err)
	}
	for i, row := range rows.Values {
		if i < 3 && (row == nil || row.ModRevision != settledRevision) || i >= 3 && row != nil {
			t.Fatalf("settlement failed to publish exact serving ownership or release fence at index %d", i)
		}
	}
	active, err := backingpostgresruntime.Decode(rows.Values[0].Value)
	if err != nil || active.Rollback == nil || active.Rollback.Attempt.Result == nil ||
		*active.Rollback.Attempt.Result != proof ||
		!bytes.Equal(active.Artifact, compiled.ComposeArtifact) {
		t.Fatalf("rollback selected a runtime other than the verified retained original: %v", err)
	}
	finished, err := queue.ReadFinishedWork(ctx, ref.TaskID)
	if err != nil {
		t.Fatal(err)
	}
	guards, err := repository.PreparePostgresRollbackTaskFinish(ctx, finished)
	if err != nil {
		t.Fatal(err)
	}
	public, err := queue.PrepareTaskFinish(ctx, finished.Task, at, at.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	result, err := queue.Commit(ctx, guards, public)
	if err != nil || !result.Succeeded {
		t.Fatalf("finish exact public rollback Task and release forward retention: %+v %v", result, err)
	}
	task, _, err := queue.ReadTask(ctx, ref.TaskID, result.Revision)
	if err != nil || task.Task.Outcome != workexecution.Succeeded || task.Task.FinishedAt == nil ||
		!task.Task.FinishedAt.Equal(at) {
		t.Fatalf("public rollback did not finish successfully: %v", err)
	}
}

func prepareDistinctPostgresRollbackDesiredFixture(
	t *testing.T,
	store *memoryHierarchyStore,
	queue *workqueue.Repository,
	view workqueue.ResumeView,
	source ledger.PostgresRollbackSource,
) (environmentprojection.EnvironmentComposeProjection, workqueue.Change) {
	t.Helper()
	ctx, env, revision := t.Context(), source.Forward.Environment, source.ReadRevision
	active, found, err := blueprints.ReadCurrentDesiredInput(ctx, store, env, revision)
	if err != nil || !found {
		t.Fatalf("read active candidate Blueprint: %v", err)
	}
	old, found, err := blueprints.ReadOwnedIdentitiesRevision(
		ctx,
		store,
		env,
		source.OriginalDesired.RevisionID,
		revision,
	)
	if err != nil || !found {
		t.Fatalf("read historical Blueprint identities: %v", err)
	}
	compiled := source.OriginalApplied
	compiled.RevisionID, compiled.RenderGeneration = view.Work.Task.Task.ID, active.Record.RenderGeneration+1
	compiled.BackingRuntime = nil
	compiled.NormalizedCompose = source.OriginalDesired.Input.NormalizedCompose
	original := source.OriginalDesired
	original.RevisionID, original.RenderGeneration = compiled.RevisionID, compiled.RenderGeneration
	owned := old.Record
	owned.RevisionID, owned.RenderGeneration = compiled.RevisionID, compiled.RenderGeneration
	volume := compiled.Volumes[0]
	owned.Volumes = []environmentprojection.OwnedIdentity{{ID: volume.ID, Name: volume.Key, Slug: volume.Slug,
		BirthRevisionID: source.OriginalDesired.RevisionID}}
	marker, guards, err := queue.ReadAcceptedTaskReplay(ctx, view.Work.Task, revision)
	if err != nil {
		t.Fatal(err)
	}
	root, err := store.GetMany(ctx, keyvalue.GetManyRequest{Revision: revision, Keys: []string{
		hierarchy.EnvironmentKey(
			env,
		), blueprints.EnvironmentBlueprintEffectiveProjectionKey(env, source.OriginalDesired.RevisionID),
	}})
	if err != nil || root.Values[0] == nil || root.Values[1] == nil {
		t.Fatalf("read exact two-Environment rollback desired guards: %v", err)
	}
	digest, _, err := blueprints.EnvironmentBlueprintProjectionEvidence(compiled)
	if err != nil {
		t.Fatal(err)
	}
	desired, err := desiredauthoring.PrepareValues(
		original,
		&compiled,
		owned,
		marker,
		active.Record.RevisionID,
		active.Revision,
		root.Values[0].ModRevision,
		digest,
	)
	if err != nil {
		t.Fatal(err)
	}
	guards = append(
		guards,
		keyvalue.Condition{Key: root.Values[1].Key, ModRevision: root.Values[1].ModRevision},
		keyvalue.Condition{
			Key: blueprints.EnvironmentBlueprintOwnedIdentitiesKey(
				env,
				source.OriginalDesired.RevisionID,
			), ModRevision: old.Revision,
		},
	)
	return compiled, workqueue.Change{Conditions: append(desired.Conditions, guards...), Mutations: desired.Mutations}
}
