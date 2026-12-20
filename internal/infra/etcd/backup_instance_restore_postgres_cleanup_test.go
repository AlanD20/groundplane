package etcd

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	changeledger "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func verifyPostgresInterruptedCandidateCleanup(
	t *testing.T,
	ledger *changeledger.Repository,
	queue *workqueue.Repository,
	ref changeledger.AttemptRef,
	executor workqueue.ExecutorRecord,
	grantRevision, launchRevision int64,
	launch *agentpb.BackingChangeCandidateLaunch,
	at time.Time,
	commit func(...workqueue.Change) int64,
	settle bool,
) {
	t.Helper()
	ctx := t.Context()
	revision := max(grantRevision, launchRevision)
	if _, err := ledger.PrepareInterruptedPostgresCandidateCleanup(ctx, ref, revision, executor.Identity, at); err == nil {
		t.Fatal("current process obtained interrupted cleanup for its own forward attempt")
	}
	executor.Identity.Generation++
	executor.ProcessGeneration[0]++
	executor.Ready = false
	raw, err := workqueue.EncodeExecutor(executor)
	if err != nil {
		t.Fatal(err)
	}
	revision = commit(
		workqueue.Change{
			Conditions: []keyvalue.Condition{{Key: changeledger.GrantKey(ref.WorkID, 1), ModRevision: grantRevision}},
			Mutations: []keyvalue.Mutation{
				{Type: keyvalue.MutationPut, Key: workqueue.ExecutorKey(executor.Identity), Value: raw},
			},
		},
	)
	prepared, err := ledger.PrepareInterruptedPostgresCandidateCleanup(ctx, ref, revision, executor.Identity, at)
	if err != nil || len(prepared.Change.Mutations) != 1 || prepared.CandidateGrantRevision != grantRevision ||
		prepared.LaunchRevision != launchRevision || !proto.Equal(prepared.Launch, launch) || prepared.ReplayRevision != 0 ||
		prepared.Forward.Executor != ref.Executor || prepared.Replacement != executor.Identity ||
		len(prepared.RestoreArtifact) == 0 || len(prepared.RuntimeInput) == 0 {
		t.Fatalf("cannot prepare exact replacement cleanup: %+v, %v", prepared.Change.Conditions, err)
	}
	defer clear(prepared.RestoreArtifact)
	defer clear(prepared.RuntimeInput)
	for _, barrier := range []string{
		changeledger.CandidateLaunchKey(ref.WorkID) + "/postgres-shutdown",
		changeledger.GrantKey(ref.WorkID, 2),
	} {
		blocked := commit(
			workqueue.Change{Conditions: []keyvalue.Condition{{Key: barrier}}, Mutations: []keyvalue.Mutation{{
				Type: keyvalue.MutationPut, Key: barrier, Value: []byte("competing cutover barrier"),
			}}},
		)
		if result, err := queue.Commit(ctx, prepared.Change); err != nil || result.Succeeded {
			t.Fatalf("cleanup raced through a committed adoption or fence barrier: %+v, %v", result, err)
		}
		if _, err := ledger.PrepareInterruptedPostgresCandidateCleanup(ctx, ref, blocked, executor.Identity, at); err == nil {
			t.Fatal("cleanup accepted when shutdown or fencing may have been authorized")
		}
		commit(workqueue.Change{Conditions: []keyvalue.Condition{{Key: barrier, ModRevision: blocked}},
			Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationDelete, Key: barrier}}})
	}
	savedRevision := commit(prepared.Change)
	replay, err := ledger.PrepareInterruptedPostgresCandidateCleanup(
		ctx,
		ref,
		savedRevision,
		executor.Identity,
		at.Add(time.Second),
	)
	if err != nil || replay.ReplayRevision != savedRevision || !replay.RecordedAt.Equal(prepared.RecordedAt) ||
		len(replay.Change.Mutations) != 0 || !proto.Equal(replay.Launch, prepared.Launch) {
		t.Fatalf(
			"lost response did not reopen the committed cleanup grant: revision=%d, %v",
			replay.ReplayRevision,
			err,
		)
	}
	defer clear(replay.RestoreArtifact)
	defer clear(replay.RuntimeInput)
	if err := ledger.ConfirmGrantReplay(ctx, replay.Change.Conditions); err != nil {
		t.Fatal(err)
	}
	view, err := queue.ReadResumeAt(ctx, ref.TaskID, ref.WorkID, ref.AttemptID, ref.Executor, savedRevision)
	if err != nil || !view.ActiveAttempt || view.CurrentExecutor || view.Checkpoint.Revision != grantRevision {
		t.Fatalf(
			"cleanup grant changed forward execution checkpoint or settled the attempt: %+v, %v",
			view.Checkpoint,
			err,
		)
	}
	if settle {
		verifyPostgresInterruptedCleanupSettlement(
			t,
			ledger,
			queue,
			ref,
			replay,
			savedRevision,
			at.Add(2*time.Second),
			commit,
		)
		return
	}
	_, source, err := executionplan.BackingInstanceRestoreStagingIdentity(
		ref.TaskID,
		ref.AttemptID,
		replay.Plan.RecoveryPoint,
	)
	if err != nil {
		t.Fatal(err)
	}
	stale := executionplan.InterruptedPostgresCandidateReadback{ForwardAttemptID: ref.AttemptID,
		RecoveryPointID: replay.Plan.RecoveryPoint, CandidateGrantRevision: grantRevision, CleanupGrantRevision: savedRevision,
		RetainedContainerID: replay.Launch.GetContainerId(), CandidateStageVolume: "gp-pg-instance-" + strings.ToLower(ref.AttemptID),
		ObservedAt: at.Add(time.Second)}
	copy(stale.SourceRecoveryKey[:], source)
	stalePublish, err := ledger.PrepareInterruptedPostgresCandidateResult(ctx, ref, savedRevision, replay.Replacement,
		stale, at.Add(2*time.Second))
	if err != nil {
		t.Fatalf("previous replacement's cleanup report could not prepare while current: %v", err)
	}
	defer keyvalue.ClearMutationValues(stalePublish.Change.Mutations)
	executor.Identity.Generation++
	executor.ProcessGeneration[0]++
	raw, err = workqueue.EncodeExecutor(executor)
	if err != nil {
		t.Fatal(err)
	}
	next := commit(
		workqueue.Change{
			Conditions: []keyvalue.Condition{{Key: changeledger.GrantKey(ref.WorkID, 1), ModRevision: grantRevision}},
			Mutations: []keyvalue.Mutation{
				{Type: keyvalue.MutationPut, Key: workqueue.ExecutorKey(executor.Identity), Value: raw},
			},
		},
	)
	if result, err := queue.Commit(ctx, stalePublish.Change); err != nil || result.Succeeded {
		t.Fatalf("cleanup settlement raced across replacement process registration: %+v, %v", result, err)
	}
	if err := ledger.ConfirmGrantReplay(ctx, replay.Change.Conditions); err == nil {
		t.Fatal("previous replacement still had grant authority after the next process registered")
	}
	third, err := ledger.PrepareInterruptedPostgresCandidateCleanup(
		ctx,
		ref,
		next,
		executor.Identity,
		at.Add(2*time.Second),
	)
	if err != nil || third.ReplayRevision != 0 || len(third.Change.Mutations) != 1 ||
		third.Change.Mutations[0].Key == prepared.Change.Mutations[0].Key ||
		third.CandidateGrantRevision != grantRevision || third.LaunchRevision != launchRevision ||
		!proto.Equal(third.Launch, replay.Launch) || third.Replacement != executor.Identity {
		t.Fatalf("later replacement did not independently obtain authority for the same exact sandbox: %v", err)
	}
	defer clear(third.RestoreArtifact)
	defer clear(third.RuntimeInput)
	thirdRevision := commit(third.Change)
	thirdReplay, err := ledger.PrepareInterruptedPostgresCandidateCleanup(
		ctx,
		ref,
		thirdRevision,
		executor.Identity,
		at.Add(3*time.Second),
	)
	if err != nil || thirdReplay.ReplayRevision != thirdRevision || len(thirdReplay.Change.Mutations) != 0 {
		t.Fatalf("later replacement could not replay its own cleanup grant: %v", err)
	}
	defer clear(thirdReplay.RestoreArtifact)
	defer clear(thirdReplay.RuntimeInput)
	if _, err := ledger.PrepareInterruptedPostgresCandidateResult(ctx, ref, thirdRevision, replay.Replacement,
		stale, at.Add(4*time.Second)); err == nil {
		t.Fatal("previous replacement's cleanup report could settle after the current process committed another grant")
	}
	if _, err := ledger.PrepareInterruptedPostgresCandidateResult(ctx, ref, thirdRevision, thirdReplay.Replacement,
		stale, at.Add(4*time.Second)); err == nil {
		t.Fatal("current process could settle using an earlier cleanup grant revision")
	}
	verifyPostgresInterruptedCleanupSettlement(
		t,
		ledger,
		queue,
		ref,
		thirdReplay,
		thirdRevision,
		at.Add(4*time.Second),
		commit,
	)
}

func verifyPostgresInterruptedCleanupSettlement(
	t *testing.T,
	ledger *changeledger.Repository,
	queue *workqueue.Repository,
	ref changeledger.AttemptRef,
	grant changeledger.PreparedPostgresCandidateCleanup,
	revision int64,
	at time.Time,
	commit func(...workqueue.Change) int64,
) {
	t.Helper()
	ctx := t.Context()
	_, key, err := executionplan.BackingInstanceRestoreStagingIdentity(
		ref.TaskID,
		ref.AttemptID,
		grant.Plan.RecoveryPoint,
	)
	if err != nil {
		t.Fatal(err)
	}
	proof := executionplan.InterruptedPostgresCandidateReadback{
		ForwardAttemptID:       ref.AttemptID,
		RecoveryPointID:        grant.Plan.RecoveryPoint,
		CandidateGrantRevision: grant.CandidateGrantRevision,
		CleanupGrantRevision:   grant.ReplayRevision,
		RetainedContainerID:    grant.Launch.GetContainerId(),
		CandidateStageVolume:   "gp-pg-instance-" + strings.ToLower(ref.AttemptID),
		ObservedAt:             at,
	}
	copy(proof.SourceRecoveryKey[:], key)
	wrong := proof
	wrong.SourceRecoveryKey[0] ^= 0xff
	if _, err := ledger.PrepareInterruptedPostgresCandidateResult(ctx, ref, revision, grant.Replacement, wrong, at); err == nil {
		t.Fatal("foreign source proof settled a PostgreSQL candidate")
	}
	prepared, err := ledger.PrepareInterruptedPostgresCandidateResult(ctx, ref, revision, grant.Replacement, proof, at)
	if err != nil {
		t.Fatal(err)
	}
	settledRevision := commit(prepared.Change)
	terminal, err := queue.ReadResumeAt(ctx, ref.TaskID, ref.WorkID, ref.AttemptID, ref.Executor, settledRevision)
	if err != nil || terminal.Attempt.Attempt.Outcome != workexecution.Failed || terminal.ActiveAttempt ||
		terminal.Work.Item.Item.Cleanup != workexecution.CleanupNone || terminal.Checkpoint.Revision != grant.CandidateGrantRevision {
		t.Fatalf("cleanup did not settle the original attempt with the original initial grant: %v", err)
	}
	ack, err := ledger.PrepareInterruptedPostgresCandidateResult(
		ctx,
		ref,
		settledRevision,
		grant.Replacement,
		proof,
		at.Add(time.Second),
	)
	if err != nil || ack.ReplayRevision != settledRevision || len(ack.Change.Mutations) != 0 {
		t.Fatalf("exact lost-result replay was not read-only: %v", err)
	}
	if _, err := ledger.PrepareInterruptedPostgresCandidateResult(ctx, ref, settledRevision, grant.Replacement, wrong, at); err == nil {
		t.Fatal("substituted result received the old acknowledgement")
	}
	finished, err := queue.ReadFinishedWork(ctx, ref.TaskID)
	if err != nil {
		t.Fatal(err)
	}
	authority, err := ledger.PrepareInstanceTaskFinish(ctx, finished)
	if err != nil {
		t.Fatal(err)
	}
	completed, err := queue.PrepareTaskFinish(ctx, finished.Task, at, at.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	finishedRevision := commit(authority, completed)
	task, _, err := queue.ReadTask(ctx, ref.TaskID, finishedRevision)
	if err != nil || task.Task.Outcome != workexecution.Failed || task.Task.FinishedAt == nil {
		t.Fatalf("public Task did not settle as failed after cleanup: %v", err)
	}
}
