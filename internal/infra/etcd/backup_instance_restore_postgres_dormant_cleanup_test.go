package etcd

import (
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	changeledger "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func verifyPostgresInterruptedDormantCleanup(
	t *testing.T,
	ledger *changeledger.Repository,
	queue *workqueue.Repository,
	ref changeledger.AttemptRef,
	candidate executionplan.DormantBackingCandidate,
	originalGrant, verified int64,
	priorPresent bool,
	at time.Time,
	commit func(...workqueue.Change) int64,
) {
	t.Helper()
	ctx := t.Context()
	if _, err := ledger.PrepareInterruptedPostgresDormantCleanup(ctx, ref, verified, ref.Executor, at); err == nil {
		t.Fatal("original running process obtained dormant cleanup authority")
	}
	replace := func() (workexecution.Identity, int64) {
		t.Helper()
		executor, err := queue.ReadExecutor(
			ctx,
			workexecution.Placement{Executor: workexecution.Agent, HostID: ref.Executor.HostID},
		)
		if err != nil {
			t.Fatal(err)
		}
		next := executor.Record
		next.Identity.Generation = 0
		next.ProcessGeneration[0]++
		registration, registered, err := workqueue.PrepareRegistration(executor, next)
		if err != nil {
			t.Fatal(err)
		}
		return registered.Identity, commit(registration)
	}
	replacement, revision := replace()
	if _, err := ledger.PrepareInterruptedPostgresCandidateCleanup(ctx, ref, revision, replacement, at); err == nil {
		t.Fatal("verified adoption was incorrectly accepted as a private-stage-only cleanup")
	}
	grant, err := ledger.PrepareInterruptedPostgresDormantCleanup(ctx, ref, revision, replacement, at)
	if err != nil || len(grant.Change.Mutations) != 1 || grant.Dormant != candidate ||
		grant.VerifiedRevision != verified ||
		grant.CandidateGrantRevision != originalGrant ||
		grant.Launch.GetPostgres() == nil ||
		grant.LaunchRevision <= originalGrant ||
		grant.VerifiedCandidate.Effect != grant.CandidateGrant ||
		grant.VerifiedCandidate.Proof != grant.VerifiedCandidate.Observed.Runtime ||
		grant.ReplayRevision != 0 ||
		(len(grant.PriorRuntime) > 0) != priorPresent ||
		(len(grant.PriorAbsence) == 0) != priorPresent {
		t.Fatalf("cannot prepare exact adopted candidate cleanup: revision=%d, %v", grant.VerifiedRevision, err)
	}
	defer clearDormantCleanupFixtureInputs(grant)
	for _, barrier := range []string{
		changeledger.GrantKey(ref.WorkID, 2),
		changeledger.StateKey(ref.WorkID) + "/postgres-enable/start",
	} {
		competing := commit(
			workqueue.Change{Conditions: []keyvalue.Condition{{Key: barrier}}, Mutations: []keyvalue.Mutation{{
				Type: keyvalue.MutationPut, Key: barrier, Value: []byte("competing forward authority"),
			}}},
		)
		if result, err := queue.Commit(ctx, grant.Change); err != nil || result.Succeeded {
			t.Fatalf("cleanup committed concurrently with cutover authority: %+v, %v", result, err)
		}
		if _, err := ledger.PrepareInterruptedPostgresDormantCleanup(ctx, ref, competing, replacement, at); err == nil {
			t.Fatal("dormant cleanup accepted after a cutover authority appeared")
		}
		commit(workqueue.Change{Conditions: []keyvalue.Condition{{Key: barrier, ModRevision: competing}},
			Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationDelete, Key: barrier}}})
	}
	saved := commit(grant.Change)
	replay, err := ledger.PrepareInterruptedPostgresDormantCleanup(ctx, ref, saved, replacement, at.Add(time.Second))
	if err != nil || replay.ReplayRevision != saved || len(replay.Change.Mutations) != 0 ||
		replay.Dormant != grant.Dormant || !replay.RecordedAt.Equal(grant.RecordedAt) {
		t.Fatalf("lost response did not reopen exact dormant cleanup authority: %v", err)
	}
	defer clearDormantCleanupFixtureInputs(replay)
	if err := ledger.ConfirmGrantReplay(ctx, replay.Change.Conditions); err != nil {
		t.Fatal(err)
	}
	latestAgent, latest := replace()
	if err := ledger.ConfirmGrantReplay(ctx, replay.Change.Conditions); err == nil {
		t.Fatal("dormant cleanup replay survived replacement of its process")
	}
	fresh, err := ledger.PrepareInterruptedPostgresDormantCleanup(ctx, ref, latest, latestAgent, at.Add(2*time.Second))
	if err != nil || fresh.ReplayRevision != 0 || len(fresh.Change.Mutations) != 1 ||
		fresh.Change.Mutations[0].Key == grant.Change.Mutations[0].Key || fresh.Dormant != candidate {
		t.Fatalf("later replacement inherited old authority or changed candidate: %v", err)
	}
	defer clearDormantCleanupFixtureInputs(fresh)
	published := commit(fresh.Change)
	view, err := queue.ReadResumeAt(ctx, ref.TaskID, ref.WorkID, ref.AttemptID, ref.Executor, published)
	if err != nil || !view.ActiveAttempt || view.CurrentExecutor || view.Checkpoint.Revision != verified {
		t.Fatalf("cleanup grant changed the original attempt or verified checkpoint: %+v, %v", view.Checkpoint, err)
	}
	verifyPostgresDormantCleanupSettlement(t, ledger, queue, ref, fresh, published, at.Add(3*time.Second), commit)
}

func verifyPostgresDormantCleanupSettlement(
	t *testing.T,
	ledger *changeledger.Repository,
	queue *workqueue.Repository,
	ref changeledger.AttemptRef,
	grant changeledger.PreparedPostgresDormantCleanup,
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
	proof := executionplan.InterruptedAdoptedPostgresReadback{
		InterruptedPostgresCandidateReadback: executionplan.InterruptedPostgresCandidateReadback{
			ForwardAttemptID:       ref.AttemptID,
			RecoveryPointID:        grant.Plan.RecoveryPoint,
			CandidateGrantRevision: grant.CandidateGrantRevision,
			CleanupGrantRevision:   revision,
			RetainedContainerID:    grant.Launch.GetContainerId(),
			CandidateStageVolume:   grant.Launch.GetPostgres().GetStageVolumeName(),
			ObservedAt:             at,
		},
		Adopted: executionplan.DormantPostgresRetirementReadback{
			ForwardAttemptID: ref.AttemptID,
			VerifiedRevision: grant.VerifiedRevision,
			CleanupRevision:  revision,
			ContainerID:      grant.Dormant.ContainerID,
			VolumeID:         grant.Dormant.DataVolumeID,
			DockerName:       grant.Dormant.DataDockerName,
			Device:           grant.Dormant.DataDevice,
			Inode:            grant.Dormant.DataInode,
			ObservedAt:       at,
		},
	}
	copy(proof.SourceRecoveryKey[:], key)
	wrong := proof
	wrong.Adopted.Inode++
	if _, err := ledger.PrepareInterruptedPostgresDormantResult(ctx, ref, revision, grant.Replacement, wrong, at); err == nil {
		t.Fatal("foreign adopted storage settled a PostgreSQL candidate")
	}
	prepared, err := ledger.PrepareInterruptedPostgresDormantResult(ctx, ref, revision, grant.Replacement, proof, at)
	if err != nil {
		t.Fatal(err)
	}
	settledRevision := commit(prepared.Change)
	terminal, err := queue.ReadResumeAt(ctx, ref.TaskID, ref.WorkID, ref.AttemptID, ref.Executor, settledRevision)
	if err != nil || terminal.Attempt.Attempt.Outcome != workexecution.Failed || terminal.ActiveAttempt ||
		terminal.Work.Item.Item.Cleanup != workexecution.CleanupNone || terminal.Checkpoint.Revision != grant.VerifiedRevision {
		t.Fatalf("dormant candidate cleanup did not preserve the original verified checkpoint: %v", err)
	}
	ack, err := ledger.PrepareInterruptedPostgresDormantResult(
		ctx,
		ref,
		settledRevision,
		grant.Replacement,
		proof,
		at.Add(time.Second),
	)
	if err != nil || ack.ReplayRevision != settledRevision || len(ack.Change.Mutations) != 0 {
		t.Fatalf("exact lost dormant cleanup acknowledgement was not read-only: %v", err)
	}
	if _, err := ledger.PrepareInterruptedPostgresDormantResult(ctx, ref, settledRevision, grant.Replacement, wrong, at); err == nil {
		t.Fatal("substituted dormant cleanup received the old acknowledgement")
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
		t.Fatalf("public Task did not settle once the dormant candidate was retired: %v", err)
	}
}

func clearDormantCleanupFixtureInputs(grant changeledger.PreparedPostgresDormantCleanup) {
	clear(grant.RestoreArtifact)
	clear(grant.RuntimeInput)
	clear(grant.PriorRuntime)
	clear(grant.PriorAbsence)
}
