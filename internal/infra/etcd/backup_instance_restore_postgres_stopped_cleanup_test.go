package etcd

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	changeledger "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func verifyPostgresInterruptedStoppedCleanup(
	t *testing.T,
	ledger *changeledger.Repository,
	queue *workqueue.Repository,
	ref changeledger.AttemptRef,
	expected executionplan.PostgresShutdownObservation,
	grantRevision, stoppedRevision int64,
	at time.Time,
	commit func(...workqueue.Change) int64,
) {
	t.Helper()
	ctx := t.Context()
	executor, err := queue.ReadExecutor(
		ctx,
		workexecution.Placement{Executor: workexecution.Agent, HostID: ref.Executor.HostID},
	)
	if err != nil {
		t.Fatal(err)
	}
	qualify := ledger.QualifyInterruptedPostgresCandidateForAgentUpdate
	if eligible, err := queue.HostBackingRecoveryUpgradeWindow(ctx, executor.Record.Identity, stoppedRevision, qualify); err != nil ||
		eligible {
		t.Fatalf("current running process qualified for retained recovery update: %v", err)
	}
	requested := executor.Record
	requested.Identity.Generation = 0
	requested.ProcessGeneration[0]++
	registration, registered, err := workqueue.PrepareRegistration(executor, requested)
	if err != nil {
		t.Fatal(err)
	}
	replacement := registered.Identity
	revision := commit(registration)
	if idle, err := queue.HostIdle(ctx, replacement.HostID, revision); err != nil || idle {
		t.Fatalf("independent HostIdle lost the original reservation: %v", err)
	}
	if eligible, err := queue.HostBackingRecoveryUpgradeWindow(ctx, replacement, revision, qualify); err != nil ||
		!eligible {
		t.Fatalf("old stopped pre-fence attempt could not qualify for ordinary Agent update: %v", err)
	}
	orphan := workqueue.SlotKey(replacement, 255)
	raw, err := recordcodec.Encode("execution_slot", workqueue.Slot{TaskID: ids.New(ids.KindTask),
		WorkItemID: ids.New(ids.KindWorkItem), AttemptID: ids.New(ids.KindAttempt)})
	if err != nil {
		t.Fatal(err)
	}
	busy := commit(workqueue.Change{Conditions: []keyvalue.Condition{{Key: orphan}}, Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: orphan, Value: raw,
	}}})
	if eligible, err := queue.HostBackingRecoveryUpgradeWindow(ctx, replacement, busy, qualify); err != nil ||
		eligible {
		t.Fatalf("update window ignored another occupied slot beyond current capacity: %v", err)
	}
	revision = commit(workqueue.Change{Conditions: []keyvalue.Condition{{Key: orphan, ModRevision: busy}},
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationDelete, Key: orphan}}})
	if _, err := ledger.PrepareInterruptedPostgresCandidateCleanup(ctx, ref, revision, replacement, at); err == nil {
		t.Fatal("ordinary private cleanup crossed the shutdown barrier")
	}
	if _, err := ledger.PrepareInterruptedPostgresDormantCleanup(ctx, ref, revision, replacement, at); err == nil {
		t.Fatal("adopted cleanup accepted with only a shutdown checkpoint")
	}
	prepared, err := ledger.PrepareInterruptedPostgresStoppedCleanup(ctx, ref, revision, replacement, at)
	if err != nil || len(prepared.Change.Mutations) != 1 || prepared.ReplayRevision != 0 ||
		prepared.Shutdown != expected || prepared.ShutdownRevision != stoppedRevision ||
		prepared.CandidateGrantRevision != grantRevision || prepared.Launch.GetContainerId() != expected.ContainerID ||
		prepared.Launch.GetPostgres().
			GetDataInode() ==
			0 || len(prepared.PriorRuntime) == 0 || len(prepared.PriorAbsence) != 0 {
		t.Fatalf(
			"stopped retirement did not bind exact launch, shutdown and reviewed predecessor: %+v, %v",
			prepared.Shutdown,
			err,
		)
	}
	defer clearStoppedCleanupFixtureInputs(prepared)
	dormant := changeledger.CandidateLaunchKey(ref.WorkID) + "/postgres-dormant"
	raced := commit(workqueue.Change{Conditions: []keyvalue.Condition{{Key: dormant}},
		Mutations: []keyvalue.Mutation{
			{Type: keyvalue.MutationPut, Key: dormant, Value: []byte("competing adoption evidence")},
		}})
	if result, err := queue.Commit(ctx, prepared.Change); err != nil || result.Succeeded {
		t.Fatalf("candidate cleanup raced across native adoption: %+v, %v", result, err)
	}
	if _, err := ledger.PrepareInterruptedPostgresStoppedCleanup(ctx, ref, raced, replacement, at); err == nil {
		t.Fatal("stopped helper cleanup accepted possible adopted storage")
	}
	if eligible, err := queue.HostBackingRecoveryUpgradeWindow(ctx, replacement, raced, qualify); err != nil ||
		eligible {
		t.Fatalf("unverified adopted storage weakened the stopped pre-fence update window: %v", err)
	}
	commit(workqueue.Change{Conditions: []keyvalue.Condition{{Key: dormant, ModRevision: raced}},
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationDelete, Key: dormant}}})
	saved := commit(prepared.Change)
	replay, err := ledger.PrepareInterruptedPostgresStoppedCleanup(ctx, ref, saved, replacement, at.Add(time.Second))
	if err != nil || replay.ReplayRevision != saved || len(replay.Change.Mutations) != 0 ||
		replay.Shutdown != expected ||
		!replay.RecordedAt.Equal(prepared.RecordedAt) {
		t.Fatalf("stopped cleanup grant did not replay its exact original authority: %v", err)
	}
	defer clearStoppedCleanupFixtureInputs(replay)
	if err := ledger.ConfirmGrantReplay(ctx, replay.Change.Conditions); err != nil {
		t.Fatal(err)
	}
	view, err := queue.ReadResumeAt(ctx, ref.TaskID, ref.WorkID, ref.AttemptID, ref.Executor, saved)
	if err != nil || !view.ActiveAttempt || view.CurrentExecutor || view.Checkpoint.Revision != grantRevision {
		t.Fatalf("stopped cleanup grant changed the original attempt/checkpoint: %+v, %v", view.Checkpoint, err)
	}
	point := replay.Plan.RecoveryPoint
	_, digest, err := executionplan.BackingInstanceRestoreStagingIdentity(ref.TaskID, ref.AttemptID, point)
	if err != nil {
		t.Fatal(err)
	}
	readback := executionplan.InterruptedPostgresStoppedReadback{
		InterruptedPostgresCandidateReadback: executionplan.InterruptedPostgresCandidateReadback{
			ForwardAttemptID: ref.AttemptID, RecoveryPointID: point, CandidateGrantRevision: grantRevision, CleanupGrantRevision: saved,
			RetainedContainerID: expected.ContainerID, CandidateStageVolume: "gp-pg-instance-" + strings.ToLower(ref.AttemptID), ObservedAt: at.Add(time.Second),
		},
		ShutdownRevision:          stoppedRevision,
		AdoptionDestinationAbsent: true,
	}
	copy(readback.SourceRecoveryKey[:], digest)
	foreign := readback
	foreign.AdoptionDestinationAbsent = false
	if _, err := ledger.PrepareInterruptedPostgresStoppedResult(ctx, ref, saved, replacement, foreign, at.Add(2*time.Second)); err == nil {
		t.Fatal("stopped retirement settled without a physical destination absence readback")
	}
	foreign = readback
	foreign.ShutdownRevision++
	if _, err := ledger.PrepareInterruptedPostgresStoppedResult(ctx, ref, saved, replacement, foreign, at.Add(2*time.Second)); err == nil {
		t.Fatal("stopped retirement settled with another shutdown revision")
	}
	settlement, err := ledger.PrepareInterruptedPostgresStoppedResult(
		ctx,
		ref,
		saved,
		replacement,
		readback,
		at.Add(2*time.Second),
	)
	if err != nil {
		t.Fatal(err)
	}
	settled := commit(settlement.Change)
	ack, err := ledger.PrepareInterruptedPostgresStoppedResult(
		ctx,
		ref,
		settled,
		replacement,
		readback,
		at.Add(3*time.Second),
	)
	if err != nil || len(ack.Change.Mutations) != 0 || ack.ReplayRevision != settled {
		t.Fatalf("stopped settlement did not replay the exact durable proof: %v", err)
	}
	if _, err := ledger.PrepareInterruptedPostgresCandidateResult(ctx, ref, settled, replacement, readback.InterruptedPostgresCandidateReadback,
		at.Add(3*time.Second)); err == nil {
		t.Fatal("ordinary cleanup acknowledged the stopped terminal result")
	}
	finished, err := queue.ReadFinishedWork(ctx, ref.TaskID)
	if err != nil {
		t.Fatal(err)
	}
	authority, err := ledger.PrepareInstanceTaskFinish(ctx, finished)
	if err != nil {
		t.Fatal(err)
	}
	taskFinish, err := queue.PrepareTaskFinish(ctx, finished.Task, at.Add(3*time.Second), at.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	commit(authority, taskFinish)
	access := changeledger.CandidateLaunchKey(ref.WorkID) + "/postgres-access"
	var accessRevision int64
	for _, guard := range replay.Change.Conditions {
		if guard.Key == access {
			accessRevision = guard.ModRevision
		}
	}
	if accessRevision == 0 {
		t.Fatal("stopped retirement lost its exact access proof comparison")
	}
	corrupt := commit(workqueue.Change{Conditions: []keyvalue.Condition{{Key: access, ModRevision: accessRevision}},
		Mutations: []keyvalue.Mutation{
			{Type: keyvalue.MutationPut, Key: access, Value: []byte("foreign access proof")},
		}})
	if _, err := ledger.PrepareInterruptedPostgresStoppedResult(ctx, ref, corrupt, replacement, readback, at.Add(4*time.Second)); err == nil {
		t.Fatal("terminal result replay ignored changed private access history")
	}
}

func clearStoppedCleanupFixtureInputs(prepared changeledger.PreparedPostgresStoppedCleanup) {
	clear(prepared.RestoreArtifact)
	clear(prepared.RuntimeInput)
	clear(prepared.PriorRuntime)
	clear(prepared.PriorAbsence)
}
