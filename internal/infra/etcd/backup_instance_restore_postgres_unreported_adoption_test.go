package etcd

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	changeledger "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func verifyPostgresInterruptedUnreportedAdoption(
	t *testing.T,
	ledger *changeledger.Repository,
	queue *workqueue.Repository,
	ref changeledger.AttemptRef,
	shutdownRevision int64,
	at time.Time,
	commit func(...workqueue.Change) int64,
) {
	t.Helper()
	ctx := t.Context()
	target := workexecution.Placement{Executor: workexecution.Agent, HostID: ref.Executor.HostID}
	replace := func() (workexecution.Identity, int64) {
		t.Helper()
		executor, err := queue.ReadExecutor(ctx, target)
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
	qualify := ledger.QualifyInterruptedPostgresCandidateForAgentUpdate
	if eligible, err := queue.HostBackingRecoveryUpgradeWindow(ctx, ref.Executor, shutdownRevision, qualify); err != nil ||
		eligible {
		t.Fatalf("predecessor update admitted the worker still assigned to the current process: %v", err)
	}
	replacement, revision := replace()
	stopped, err := ledger.PrepareInterruptedPostgresStoppedCleanup(ctx, ref, revision, replacement, at)
	if err != nil {
		t.Fatal(err)
	}
	defer clearStoppedCleanupFixtureInputs(stopped)
	inspect := commit(stopped.Change)
	runtime, err := executionplan.OpenBackingInstanceRuntime(stopped.RuntimeInput, stopped.Plan)
	if err != nil {
		t.Fatal(err)
	}
	launch := stopped.Launch.GetPostgres()
	observation := changeledger.InterruptedPostgresAdoptedObservation{
		ShutdownRevision: shutdownRevision, InspectionGrantRevision: inspect, PriorReference: *stopped.Plan.PriorRuntime,
		PriorData:  change.PostgresStorageIdentity{Device: launch.GetPayloadDevice(), Inode: launch.GetDataInode() + 1},
		ObservedAt: at.Add(time.Second), Dormant: executionplan.DormantBackingCandidate{
			Input: stopped.Plan.CandidateInput, ArtifactID: runtime.GetCompose().GetArtifactId(), ContainerID: strings.Repeat("f", 64),
			LocalImageID: "sha256:" + hex.EncodeToString(
				runtime.GetLocalImageIdSha256(),
			), ConfigSHA256: sha256.Sum256([]byte("exact resolved configuration")),
			DataVolumeID: stopped.Plan.CandidateVolume, DataDockerName: "gp_vol_" + strings.ToLower(stopped.Plan.CandidateVolume),
			DataDevice: launch.GetPayloadDevice(), DataInode: launch.GetDataInode(),
		},
	}
	wrong := observation
	wrong.PriorData.Inode = wrong.Dormant.DataInode
	if _, err := ledger.PrepareInterruptedPostgresAdoptedObservation(ctx, ref, inspect, replacement, wrong, at.Add(2*time.Second)); err == nil {
		t.Fatal("candidate aliasing predecessor storage was admitted")
	}
	wrong = observation
	wrong.Dormant.DataInode++
	if _, err := ledger.PrepareInterruptedPostgresAdoptedObservation(ctx, ref, inspect, replacement, wrong, at.Add(2*time.Second)); err == nil {
		t.Fatal("adopted candidate with a foreign recovered inode was admitted")
	}
	if _, err := ledger.PrepareInterruptedPostgresAdoptedCleanup(ctx, ref, inspect, replacement, at.Add(2*time.Second)); err == nil {
		t.Fatal("retirement was granted without recorded observation")
	}
	recorded, err := ledger.PrepareInterruptedPostgresAdoptedObservation(
		ctx,
		ref,
		inspect,
		replacement,
		observation,
		at.Add(2*time.Second),
	)
	if err != nil {
		t.Fatal(err)
	}
	ordinary, err := ledger.PrepareInterruptedPostgresStoppedCleanup(
		ctx,
		ref,
		inspect,
		replacement,
		at.Add(2*time.Second),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer clearStoppedCleanupFixtureInputs(ordinary)
	observed := commit(recorded.Change)
	observedView, err := queue.ReadWork(ctx, ref.TaskID, ref.WorkID, observed)
	if err != nil {
		t.Fatal(err)
	}
	if eligible, err := queue.HostBackingRecoveryUpgradeWindow(ctx, replacement, observed, qualify); err != nil ||
		!eligible {
		t.Fatalf("committed recovery-only adoption did not qualify the original retained slot: %v", err)
	}
	if err := ledger.ConfirmGrantReplay(ctx, ordinary.Change.Conditions); err == nil {
		t.Fatal("ordinary stopped grant kept its absence scope after physical adoption was recorded")
	}
	if _, err := ledger.PrepareInterruptedPostgresStoppedCleanup(ctx, ref, observed, replacement, at.Add(3*time.Second)); err == nil {
		t.Fatal("ordinary stopped route bypassed reported physical adoption")
	}
	if view, err := ledger.Read(ctx, ref, observed); err != nil || len(view.Cutover.Receipts) != 0 ||
		view.Cutover.Pending == nil || view.Cutover.Pending.Step != change.VerifyCandidate {
		t.Fatalf("recovered physical observation wrote a forward cutover receipt: %+v, %v", view.Cutover, err)
	}
	if _, err := ledger.PrepareInstanceGrant(ctx, ref, observed, 2, at.Add(3*time.Second)); err == nil {
		t.Fatal("a recovery-only candidate observation granted predecessor fencing")
	}
	replay, err := ledger.PrepareInterruptedPostgresAdoptedObservation(
		ctx,
		ref,
		observed,
		replacement,
		observation,
		at.Add(3*time.Second),
	)
	if err != nil || replay.ReplayRevision != observed || len(replay.Change.Mutations) != 0 {
		t.Fatalf("original observation could not be replayed exactly: %v", err)
	}
	replacement, revision = replace()
	revision = verifyRecoveredAdoptionUpgradeGuards(t, ledger, queue, ref, replacement, revision, observedView, commit)
	cleanup, err := ledger.PrepareInterruptedPostgresAdoptedCleanup(
		ctx,
		ref,
		revision,
		replacement,
		at.Add(4*time.Second),
	)
	if err != nil || cleanup.Observation != observation || cleanup.ObservationRevision != observed ||
		cleanup.ReplayRevision != 0 || len(cleanup.Change.Mutations) != 1 {
		t.Fatalf("third process did not independently obtain exact retirement authority: %v", err)
	}
	defer clearStoppedCleanupFixtureInputs(cleanup.PreparedPostgresStoppedCleanup)
	cleaned := commit(cleanup.Change)
	_, digest, err := executionplan.BackingInstanceRestoreStagingIdentity(
		ref.TaskID,
		ref.AttemptID,
		cleanup.Plan.RecoveryPoint,
	)
	if err != nil {
		t.Fatal(err)
	}
	dormant := observation.Dormant
	readback := executionplan.InterruptedAdoptedPostgresReadback{
		InterruptedPostgresCandidateReadback: executionplan.InterruptedPostgresCandidateReadback{
			ForwardAttemptID: ref.AttemptID, RecoveryPointID: cleanup.Plan.RecoveryPoint, CandidateGrantRevision: cleanup.CandidateGrantRevision,
			CleanupGrantRevision: cleaned, RetainedContainerID: cleanup.Launch.GetContainerId(),
			CandidateStageVolume: launch.GetStageVolumeName(), ObservedAt: at.Add(6 * time.Second),
		},
		Adopted: executionplan.DormantPostgresRetirementReadback{
			ForwardAttemptID: ref.AttemptID,
			VerifiedRevision: observed,
			CleanupRevision:  cleaned,
			ContainerID:      dormant.ContainerID,
			VolumeID:         dormant.DataVolumeID,
			DockerName:       dormant.DataDockerName,
			Device:           dormant.DataDevice,
			Inode:            dormant.DataInode,
			ObservedAt:       at.Add(5 * time.Second),
		},
	}
	copy(readback.SourceRecoveryKey[:], digest)
	foreign := readback
	foreign.Adopted.VerifiedRevision++
	if _, err := ledger.PrepareInterruptedPostgresAdoptedResult(ctx, ref, cleaned, replacement, foreign, at.Add(7*time.Second)); err == nil {
		t.Fatal("cleanup result using another adoption observation was accepted")
	}
	outcome, err := ledger.PrepareInterruptedPostgresAdoptedResult(
		ctx,
		ref,
		cleaned,
		replacement,
		readback,
		at.Add(7*time.Second),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer keyvalue.ClearMutationValues(outcome.Change.Mutations)
	settled := commit(outcome.Change)
	terminalView, err := queue.ReadWork(ctx, ref.TaskID, ref.WorkID, settled)
	if err != nil {
		t.Fatal(err)
	}
	if eligible, err := qualify(ctx, terminalView, cleanup.Forward, replacement); err != nil || eligible {
		t.Fatalf("terminal child requalified as an interrupted retained restore: %v", err)
	}
	ack, err := ledger.PrepareInterruptedPostgresAdoptedResult(
		ctx,
		ref,
		settled,
		replacement,
		readback,
		at.Add(8*time.Second),
	)
	if err != nil || ack.ReplayRevision != settled || len(ack.Change.Mutations) != 0 {
		t.Fatalf("lost response could not replay exact recovered adoption retirement: %v", err)
	}
	finished, err := queue.ReadFinishedWork(ctx, ref.TaskID)
	if err != nil {
		t.Fatal(err)
	}
	authority, err := ledger.PrepareInstanceTaskFinish(ctx, finished)
	if err != nil {
		t.Fatal(err)
	}
	taskFinish, err := queue.PrepareTaskFinish(ctx, finished.Task, at.Add(9*time.Second), at.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	commit(authority, taskFinish)
}

func verifyRecoveredAdoptionUpgradeGuards(
	t *testing.T,
	ledger *changeledger.Repository,
	queue *workqueue.Repository,
	ref changeledger.AttemptRef,
	replacement workexecution.Identity,
	revision int64,
	view workqueue.View,
	commit func(...workqueue.Change) int64,
) int64 {
	t.Helper()
	ctx := t.Context()
	window := func(revision int64) (bool, error) {
		return queue.HostBackingRecoveryUpgradeWindow(
			ctx,
			replacement,
			revision,
			ledger.QualifyInterruptedPostgresCandidateForAgentUpdate,
		)
	}
	expectReady := func(revision int64) {
		t.Helper()
		if eligible, err := window(revision); err != nil || !eligible {
			t.Fatalf("exact retained adoption could not be handed to the next Agent: %v", err)
		}
	}
	expectReady(revision)
	serviceClaim, _, err := queue.ReadServiceClaim(ctx, view.Item.Item.TargetID, revision)
	if err != nil || serviceClaim.Owner == nil || serviceClaim.Revision <= 0 {
		t.Fatalf("interrupted restore lost its service claim before testing: %v", err)
	}
	claim := workqueue.ClaimKey(serviceClaim.Claim)
	lost := commit(workqueue.Change{Conditions: []keyvalue.Condition{{Key: claim, ModRevision: serviceClaim.Revision}},
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationDelete, Key: claim}}})
	if eligible, err := window(lost); eligible || err == nil {
		t.Fatal("adopted recovery qualified without its retained resource claim")
	}
	owner, err := recordcodec.Encode(
		"execution_claim",
		workqueue.ClaimOwner{TaskID: ref.TaskID, WorkItemID: ref.WorkID},
	)
	if err != nil {
		t.Fatal(err)
	}
	restored := commit(workqueue.Change{Conditions: []keyvalue.Condition{{Key: claim}},
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: claim, Value: owner}}})
	expectReady(restored)
	result := changeledger.StateKey(ref.WorkID) + "/interrupted-postgres-cleanup/" + ref.AttemptID + "/result"
	withTerminal := commit(workqueue.Change{Conditions: []keyvalue.Condition{{Key: result}},
		Mutations: []keyvalue.Mutation{
			{Type: keyvalue.MutationPut, Key: result, Value: []byte("competing terminal child")},
		}})
	if eligible, err := window(withTerminal); err != nil || eligible {
		t.Fatalf("terminal result was ignored for a retained-looking slot: %v", err)
	}
	revision = commit(workqueue.Change{Conditions: []keyvalue.Condition{{Key: result, ModRevision: withTerminal}},
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationDelete, Key: result}}})
	expectReady(revision)
	return revision
}
