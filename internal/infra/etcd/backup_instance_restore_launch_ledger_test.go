package etcd

import (
	"crypto/sha256"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	changeledger "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func verifyBackingInstanceLaunchLedger(t *testing.T, store *memoryHierarchyStore, queue *workqueue.Repository,
	plan change.Plan, item workexecution.Item, at time.Time, terminalStore *memoryHierarchyStore, interrupt string,
) {
	t.Helper()
	ctx := t.Context()
	commit := func(change ...workqueue.Change) int64 {
		t.Helper()
		if distinctPostgresRestoreFixture(interrupt) {
			measurePostgresRestoreFixtureChange(t, queue, change...)
		}
		if capacityPostgresRestoreFixture(interrupt) {
			measurePostgresRestoreCapacityChange(t, "native transition", queue, change...)
		}
		result, err := queue.Commit(ctx, change...)
		if err != nil || !result.Succeeded {
			t.Fatalf("commit Backing restore transition = %#v, %v", result, err)
		}
		return result.Revision
	}
	requested := workqueue.ExecutorRecord{
		Identity: workexecution.Identity{Executor: workexecution.Agent, HostID: item.Placement.HostID,
			AgentID: ids.New(ids.KindAgent)},
		ProcessGeneration:            [16]byte{1},
		Capacity:                     1,
		MaxConcurrentTasks:           1,
		MaxParallelOperationsPerTask: 1,
		Operations:                   []workexecution.Operation{workexecution.BackingChange},
	}
	registration, executor, err := workqueue.PrepareRegistration(workqueue.ExecutorSnapshot{}, requested)
	if err != nil {
		t.Fatal(err)
	}
	executorRevision := commit(registration)
	ready, err := workqueue.PrepareAvailability(
		workqueue.ExecutorSnapshot{Record: executor, Revision: executorRevision},
		executor.Identity,
		true,
		1,
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	commit(ready)
	ledgerStore := workqueue.Store(store)
	if distinctPostgresRestoreFixture(interrupt) || capacityPostgresRestoreFixture(interrupt) {
		ledgerStore = testPostgresRestorePromotionStore{store}
	}
	ledger, err := changeledger.NewRepository(ledgerStore)
	if err != nil {
		t.Fatal(err)
	}
	if interrupt == rotateRestoreConsumer || interrupt == publishRestoreConsumer ||
		interrupt == reprobeRestoreConsumer ||
		distinctPostgresRestoreFixture(interrupt) ||
		capacityPostgresRestoreFixture(interrupt) {
		verifyConnectedRestoreAdmissionNeedsCapability(t, queue, ledger, item, executor.Identity, at, commit)
	}
	entries, err := queue.ScanReady(ctx, item.Placement, "")
	if err != nil || len(entries.Entries) != 1 {
		t.Fatalf("restore work was not ready for assignment: %v", err)
	}
	candidate, err := queue.ReadCandidate(ctx, entries.Entries[0], executor.Identity, at, nil)
	if err != nil || candidate.Wait != nil {
		t.Fatalf("restore assignment could not claim its reservation: %#v, %v", candidate.Wait, err)
	}
	assignment := candidate.Assignment
	assignment.AttemptID, assignment.At, assignment.Deadline = ids.New(ids.KindAttempt), at, item.Deadline
	assign, attempt, err := workqueue.PrepareAssignment(assignment)
	if err != nil {
		t.Fatal(err)
	}
	guarded, err := ledger.ReadUnassignedAuthority(ctx, workqueue.View{
		Task: assignment.Task, Item: assignment.Item, ReadRevision: assignment.ReadRevision,
	}, true)
	if err != nil {
		t.Fatalf("read native unassigned restore authority: %v", err)
	}
	if capacityPostgresRestoreFixture(interrupt) {
		measurePostgresRestoreCapacityAssignment(t, queue, assign, guarded)
	}
	firstGrant := changeledger.GrantKey(item.ID, 1)
	foreign := commit(workqueue.Change{Conditions: []keyvalue.Condition{{Key: firstGrant}},
		Mutations: []keyvalue.Mutation{
			{Type: keyvalue.MutationPut, Key: firstGrant, Value: []byte("competing effect authority")},
		}})
	assignCommit := func() (keyvalue.TransactionResult, error) {
		if capacityPostgresRestoreFixture(interrupt) {
			_, result, err := ledger.AssignInstanceRestore(ctx, assignment)
			return result, err
		}
		return queue.Commit(ctx, assign, guarded)
	}
	if result, err := assignCommit(); err != nil || result.Succeeded {
		t.Fatalf("assignment ignored a first-grant CAS collision: %#v, %v", result, err)
	}
	commit(workqueue.Change{Conditions: []keyvalue.Condition{{Key: firstGrant, ModRevision: foreign}},
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationDelete, Key: firstGrant}}})
	assigned, err := assignCommit()
	if err != nil || !assigned.Succeeded {
		t.Fatalf("commit instance restore assignment = %#v, %v", assigned, err)
	}
	assignedRevision := assigned.Revision
	ref := changeledger.AttemptRef{
		TaskID:    item.TaskID,
		WorkID:    item.ID,
		AttemptID: attempt.ID,
		Executor:  executor.Identity,
	}
	guards, err := ledger.PrepareInstanceStart(ctx, ref, assignedRevision)
	if err != nil {
		t.Fatal(err)
	}
	resume, err := queue.ReadResumeAt(ctx, ref.TaskID, ref.WorkID, ref.AttemptID, ref.Executor, assignedRevision)
	if err != nil {
		t.Fatal(err)
	}
	executorSnapshot, err := queue.ReadExecutor(ctx, item.Placement)
	if err != nil {
		t.Fatal(err)
	}
	start, err := workqueue.PrepareStart(
		resume.Work.Task,
		resume.Work.Item,
		resume.Attempt,
		executorSnapshot,
		at.Add(time.Second),
	)
	if err != nil {
		t.Fatal(err)
	}
	var startedRevision int64
	if distinctPostgresRestoreFixture(interrupt) || capacityPostgresRestoreFixture(interrupt) {
		preview, err := queue.PreviewForwardConditions(ctx, resume.Work.Task.Task, resume.Work.ReadRevision)
		if err != nil {
			t.Fatal(err)
		}
		startedRevision = commit(guards, start, workqueue.Change{Conditions: preview})
	} else {
		startedRevision = commit(guards, start)
	}
	grant, err := ledger.PrepareInstanceGrant(ctx, ref, startedRevision, 1, at.Add(2*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	grantRevision := commit(grant.Change)
	wire, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		t.Fatal(err)
	}
	request := &agentpb.BackingChangeLaunchRequest{Attempt: wire, EffectSequence: 1, GrantRevision: grantRevision,
		Action: &agentpb.BackingChangeLaunchRequest_Lookup{Lookup: true}}
	missingDormant, err := ledger.PrepareDormantPostgresCandidate(
		ctx,
		ref,
		grantRevision,
		request,
		nil,
		at.Add(3*time.Second),
	)
	if err != nil || missingDormant.Observation != nil || missingDormant.ReplayRevision != 0 ||
		len(missingDormant.Change.Mutations) != 0 {
		t.Fatalf(
			"the Agent's first dormant lookup should acknowledge absence without a launch: %#v, %v",
			missingDormant,
			err,
		)
	}
	if err := ledger.ConfirmGrantReplay(ctx, missingDormant.Change.Conditions); err != nil {
		t.Fatalf("the first dormant lookup was not authorized by the committed grant: %v", err)
	}
	changedGrant := proto.CloneOf(request)
	changedGrant.GrantRevision++
	if _, err := ledger.PrepareDormantPostgresCandidate(ctx, ref, grantRevision, changedGrant, nil, at.Add(3*time.Second)); err == nil {
		t.Fatal("an absent dormant runtime was acknowledged under a different grant")
	}
	if _, err := ledger.PrepareDormantPostgresCandidate(ctx, ref, grantRevision, request,
		&executionplan.DormantBackingCandidate{}, at.Add(3*time.Second)); err == nil {
		t.Fatal("an attempted dormant record did not require a durable launch")
	}
	missing, err := ledger.PrepareCandidateLaunch(ctx, ref, grantRevision, request, at.Add(3*time.Second))
	if err != nil || missing.Launch != nil || len(missing.Change.Mutations) != 0 {
		t.Fatalf("initial lookup should prove no launch: %#v, %v", missing, err)
	}
	launch := &agentpb.BackingChangeCandidateLaunch{ContainerId: strings.Repeat("a", 64),
		Engine: &agentpb.BackingChangeCandidateLaunch_Postgres{Postgres: &agentpb.BackingChangePostgresLaunch{
			StageVolumeName: "gp-pg-instance-" + strings.ToLower(
				attempt.ID,
			), PayloadDevice: 5, PayloadInode: 20, DataInode: 21,
		}}}
	if strings.HasPrefix(interrupt, "before-launch") {
		verifyPostgresInterruptedCandidateCleanup(
			t,
			ledger,
			queue,
			ref,
			executor,
			grantRevision,
			0,
			nil,
			at.Add(3*time.Second),
			commit,
			strings.HasSuffix(interrupt, "-settle"),
		)
		return
	}
	request.Action = &agentpb.BackingChangeLaunchRequest_Record{Record: launch}
	record, err := ledger.PrepareCandidateLaunch(ctx, ref, grantRevision, request, at.Add(3*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	launchRevision := commit(record.Change)
	if err := ledger.ConfirmGrantReplay(ctx, missing.Change.Conditions); err == nil {
		t.Fatal("pre-commit absence remained authoritative after launch publication")
	}
	retained, err := ledger.PrepareCandidateLaunch(ctx, ref, launchRevision, request, at.Add(4*time.Second))
	if err != nil || retained.LaunchRevision != launchRevision || len(retained.Change.Mutations) != 0 {
		t.Fatalf("same launch changed or failed to resolve its original revision: %#v, %v", retained, err)
	}
	if strings.HasPrefix(interrupt, "after-launch") {
		verifyPostgresInterruptedCandidateCleanup(
			t,
			ledger,
			queue,
			ref,
			executor,
			grantRevision,
			launchRevision,
			launch,
			at.Add(4*time.Second),
			commit,
			strings.HasSuffix(interrupt, "-settle"),
		)
		return
	}
	verifyPostgresRecoveryCheckpoint(
		t,
		queue,
		ledger,
		ref,
		plan,
		grant,
		request,
		launchRevision,
		at,
		commit,
		terminalStore,
		interrupt,
	)
	launch.GetPostgres().DataInode++
	if _, err := ledger.PrepareCandidateLaunch(ctx, ref, launchRevision, request, at.Add(4*time.Second)); err == nil {
		t.Fatal("a replacement data inode overwrote the acknowledged launch")
	}
}

func verifyPostgresRecoveryCheckpoint(
	t *testing.T,
	queue *workqueue.Repository,
	ledger *changeledger.Repository,
	ref changeledger.AttemptRef,
	plan change.Plan,
	grant changeledger.PreparedInstanceGrant,
	request *agentpb.BackingChangeLaunchRequest,
	launchRevision int64,
	at time.Time,
	commit func(...workqueue.Change) int64,
	terminalStore *memoryHierarchyStore,
	interrupt string,
) {
	t.Helper()
	artifact, err := executionplan.OpenBackupInstanceRestoreArtifact(grant.Inputs.Artifact, *plan.RestoreArtifact)
	if err != nil {
		t.Fatal(err)
	}
	runtime, err := executionplan.OpenBackingInstanceRuntime(grant.Inputs.Runtime, plan)
	if err != nil {
		t.Fatal(err)
	}
	launch := request.GetRecord()
	lookup := &agentpb.BackingChangeLaunchRequest{Attempt: request.GetAttempt(), EffectSequence: 1,
		GrantRevision: request.GetGrantRevision(), Action: &agentpb.BackingChangeLaunchRequest_Lookup{Lookup: true}}
	observation := executionplan.PostgresRecoveryObservation{ContainerID: launch.GetContainerId(),
		StartedAt: at.Add(3 * time.Second).
			UTC(),
		ServerVersion: "16.13", PayloadDevice: launch.GetPostgres().GetPayloadDevice(),
		PayloadInode: launch.GetPostgres().GetPayloadInode(), DataInode: launch.GetPostgres().GetDataInode()}
	copy(observation.CatalogSHA256[:], artifact.GetArchive().GetCatalogInventorySha256())
	copy(observation.ImageID[:], runtime.GetLocalImageIdSha256())
	ctx := t.Context()
	clock := at.Add(5 * time.Second)
	missing, err := ledger.PreparePostgresRecovery(ctx, ref, launchRevision, lookup, nil, clock)
	if err != nil || missing.Observation != nil || len(missing.Change.Mutations) != 0 {
		t.Fatalf("initial checkpoint should be absent: %#v, %v", missing, err)
	}
	if _, err := ledger.PreparePostgresShutdown(ctx, ref, launchRevision, lookup, nil, clock); err == nil {
		t.Fatal("shutdown checkpoint had authority before recovery was recorded")
	}
	foreign := observation
	foreign.CatalogSHA256[0] ^= 0xff
	if _, err := ledger.PreparePostgresRecovery(ctx, ref, launchRevision, lookup, &foreign, clock); err == nil {
		t.Fatal("foreign recovery catalog entered the ledger")
	}
	prepared, err := ledger.PreparePostgresRecovery(ctx, ref, launchRevision, lookup, &observation, clock)
	if err != nil || len(prepared.Change.Mutations) != 1 {
		t.Fatalf("prepare postgres recovery: %#v, %v", prepared, err)
	}
	checkpointRevision := commit(prepared.Change)
	if err := ledger.ConfirmGrantReplay(ctx, missing.Change.Conditions); err == nil {
		t.Fatal("checkpoint absence remained authoritative after publication")
	}
	retained, err := ledger.PreparePostgresRecovery(ctx, ref, checkpointRevision, lookup, nil, clock)
	if err != nil || retained.ReplayRevision != checkpointRevision || retained.Observation == nil ||
		*retained.Observation != observation {
		t.Fatalf("lost ACK did not recover original postgres evidence: %#v, %v", retained, err)
	}
	accessRevision := verifyPostgresAccessCheckpoint(
		t,
		ledger,
		ref,
		lookup,
		plan,
		observation,
		checkpointRevision,
		clock,
		commit,
	)
	verifyPostgresShutdownCheckpoint(
		t,
		queue,
		ledger,
		ref,
		lookup,
		plan,
		runtime,
		observation,
		accessRevision,
		clock,
		commit,
		terminalStore,
		interrupt,
		grant.Inputs.Access,
	)
	observation.StartedAt = observation.StartedAt.Add(time.Second)
	if _, err := ledger.PreparePostgresRecovery(ctx, ref, checkpointRevision, lookup, &observation, clock); err == nil {
		t.Fatal("changed runtime incarnation overwrote postgres recovery")
	}
}

func verifyPostgresShutdownCheckpoint(
	t *testing.T,
	queue *workqueue.Repository,
	ledger *changeledger.Repository,
	ref changeledger.AttemptRef,
	lookup *agentpb.BackingChangeLaunchRequest,
	plan change.Plan,
	runtime *agentpb.BackingInstanceRuntime,
	recovery executionplan.PostgresRecoveryObservation,
	checkpointRevision int64,
	clock time.Time,
	commit func(...workqueue.Change) int64,
	terminalStore *memoryHierarchyStore,
	interrupt string,
	consumers []backupplanning.InstanceRestoreConsumer,
) {
	t.Helper()
	ctx := t.Context()
	shutdown := executionplan.PostgresShutdownObservation{
		ContainerID:   recovery.ContainerID,
		StartedAt:     recovery.StartedAt,
		FinishedAt:    clock.UTC(),
		ControlSHA256: sha256.Sum256([]byte("clean PostgreSQL control file")),
	}
	changed := shutdown
	changed.StartedAt = changed.StartedAt.Add(time.Second)
	if _, err := ledger.PreparePostgresShutdown(ctx, ref, checkpointRevision, lookup, &changed, clock); err == nil {
		t.Fatal("shutdown of a restarted container was accepted under the original recovery observation")
	}
	missing, err := ledger.PreparePostgresShutdown(ctx, ref, checkpointRevision, lookup, nil, clock)
	if err != nil || missing.Observation != nil || len(missing.Change.Mutations) != 0 {
		t.Fatalf("initial shutdown checkpoint should be absent: %#v, %v", missing, err)
	}
	prepared, err := ledger.PreparePostgresShutdown(ctx, ref, checkpointRevision, lookup, &shutdown, clock)
	if err != nil || len(prepared.Change.Mutations) != 1 {
		t.Fatalf("prepare postgres shutdown: %#v, %v", prepared, err)
	}
	shutdownRevision := commit(prepared.Change)
	if err := ledger.ConfirmGrantReplay(ctx, missing.Change.Conditions); err == nil {
		t.Fatal("shutdown absence remained authoritative after publication")
	}
	retained, err := ledger.PreparePostgresShutdown(ctx, ref, shutdownRevision, lookup, nil, clock)
	if err != nil || retained.ReplayRevision != shutdownRevision || retained.Observation == nil ||
		*retained.Observation != shutdown {
		t.Fatalf("lost shutdown ACK did not recover original evidence: %#v, %v", retained, err)
	}
	if interrupt == "after-unreported-adoption" {
		verifyPostgresInterruptedUnreportedAdoption(
			t,
			ledger,
			queue,
			ref,
			shutdownRevision,
			clock.Add(time.Second),
			commit,
		)
		return
	}
	if interrupt == "after-shutdown" {
		verifyPostgresInterruptedStoppedCleanup(
			t,
			ledger,
			queue,
			ref,
			shutdown,
			lookup.GetGrantRevision(),
			shutdownRevision,
			clock.Add(time.Second),
			commit,
		)
		return
	}
	shutdown.ControlSHA256[0] ^= 0xff
	if _, err := ledger.PreparePostgresShutdown(ctx, ref, shutdownRevision, lookup, &shutdown, clock); err == nil {
		t.Fatal("changed control data overwrote postgres shutdown")
	}
	verifyDormantPostgresCheckpoint(
		t,
		queue,
		ledger,
		ref,
		lookup,
		plan,
		runtime,
		recovery,
		shutdownRevision,
		clock,
		commit,
		terminalStore,
		interrupt,
		consumers,
	)
}

func verifyDormantPostgresCheckpoint(
	t *testing.T,
	queue *workqueue.Repository,
	ledger *changeledger.Repository,
	ref changeledger.AttemptRef,
	lookup *agentpb.BackingChangeLaunchRequest,
	plan change.Plan,
	runtime *agentpb.BackingInstanceRuntime,
	recovery executionplan.PostgresRecoveryObservation,
	shutdownRevision int64,
	clock time.Time,
	commit func(...workqueue.Change) int64,
	terminalStore *memoryHierarchyStore,
	interrupt string,
	consumers []backupplanning.InstanceRestoreConsumer,
) {
	t.Helper()
	ctx := t.Context()
	candidate := executionplan.DormantBackingCandidate{
		Input:      plan.CandidateInput,
		ArtifactID: runtime.GetCompose().GetArtifactId(),
		ContainerID: strings.Repeat(
			"f",
			64,
		),
		LocalImageID: "sha256:" + fmt.Sprintf("%x", runtime.GetLocalImageIdSha256()),
		ConfigSHA256: sha256.Sum256([]byte("resolved verified config")),
		DataVolumeID: plan.CandidateVolume,
		DataDockerName: "gp_vol_" + strings.ToLower(
			plan.CandidateVolume,
		),
		DataDevice: recovery.PayloadDevice,
		DataInode:  recovery.DataInode,
	}
	missing, err := ledger.PrepareDormantPostgresCandidate(ctx, ref, shutdownRevision, lookup, nil, clock)
	if err != nil || missing.Observation != nil || missing.ReplayRevision != 0 || len(missing.Change.Mutations) != 0 {
		t.Fatalf("dormant lookup after shutdown should acknowledge absence: %#v, %v", missing, err)
	}
	wrong := candidate
	wrong.ContainerID = recovery.ContainerID
	if _, err := ledger.PrepareDormantPostgresCandidate(ctx, ref, shutdownRevision, lookup, &wrong, clock); err == nil {
		t.Fatal("private cluster was accepted as the reviewed dormant container")
	}
	wrong = candidate
	wrong.DataInode++
	if _, err := ledger.PrepareDormantPostgresCandidate(ctx, ref, shutdownRevision, lookup, &wrong, clock); err == nil {
		t.Fatal("dormant candidate on a different inode was accepted")
	}
	prepared, err := ledger.PrepareDormantPostgresCandidate(ctx, ref, shutdownRevision, lookup, &candidate, clock)
	if err != nil || len(prepared.Change.Mutations) != 1 {
		t.Fatalf("prepare dormant postgres: %#v, %v", prepared, err)
	}
	last := commit(prepared.Change)
	if err := ledger.ConfirmGrantReplay(ctx, missing.Change.Conditions); err == nil {
		t.Fatal("dormant absence remained authoritative after candidate publication")
	}
	if _, observed, err := ledger.ReadInstanceAssignmentInputs(ctx, ref, last); err != nil || observed != nil {
		t.Fatalf(
			"dormant preparation without committed VerifyCandidate escaped into assignment: %#v, %v",
			observed,
			err,
		)
	}
	retained, err := ledger.PrepareDormantPostgresCandidate(ctx, ref, last, lookup, nil, clock)
	if err != nil || retained.ReplayRevision != last || retained.Observation == nil ||
		*retained.Observation != candidate {
		t.Fatalf("lost dormant ACK did not recover original evidence: %#v, %v", retained, err)
	}
	if _, err := ledger.PrepareInstanceGrant(ctx, ref, last, 2, clock); err == nil {
		t.Fatal("final runtime observation alone granted a predecessor mutation")
	}
	if _, err := ledger.PrepareVerifiedPostgresCandidate(ctx, ref, last, lookup, wrong, clock); err == nil {
		t.Fatal("foreign candidate confirmation authorized the predecessor fence")
	}
	verified, err := ledger.PrepareVerifiedPostgresCandidate(ctx, ref, last, lookup, candidate, clock)
	if err != nil || len(verified.Change.Mutations) == 0 {
		t.Fatalf("verified postgres receipt did not bind the recorded candidate: %#v, %v", verified, err)
	}
	verifiedRevision := commit(verified.Change)
	if _, observed, err := ledger.ReadInstanceAssignmentInputs(ctx, ref, verifiedRevision); err != nil ||
		observed == nil ||
		*observed != candidate {
		t.Fatalf("assignment between effects lost freshly committed verification: %#v, %v", observed, err)
	}
	if interrupt == "after-verify" {
		verifyPostgresInterruptedDormantCleanup(
			t,
			ledger,
			queue,
			ref,
			candidate,
			lookup.GetGrantRevision(),
			verifiedRevision,
			plan.PriorRuntime != nil,
			clock.Add(time.Second),
			commit,
		)
		return
	}
	fence, err := ledger.PrepareInstanceGrant(ctx, ref, verifiedRevision, 2, clock.Add(time.Second))
	if err != nil || fence.Effect.Step != change.FenceOriginal {
		t.Fatalf("predecessor fence was unavailable after verified checkpoint: %#v, %v", fence, err)
	}
	verifyPostgresPreFenceAccess(t, ledger, ref, last, verifiedRevision, fence.PreparedGrant, clock.Add(time.Second))
	if interrupt == rotateRestoreConsumer {
		verifyPostgresRotationInvalidatesFence(t, queue, ledger, ref, consumers, clock.Add(time.Second), commit)
		return
	}
	fenceRevision := commit(fence.Change)
	committedFence, err := ledger.PrepareInstanceGrant(ctx, ref, fenceRevision, 2, clock.Add(time.Second))
	if err != nil || committedFence.ReplayRevision != fenceRevision {
		t.Fatalf("exact predecessor fence grant could not replay: %v", err)
	}
	verifyPostgresPreFenceAccess(
		t,
		ledger,
		ref,
		last,
		fenceRevision,
		committedFence.PreparedGrant,
		clock.Add(time.Second),
	)
	if _, observed, err := ledger.ReadInstanceAssignmentInputs(ctx, ref, fenceRevision); err != nil ||
		observed == nil ||
		*observed != candidate {
		t.Fatalf("assignment with pending fence lost verified dormant runtime: %#v, %v", observed, err)
	}
	if terminalStore != nil {
		if plan.PriorRuntime != nil {
			verifyPostgresFenceActions(
				t,
				queue,
				ledger,
				ref,
				fence,
				fenceRevision,
				candidate,
				clock.Add(2*time.Second),
				commit,
				false,
				postgresRestoreTerminalFixture{
					store:         terminalStore,
					checkRollback: interrupt == measureDistinctPostgresRollbackConsumers,
				},
			)
			return
		}
		verifyPostgresAbsentPrimaryAndPublish(
			t,
			terminalStore,
			queue,
			ledger,
			ref,
			fence,
			fenceRevision,
			candidate,
			clock.Add(2*time.Second),
			commit,
			interrupt == reprobeRestoreConsumer,
		)
		return
	}
	verifyPostgresFenceActions(
		t,
		queue,
		ledger,
		ref,
		fence,
		fenceRevision,
		candidate,
		clock.Add(2*time.Second),
		commit,
		interrupt == "after-consumed-start",
	)
	if interrupt == "after-consumed-start" {
		return
	}
	replay, err := ledger.PrepareVerifiedPostgresCandidate(
		ctx,
		ref,
		fenceRevision,
		lookup,
		candidate,
		clock.Add(2*time.Second),
	)
	if err != nil || replay.ReplayRevision != verifiedRevision || len(replay.Change.Mutations) != 0 {
		t.Fatalf("verification replay changed original receipt: %#v, %v", replay, err)
	}
	resumed, err := ledger.PrepareDormantPostgresCandidate(
		ctx,
		ref,
		fenceRevision,
		lookup,
		nil,
		clock.Add(2*time.Second),
	)
	if err != nil || resumed.ReplayRevision != last || resumed.Observation == nil || *resumed.Observation != candidate {
		t.Fatalf("dormant observation could not be read after verification advanced: %#v, %v", resumed, err)
	}
}

func verifyPostgresPreFenceAccess(t *testing.T, repository *changeledger.Repository, ref changeledger.AttemptRef,
	beforeReceipt, revision int64, grant changeledger.PreparedGrant, at time.Time,
) {
	t.Helper()
	ctx := t.Context()
	if _, err := repository.RequireVerifiedPostgresPreFenceAccess(ctx, ref, beforeReceipt, grant, at); err == nil {
		t.Fatal("private candidate state without a committed VerifyCandidate receipt authorized fencing")
	}
	wrong := grant
	wrong.Effect.After.ID = ids.New(ids.KindPlan)
	if _, err := repository.RequireVerifiedPostgresPreFenceAccess(ctx, ref, revision, wrong, at); err == nil {
		t.Fatal("another fence prerequisite reused the private access claim")
	}
	guards, err := repository.RequireVerifiedPostgresPreFenceAccess(ctx, ref, revision, grant, at)
	if err != nil || repository.ConfirmGrantReplay(ctx, guards) != nil {
		t.Fatalf("exact current pre-fence access and native checkpoint could not be joined: %v", err)
	}
	if !slices.ContainsFunc(guards, func(guard keyvalue.Condition) bool {
		return guard.Key == changeledger.ReceiptKey(ref.WorkID, 1) && guard.ModRevision > beforeReceipt
	}) {
		t.Fatal("predecessor fence proof did not retain the VerifyCandidate receipt guard")
	}
}
