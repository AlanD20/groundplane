package etcd

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backupsecret"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	changeledger "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupsources"
	"github.com/AlanD20/groundplane/internal/infra/etcd/connectors"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hostbindings"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestInstanceRestoreSelectionWithoutPrimaryPinsPointAndCredentials(t *testing.T) {
	testInstanceRestoreSelectionAndWork(t, false, false, "")
}

func TestDirectPostgresRestorePublishesServingAndDesiredAtomically(t *testing.T) {
	testInstanceRestoreSelectionAndWork(t, true, false, "")
}

func TestDirectRestoreUnassignedCancellationReleasesOnlyProvenUnstartedLocks(t *testing.T) {
	testInstanceRestoreSelectionAndWork(t, false, true, "")
}

func TestInterruptedPostgresCandidateCleanupGrant(t *testing.T) {
	for _, stage := range []string{"before-launch", "after-launch", "before-launch-settle", "after-launch-settle"} {
		t.Run(stage, func(t *testing.T) {
			testInstanceRestoreSelectionAndWork(t, false, false, stage)
		})
	}
}

func TestInterruptedPostgresDormantCleanupGrant(t *testing.T) {
	t.Run("present predecessor", func(t *testing.T) {
		testInstanceRestoreSelectionAndWork(t, false, false, "after-verify")
	})
	t.Run("missing predecessor", func(t *testing.T) {
		testInstanceRestoreSelectionAndWork(t, true, false, "after-verify")
	})
}

func TestInterruptedPostgresStoppedCleanupGrant(t *testing.T) {
	testInstanceRestoreSelectionAndWork(t, false, false, "after-shutdown")
}

func TestInterruptedPostgresAdoptionRecoveredWithoutForwardReceipt(t *testing.T) {
	testInstanceRestoreSelectionAndWork(t, false, false, "after-unreported-adoption")
}

func TestInterruptedPostgresOriginalRecoveryAfterConsumedStart(t *testing.T) {
	testInstanceRestoreSelectionAndWork(t, false, false, "after-consumed-start")
}

func testInstanceRestoreSelectionAndWork(t *testing.T, finish, cancel bool, interrupt string) {
	t.Helper()
	ctx := t.Context()
	store := newMemoryHierarchyStore()
	backing := seedReadyBackingBackupOwner(t, store, 1128, "instance-restore")
	switch interrupt {
	case rotateRestoreConsumer:
		seedPostgresRestoreConsumers(t, store, backing, "consumer", 1)
	case publishRestoreConsumer, reprobeRestoreConsumer:
		seedPostgresRestoreConsumers(t, store, backing, "consumer", 2)
	case measureDistinctPostgresRestoreConsumers, measureDistinctPostgresRollbackConsumers:
		seedPostgresRestoreConsumers(t, store, backing, "shop", 1)
		seedPostgresRestoreConsumers(t, store, backing, "reporting", 1)
	case measureCapacityPostgresRestoreConsumers, measureCapacityDistinctPostgresRestoreConsumers:
		seedPostgresRestoreCapacityConsumers(t, store, backing, interrupt)
	}
	reader := hierarchy.NewReader(store)
	environment, err := reader.GetEnvironment(ctx, backing.EnvironmentID)
	if err != nil {
		t.Fatal(err)
	}
	project, err := reader.GetProject(ctx, backing.ProjectID)
	if err != nil {
		t.Fatal(err)
	}
	repository, err := newConnectorRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 8, 24, 12, 0, 0, 0, time.UTC)
	connector := testConnectorRecord(t, backing.EnvironmentID, at, 1129, "instance-restore")
	credentials, err := connectors.NewEncryptedCredentials(
		connector.Connector.ID,
		[]byte("sealed-connector-credentials"),
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repository.CreateConnector(ctx, environment, project, connector, credentials); err != nil {
		t.Fatal(err)
	}
	source, err := backupsources.PrepareInstanceSource(ctx, store, backing.ProjectID, 0, at)
	if err != nil {
		t.Fatal(err)
	}
	if receipt, err := store.Transact(ctx, source.Conditions, source.Mutations); err != nil || !receipt.Succeeded {
		t.Fatalf("publish instance source = %#v, %v", receipt, err)
	}
	point := testBackingInstanceHistoryPoint(backing, source.Source.ID, newTestBackupRecipient(t), at, 1130)
	point.ConnectorID = connector.Connector.ID
	point.ConnectorBucket = connector.Connector.Bucket
	point.ConnectorPathStyle = connector.Connector.PathStyle
	point.Evidence.StoredSHA256 = strings.Repeat("c", 64)
	point.Object.Target = point.ObjectTarget()
	seedBackupRuntimePointAuthority(t, store, point)
	input := backupplanning.InstanceRestoreSelectionInput{BackingProjectID: backing.ProjectID,
		RecoveryPointID: point.ID, UsesOldIdentity: true}
	planner := backupplanning.NewPlanner(store)
	selected, err := planner.PrepareInstanceRestoreSelection(ctx, input)
	if err != nil {
		t.Fatalf("select instance without primary: %v", err)
	}
	if capacityPostgresRestoreFixture(interrupt) {
		if len(selected.Consumers) != 8 {
			t.Fatalf("selected %d consumers, want eight", len(selected.Consumers))
		}
		t.Logf("selection retained %d comparisons across eight consumer Environments", len(selected.Conditions))
	}
	encoded, reference, err := executionplan.CaptureBackupInstanceRestoreArtifact(
		ids.New(ids.KindPlan),
		selected.Artifact,
	)
	if err != nil {
		t.Fatalf("seal restore artifact: %v", err)
	}
	artifact, err := executionplan.OpenBackupInstanceRestoreArtifact(encoded, reference)
	if err != nil {
		t.Fatalf("open sealed restore artifact: %v", err)
	}
	if selected.Point.Record.ID != point.ID ||
		artifact.GetObject().GetVersionId().GetValue() != point.Object.Discriminator.Value ||
		artifact.GetObject().GetConnector().GetConnectorId() != connector.Connector.ID ||
		artifact.GetExpectedEvidence().GetStoredSizeBytes() != point.Evidence.StoredSizeBytes ||
		artifact.GetEncryption().GetSecretSlotId() != backupsecret.OperatorOldAgeIdentitySlotID ||
		artifact.GetArchive().GetSourceServerVersion() != point.InstanceArchive.SourceServerVersion {
		t.Fatalf("selected mismatching authority: %#v", selected)
	}
	encoded[len(encoded)-1] ^= 1
	if _, err := executionplan.OpenBackupInstanceRestoreArtifact(encoded, reference); err == nil {
		t.Fatal("changed instance archive authority opened against original reference")
	}
	prune := backupruntime.BackupRecoveryPointPruneKey(point.ID)
	probe := []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: "/test/instance-restore-selection", Value: []byte("selected")},
	}
	if receipt, err := store.Transact(ctx, selected.Conditions, probe); err != nil || !receipt.Succeeded {
		t.Fatalf("unmodified restore selection guards = %#v, %v", receipt, err)
	}
	foreign := point
	foreign.ID = ids.NewAt(ids.KindRecoveryPoint, at, 1131)
	foreign.ObjectKey = "production/" + backing.EnvironmentID + "/" + source.Source.ID + "/" + foreign.ID + "/artifact.bin"
	foreign.Object.Target = foreign.ObjectTarget()
	foreign.Instance.BackingProjectID = ids.New(ids.KindProject)
	seedBackupRuntimePointAuthority(t, store, foreign)
	foreignInput := input
	foreignInput.RecoveryPointID = foreign.ID
	if _, err := planner.PrepareInstanceRestoreSelection(ctx, foreignInput); !isKind(
		err,
		errs.KindRecoveryPointNotFound,
	) {
		t.Fatalf("foreign point selection = %v", err)
	}
	if receipt, err := store.Transact(ctx, nil, []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: prune,
		Value: []byte("concurrent prune")}}); err != nil || !receipt.Succeeded {
		t.Fatalf("simulate concurrent prune = %#v, %v", receipt, err)
	}
	if receipt, err := store.Transact(ctx, selected.Conditions, probe); err != nil || receipt.Succeeded {
		t.Fatalf("restore selection ignored concurrently added prune record: %#v, %v", receipt, err)
	}
	if receipt, err := store.Transact(ctx, nil, []keyvalue.Mutation{{Type: keyvalue.MutationDelete, Key: prune}}); err != nil ||
		!receipt.Succeeded {
		t.Fatalf("remove concurrent prune fixture = %#v, %v", receipt, err)
	}
	verifyBackingInstanceRestoreWorkPublication(t, store, selected, reference, at, finish, cancel, interrupt)
}

func verifyBackingInstanceRestoreWorkPublication(
	t *testing.T,
	store *memoryHierarchyStore,
	selected backupplanning.InstanceRestoreSelection,
	artifact workexecution.Input,
	at time.Time,
	finish, cancel bool,
	interrupt string,
) {
	t.Helper()
	ctx := t.Context()
	queue, err := workqueue.NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	enrollment, err := hostbindings.PrepareLocalEnrollment(ctx, store, ids.New(ids.KindAgent))
	if err != nil {
		t.Fatal(err)
	}
	if receipt, err := queue.Commit(ctx, enrollment); err != nil || !receipt.Succeeded {
		t.Fatalf("enroll local test Agent = %#v, %v", receipt, err)
	}
	owner := selected.Owner
	host, err := hostbindings.ReadLocal(ctx, store, 0)
	if err != nil {
		t.Fatal(err)
	}
	absenceBytes, absence, err := executionplan.CaptureBackingInstanceAbsence(
		ids.New(ids.KindPlan),
		environmentpath.DefaultVolumeRoot,
		change.DirectPredecessorAbsence{
			HostID:                    host.Binding.HostID,
			ProjectID:                 owner.ProjectID,
			EnvironmentID:             owner.EnvironmentID,
			ServiceID:                 owner.ServiceID,
			ConsumerNetworkID:         owner.BackingNetworkID,
			AuthorizedVolumeDirectory: owner.Environment.VolumeDir,
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	plan := change.Plan{ID: ids.New(ids.KindPlan), BackingProject: owner.ProjectID, Environment: owner.EnvironmentID,
		Service: owner.ServiceID, Operation: change.RestoreInstance, Mode: change.Direct, Maintenance: true,
		RecoveryPoint: selected.Point.Record.ID, CandidateVolume: ids.New(ids.KindVolume), RestoreArtifact: &artifact, PriorAbsence: &absence}
	plan.Consumers, err = changeledger.InstanceConsumerReference(ids.New(ids.KindPlan), selected.Consumers)
	if err != nil {
		t.Fatal(err)
	}
	candidateRuntime := testInstanceRestoreRuntime(plan)
	if finish {
		preparePostgresTerminalFixture(t, store, candidateRuntime)
	}
	runtime, runtimeRef, err := executionplan.CaptureBackingInstanceRuntime(
		ids.New(ids.KindPlan),
		plan,
		candidateRuntime,
	)
	if err != nil {
		t.Fatal(err)
	}
	plan.CandidateInput = runtimeRef
	approval, err := plan.Reference()
	if err != nil {
		t.Fatal(err)
	}
	intent := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: testBackupDigest}
	task := workexecution.Task{
		ID:     ids.New(ids.KindTask),
		Actor:  workexecution.OperatorActor,
		Action: workexecution.ActionRestore,
		Scope: workexecution.Scope{
			ProjectID:     owner.ProjectID,
			EnvironmentID: owner.EnvironmentID,
		},
		TargetID:       owner.ProjectID,
		TargetName:     "instance-restore",
		AcceptedIntent: &intent,
		CreatedAt:      at,
		UpdatedAt:      at,
		Deadline:       at.Add(time.Hour),
	}
	accepted := publishPostgresAcceptedRecoveryFixture(t, queue, task)
	repository, err := newBackupRuntimeRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	input := BackingInstanceRestoreWorkInput{Accepted: accepted,
		Plan: plan, Approval: approval, Runtime: runtime, PriorAbsence: absenceBytes, UsesOldIdentity: true, PreparedAt: at.Add(time.Minute)}
	prepared, err := repository.PrepareBackingInstanceRestoreWork(ctx, input)
	if err != nil {
		t.Fatalf("prepare approved native restore: %v", err)
	}
	changed := input
	changed.Runtime = bytes.Clone(input.Runtime)
	changed.Runtime[len(changed.Runtime)-1] ^= 1
	if _, err := repository.PrepareBackingInstanceRestoreWork(ctx, changed); err == nil {
		t.Fatal("changed runtime passed accepted restore approval")
	}
	changed = input
	changed.PriorRuntime = []byte("unapproved predecessor")
	if _, err := repository.PrepareBackingInstanceRestoreWork(ctx, changed); err == nil {
		t.Fatal("absent-primary restore accepted an unapproved predecessor")
	}
	changed = input
	changed.PriorAbsence = nil
	if _, err := repository.PrepareBackingInstanceRestoreWork(ctx, changed); err == nil {
		t.Fatal("absent-primary restore accepted a missing absence proof")
	}
	verifyBackingInstanceRestoreDelivery(t, plan, prepared.Item, testInstanceInputsFromPrepared(t, prepared))
	var terminalStore *memoryHierarchyStore
	if finish {
		terminalStore = store
	}
	if !finish || distinctPostgresRestoreFixture(interrupt) || capacityPostgresRestoreFixture(interrupt) {
		var servingStore *memoryHierarchyStore
		if interrupt == "after-consumed-start" || distinctPostgresRestoreFixture(interrupt) ||
			capacityPostgresRestoreFixture(interrupt) {
			servingStore = store
		}
		input, prepared = prepareBackingInstanceWithPredecessor(
			t,
			repository,
			selected,
			prepared.Item.Placement.HostID,
			input,
			servingStore,
		)
	}
	plan = input.Plan
	promote, err := queue.PrepareAcceptedTaskPromotion(
		ctx,
		input.Accepted,
		prepared.Task,
		[]workexecution.Item{prepared.Item},
		nil,
		false,
		input.PreparedAt,
	)
	if err != nil {
		t.Fatal(err)
	}
	var result keyvalue.TransactionResult
	if distinctPostgresRestoreFixture(interrupt) {
		result, err = publishDistinctPostgresRestoreFixture(t, store, queue, input, prepared, promote)
	} else if capacityPostgresRestoreFixture(interrupt) {
		result, err = measurePostgresRestoreCapacityPromotion(t, store, queue, input, prepared, promote)
	} else {
		result, err = queue.Commit(ctx, promote, prepared.Authority)
	}
	if err != nil || !result.Succeeded {
		t.Fatalf("publish approved native restore = %#v, %v", result, err)
	}
	if cancel {
		verifyPostgresNeverAssignedCancellation(t, store, queue, prepared.Item, input.PreparedAt.Add(time.Second))
		return
	}
	read, err := store.GetMany(ctx, keyvalue.GetManyRequest{Keys: []string{
		workqueue.TaskKey(task.ID), workqueue.ItemKey(prepared.Item.ID), changeledger.StateKey(prepared.Item.ID),
		changeledger.InstanceInputsKey(prepared.Item.ID), hierarchy.EnvironmentOperationLockKey(owner.EnvironmentID),
		hierarchy.EnvironmentMutationEpochKey(owner.EnvironmentID),
	}, Revision: result.Revision})
	if err != nil {
		t.Fatal(err)
	}
	for index, value := range read.Values {
		if value == nil || value.ModRevision != result.Revision {
			t.Fatalf("restore graph, immutable input, and lock did not publish atomically at index %d", index)
		}
	}
	var stored changeledger.InstanceInputs
	if err := json.Unmarshal(read.Values[3].Value, &stored); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(stored.PriorRuntime, input.PriorRuntime) {
		t.Fatal("atomic native commit lost the reviewed predecessor")
	}
	verifyBackingInstanceRestoreDelivery(t, plan, prepared.Item, stored)
	verifyBackingInstanceLaunchLedger(
		t,
		store,
		queue,
		plan,
		prepared.Item,
		input.PreparedAt.Add(time.Second),
		terminalStore,
		interrupt,
	)
}

func verifyBackingInstanceRestoreDelivery(
	t *testing.T,
	plan change.Plan,
	item workexecution.Item,
	stored changeledger.InstanceInputs,
) {
	t.Helper()
	before := item.CreatedAt.Add(time.Second)
	identity := workexecution.Identity{Executor: workexecution.Agent, HostID: item.Placement.HostID,
		AgentID: ids.New(ids.KindAgent), Generation: 1}
	attempt := workexecution.Attempt{ID: ids.New(ids.KindAttempt), TaskID: item.TaskID, WorkItemID: item.ID,
		Number: 1, Executor: identity, Direction: workexecution.Forward, Input: *item.Input,
		AssignedAt: item.CreatedAt, StartedAt: &before, Deadline: item.Deadline}
	wire, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		t.Fatal(err)
	}
	planBytes, ref, err := executionplan.CaptureBackingChangePlan(plan)
	if err != nil || ref != attempt.Input {
		t.Fatalf("encode exact Backing restore plan = %v", err)
	}
	cutover, err := plan.NewCutover(attempt.Input)
	if err != nil {
		t.Fatal(err)
	}
	progress, err := executionplan.CaptureBackingChangeProgress(plan, cutover, 0)
	if err != nil {
		t.Fatal(err)
	}
	message := &agentpb.BackingChangeAssignment{Attempt: wire, Plan: planBytes, RestoreArtifact: stored.Artifact,
		RuntimeInput: stored.Runtime, PriorRuntimeInput: stored.PriorRuntime, CutoverProgress: progress, PriorAbsenceInput: stored.PriorAbsence}
	opened, err := executionplan.OpenBackingChangeAssignment(message, identity)
	if err != nil || !workexecution.SameAssignment(opened.Attempt, attempt) ||
		opened.Artifact.GetPointId() != plan.RecoveryPoint {
		t.Fatalf("open exact delivered Backing restore = %v", err)
	}
	if opened.Cutover.Plan != attempt.Input || opened.Cutover.Pending != nil || len(opened.Cutover.Receipts) != 0 ||
		opened.PendingGrantRevision != 0 {
		t.Fatal("initial assignment carried unexpected cutover progress")
	}
	message.PendingGrantRevision = 1
	if _, err := executionplan.OpenBackingChangeAssignment(message, identity); err == nil {
		t.Fatal("initial assignment accepted a revision without a pending grant")
	}
	message.PendingGrantRevision = 0
	substituted := identity
	substituted.Generation++
	if _, err := executionplan.OpenBackingChangeAssignment(message, substituted); err == nil {
		t.Fatal("Backing restore crossed Agent generations")
	}
	if plan.PriorRuntime == nil &&
		(opened.Prior != nil || opened.PriorAbsence == nil || opened.PriorAbsence.HostID != identity.HostID) ||
		plan.PriorRuntime != nil &&
			(opened.PriorAbsence != nil || opened.Prior == nil || opened.Prior.HostID != identity.HostID) {
		t.Fatal("Backing restore delivery did not preserve the reviewed predecessor branch")
	}
	prior := message.PriorRuntimeInput
	message.PriorRuntimeInput = append(bytes.Clone(prior), '!')
	if _, err := executionplan.OpenBackingChangeAssignment(message, identity); err == nil {
		t.Fatal("Backing restore delivery accepted altered predecessor material")
	}
	message.PriorRuntimeInput = prior
	absence := message.PriorAbsenceInput
	message.PriorAbsenceInput = append(bytes.Clone(absence), '!')
	if _, err := executionplan.OpenBackingChangeAssignment(message, identity); err == nil {
		t.Fatal("Backing restore delivery accepted altered absence material or both predecessor branches")
	}
	message.PriorAbsenceInput = absence
	cutover, err = cutover.Begin(plan)
	if err != nil {
		t.Fatal(err)
	}
	grant, err := executionplan.EncodeBackingChangeEffectGrant(attempt, *cutover.Pending, 12, true)
	if err != nil {
		t.Fatal(err)
	}
	if revision, replay, err := executionplan.OpenBackingChangeEffectGrant(grant, attempt, *cutover.Pending); err != nil ||
		!replay ||
		revision != 12 {
		t.Fatalf("replay lost the original grant revision = %d, %t, %v", revision, replay, err)
	}
	wrong := *cutover.Pending
	wrong.Target.VolumeID = ids.New(ids.KindVolume)
	if _, _, err := executionplan.OpenBackingChangeEffectGrant(grant, attempt, wrong); err == nil {
		t.Fatal("grant allowed a substituted candidate volume")
	}
	candidateRuntime, err := executionplan.OpenBackingInstanceRuntime(stored.Runtime, plan)
	if err != nil {
		t.Fatal(err)
	}
	dormant := executionplan.DormantBackingCandidate{
		Input:      plan.CandidateInput,
		ArtifactID: candidateRuntime.GetCompose().GetArtifactId(),
		ContainerID: strings.Repeat(
			"c",
			64,
		),
		LocalImageID:   fmt.Sprintf("sha256:%x", candidateRuntime.LocalImageIdSha256),
		ConfigSHA256:   sha256.Sum256([]byte("approved config")),
		DataVolumeID:   plan.CandidateVolume,
		DataDockerName: "gp_vol_" + strings.ToLower(plan.CandidateVolume),
		DataDevice:     5,
		DataInode:      20,
	}
	dormantGeneration, err := dormant.Generation()
	if err != nil {
		t.Fatal(err)
	}
	message.VerifiedPostgresCandidate = executionplan.EncodeDormantBackingCandidate(dormant)
	if _, err := executionplan.OpenBackingChangeAssignment(message, identity); err == nil {
		t.Fatal("fresh assignment accepted an observation without committed verification")
	}
	message.VerifiedPostgresCandidate = nil
	verify := change.Receipt{Effect: *cutover.Pending, Observed: dormantGeneration, Proof: dormantGeneration.Runtime}
	cutover, err = cutover.Acknowledge(plan, verify)
	if err != nil {
		t.Fatal(err)
	}
	message.CutoverProgress, err = executionplan.CaptureBackingChangeProgress(plan, cutover, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := executionplan.OpenBackingChangeAssignment(message, identity); err == nil {
		t.Fatal("PostgreSQL reconnect after VerifyCandidate accepted missing dormant observation")
	}
	message.VerifiedPostgresCandidate = executionplan.EncodeDormantBackingCandidate(dormant)
	betweenGrants, err := executionplan.OpenBackingChangeAssignment(message, identity)
	if err != nil || betweenGrants.Cutover.Pending != nil || betweenGrants.PendingGrantRevision != 0 ||
		len(betweenGrants.Cutover.Receipts) != 1 || betweenGrants.Cutover.Receipts[0] != verify ||
		betweenGrants.VerifiedPostgresCandidate == nil || *betweenGrants.VerifiedPostgresCandidate != dormant {
		t.Fatalf(
			"reconnect between grants lost receipt or introduced pending authority: %+v, %v",
			betweenGrants.Cutover,
			err,
		)
	}
	forgedReceipt := verify
	forgedReceipt.Proof.SHA256 = strings.Repeat("d", 64)
	forgedProgress := cutover
	forgedProgress.Receipts = []change.Receipt{forgedReceipt}
	message.CutoverProgress, err = executionplan.CaptureBackingChangeProgress(plan, forgedProgress, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := executionplan.OpenBackingChangeAssignment(message, identity); err == nil {
		t.Fatal("verified assignment accepted a receipt proof differing from the dormant generation")
	}
	cutover, err = cutover.Begin(plan)
	if err != nil {
		t.Fatal(err)
	}
	progress, err = executionplan.CaptureBackingChangeProgress(plan, cutover, 15)
	if err != nil {
		t.Fatal(err)
	}
	message.CutoverProgress = progress
	if _, err := executionplan.OpenBackingChangeAssignment(message, identity); err == nil {
		t.Fatal("pending cutover accepted zero grant revision")
	}
	message.PendingGrantRevision = 15
	forged := dormant
	forged.ConfigSHA256[0] ^= 0x80
	message.VerifiedPostgresCandidate = executionplan.EncodeDormantBackingCandidate(forged)
	if _, err := executionplan.OpenBackingChangeAssignment(message, identity); err == nil {
		t.Fatal("verified assignment accepted a dormant observation with a substituted configuration digest")
	}
	message.VerifiedPostgresCandidate = executionplan.EncodeDormantBackingCandidate(dormant)
	resumed, err := executionplan.OpenBackingChangeAssignment(message, identity)
	if err != nil || resumed.PendingGrantRevision != 15 || resumed.Cutover.Pending == nil ||
		*resumed.Cutover.Pending != *cutover.Pending || len(resumed.Cutover.Receipts) != 1 || resumed.Cutover.Receipts[0] != verify {
		t.Fatalf("reconnect lost exact verified receipt or pending effect: %+v, %v", resumed.Cutover, err)
	}
	message.CutoverProgress = append(bytes.Clone(progress), ' ')
	if _, err := executionplan.OpenBackingChangeAssignment(message, identity); err == nil {
		t.Fatal("returned cutover accepted noncanonical progress bytes")
	}
	cutover.Receipts[0].Observed.VolumeID = ids.New(ids.KindVolume)
	message.CutoverProgress, err = json.Marshal(cutover)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := executionplan.OpenBackingChangeAssignment(message, identity); err == nil {
		t.Fatal("returned cutover accepted a receipt for a different candidate volume")
	}
}

func testInstanceRestoreRuntime(plan change.Plan) *agentpb.BackingInstanceRuntime {
	repository := "docker.io/library/postgres"
	tag := "16-alpine"
	image := repository + "@sha256:" + strings.Repeat("a", 64)
	volume := "gp_vol_" + strings.ToLower(plan.CandidateVolume)
	volumeKey := "db-" + strings.ToLower(plan.CandidateVolume)
	socket := postgres16protocol.SocketVolume{EnvironmentID: plan.Environment, ServiceID: plan.Service}
	config := []byte(fmt.Sprintf(`services:
  postgres:
    image: %s
    volumes:
      - type: volume
        source: %s
        target: /var/lib/postgresql/data
      - type: volume
        source: gp-postgres-socket
        target: /var/run/postgresql
        volume:
          nocopy: true
volumes:
  %s:
    name: %s
  gp-postgres-socket:
    name: %s
    driver: local
    labels:
      com.groundplane.managed: "true"
      com.groundplane.kind: postgres-backup-socket
      com.groundplane.environment-id: %s
      com.groundplane.service-id: %s
`, image, volumeKey, volumeKey, volume, socket.DockerName(), plan.Environment, plan.Service))
	digest := sha256.Sum256(config)
	labels := map[string]string{
		"com.groundplane.managed": "true", "com.groundplane.kind": "service", "com.groundplane.plan-id": plan.ID,
		"com.groundplane.render-generation": "1", "com.groundplane.service-id": plan.Service,
		"com.groundplane.project-id": plan.BackingProject, "com.groundplane.environment-id": plan.Environment,
		"com.groundplane.image-child-digest":  "sha256:" + strings.Repeat("a", 64),
		"com.groundplane.image-index-digest":  "sha256:" + strings.Repeat("b", 64),
		"com.groundplane.image-config-digest": "sha256:" + strings.Repeat("c", 64),
		"com.groundplane.image-platform":      "linux/amd64",
	}
	service := &agentpb.ComposeService{ServiceId: plan.Service, ComposeName: "postgres", ExpectedReplicas: 1,
		ImageReference: image, ImageRepository: repository, ImageSelectedTag: tag, ImageOs: "linux", ImageArchitecture: "amd64",
		PostgresToolsImage: "registry.example.test/postgres-tools@sha256:" + strings.Repeat("d", 64),
		ImageChildDigest:   bytes.Repeat([]byte{0xaa}, 32), ImageIndexDigest: bytes.Repeat([]byte{0xbb}, 32),
		ImageConfigDigest: bytes.Repeat([]byte{0xcc}, 32)}
	for key, value := range labels {
		service.ExpectedLabels = append(service.ExpectedLabels, &agentpb.LabelPair{Key: key, Value: value})
	}
	sort.Slice(
		service.ExpectedLabels,
		func(i, j int) bool { return service.ExpectedLabels[i].Key < service.ExpectedLabels[j].Key },
	)
	return &agentpb.BackingInstanceRuntime{RenderGeneration: 1,
		ImageReference: repository + ":" + tag + "@sha256:" + strings.Repeat(
			"a",
			64,
		), LocalImageIdSha256: service.ImageConfigDigest,
		Compose: &agentpb.ComposeArtifact{ArtifactId: ids.New(ids.KindConfig), OwnerId: plan.Environment,
			OwnerKind: agentpb.ComposeOwnerKind_COMPOSE_OWNER_KIND_ENVIRONMENT, ProjectName: "gp-" + strings.ToLower(plan.Environment),
			AuthorizedVolumeDir: "/var/lib/groundplane/vol/platform/" + plan.BackingProject + "/" + plan.Environment,
			CanonicalYaml:       config, YamlSha256: digest[:], Services: []*agentpb.ComposeService{service},
			Volumes: []*agentpb.ComposeVolume{
				{VolumeId: plan.CandidateVolume, ComposeName: volumeKey, DockerName: volume,
					ExpectedLabels: []*agentpb.LabelPair{
						{Key: "com.groundplane.environment-id", Value: plan.Environment},
						{
							Key:   "com.groundplane.kind",
							Value: "volume",
						},
						{Key: "com.groundplane.managed", Value: "true"},
					}},
			}}}
}
