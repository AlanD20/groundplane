package backingservices

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/adapters"
	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backupsecret"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/composerender"
	"github.com/AlanD20/groundplane/internal/controller/environmentfile"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	servicerecord "github.com/AlanD20/groundplane/internal/infra/etcd/services"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestManagedInstanceRestoreApprovalBindsEndpointAlongsideUnchangedPlan(t *testing.T) {
	fixture := newInstanceRestoreReviewFixture(t, "postgres")
	draft, profile := managedRestorePreparationFixture(t)
	owner, installed, envoy := managedPostgresInstalledFixture(t, draft, profile)
	artifact := fixture.selection.Artifact
	selectedArchive := artifact.Archive
	fixture.selection.Owner, fixture.selection.Point.ReadRevision = owner, owner.ReadRevision
	fixture.selection.Artifact = instanceRestoreReviewFixtureArtifact(
		owner,
		artifact.SourceId,
		artifact.PointId,
		artifact.Object.Connector.ConnectorId,
	)
	fixture.selection.Artifact.Archive = selectedArchive
	fixture.selection.Artifact.Encryption.SecretSlotId = backupsecret.CurrentAgeIdentitySlotID
	fixture.selection.Artifact.Encryption.SecretSlot = fixture.selection.Artifact.Object.Connector.Connector
	_, mutation, err := backingrecords.PrepareManagedPostgresInstallation(owner, installed, envoy)
	if err != nil {
		t.Fatal(err)
	}
	store := &managedInstallationTestStore{revision: owner.ReadRevision,
		row: &keyvalue.KeyValue{Key: mutation.Key, ModRevision: 11, Version: 1, Value: mutation.Value}}
	reader, err := backingrecords.NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	service, err := NewInstanceRestoreReviewService(instanceRestoreApplySelection{fixture}, fixture.reviewRuntime, nil)
	if err != nil {
		t.Fatal(err)
	}
	var replaceEndpoint bool
	var omitInstallationGuard bool
	var rejectedRuntime []byte
	if err := service.ConfigureManagedInstanceRestoreReview(func(ctx context.Context, selected backingrecords.BackupOwner, plan change.Plan, inputID string, _ *PostgresRuntimeChangeSettings) (
		*ManagedPostgresRestoreReview, error,
	) {
		if plan.Mode != change.Managed || plan.RestoreArtifact == nil || plan.Consumers.Validate() != nil || selected.ReadRevision != owner.ReadRevision {
			t.Fatal("Managed reviewer did not receive the exact selected owner and reviewed source draft")
		}
		identity, err := ManagedPostgresCandidateIdentity(plan.ID)
		if err != nil {
			return nil, err
		}
		at, err := ids.Timestamp(ids.KindPlan, plan.ID)
		if err != nil {
			return nil, err
		}
		name := "gp-db-instance-" + strings.ToLower(identity.ID)
		candidate := ManagedPostgresCandidateReview{ConsumerZone: profile.Topology.ConsumerZone, Spec: profile.Topology.CandidateSpec,
			Image: profile.CandidateImage, LocalImageID: profile.Topology.CandidateImageID, PostgresTools: profile.Topology.PostgresToolsImage,
			GeneratedEnv: proto.CloneOf(profile.CandidateEnvironment), RuntimeInputID: inputID}
		candidate.Image.ServiceID = identity.ID
		candidate.GeneratedEnv.ArtifactId = ids.DeriveAt(ids.KindConfig, at, plan.ID, "instance-restore-compose")
		candidate.GeneratedEnv.ServiceId, candidate.GeneratedEnv.ServiceName = identity.ID, name
		candidate.GeneratedEnv.Destination = environmentfile.ServiceEnvFileName(plan.Environment, name)
		review, err := PlanManagedPostgresRestore(ctx, reader, selected, plan, candidate)
		if err == nil && replaceEndpoint {
			prepared := &review.Preparation
			prepared.Authority.Proxy.ContainerID = strings.Repeat("d", 64)
			prepared.AuthorityInput, err = prepared.Authority.Reference(prepared.Plan)
			rejectedRuntime = prepared.RuntimeInput
		}
		if omitInstallationGuard {
			review.Conditions = nil
		}
		return &review, err
	}); err != nil {
		t.Fatal(err)
	}
	request := InstanceRestoreReviewRequest{BackingProjectID: owner.ProjectID, RecoveryPointID: artifact.PointId}
	approved, err := service.Review(t.Context(), request)
	if err != nil {
		t.Fatal(err)
	}
	prepared := approved.ManagedPreparation
	if prepared == nil || len(prepared.RuntimeInput) == 0 ||
		approved.Summary.ApprovalSHA256 != approved.Approval.SHA256 ||
		approved.Approval == approved.ManagedPlanApproval ||
		approved.Approval == prepared.AuthorityInput ||
		!slices.Contains(approved.Conditions, keyvalue.Condition{Key: mutation.Key, ModRevision: 11}) {
		t.Fatal("operator approval lost an exact Managed restore prerequisite")
	}
	verifyManagedReconnectCandidate(t, *prepared, fixture.selection.Artifact, installed.Topology)
	verifyManagedDesiredPublication(t, fixture.profile.Service, owner, profile.Topology.ConsumerZone, *prepared)
	request.ReviewID = approved.Plan.ID
	if _, err := service.Confirm(t.Context(), request, approved.Approval); err != nil {
		t.Fatalf("unchanged endpoint could not be confirmed: %v", err)
	}
	if _, err := service.Confirm(t.Context(), request, approved.ManagedPlanApproval); err == nil {
		t.Fatal("Plan-only approval was accepted for a Managed restore")
	}
	native := &instanceRestoreApplyWorkFixture{guard: keyvalue.Condition{Key: mutation.Key, ModRevision: 11}}
	ready := false
	gate := keyvalue.Condition{Key: "/test/managed-executor", ModRevision: 12}
	apply := &InstanceRestoreApplyService{reviews: service, repository: native,
		readiness: func(_ context.Context, review PreparedInstanceRestoreReview) ([]keyvalue.Condition, error) {
			if !ready || review.Plan.Mode != change.Managed {
				return nil, errs.New(errs.KindRequestUnavailable, "Managed executor unavailable")
			}
			return []keyvalue.Condition{gate}, nil
		}}
	accepted := workqueue.TaskSnapshot{Revision: 14, Task: workexecution.Task{ID: ids.New(ids.KindTask),
		Actor: workexecution.OperatorActor, Action: workexecution.ActionRestore, TargetID: owner.ProjectID,
		Scope: workexecution.Scope{ProjectID: owner.ProjectID, EnvironmentID: owner.EnvironmentID}}}
	input := InstanceRestoreApplyRequest{
		BackingProjectID: owner.ProjectID,
		RecoveryPointID:  artifact.PointId,
		Approval:         approved.Approval,
	}
	if work, err := apply.prepareAcceptedRestore(t.Context(), accepted, 14, time.Now().UTC(), input); err == nil ||
		len(work.Graph) > 0 || native.calls != 0 {
		t.Fatal("Managed Apply prepared runnable work without executor readiness")
	}
	ready = true
	work, err := apply.prepareAcceptedRestore(t.Context(), accepted, 14, time.Now().UTC(), input)
	if err != nil {
		t.Fatal(err)
	}
	if native.calls != 1 || native.input.Approval != approved.ManagedPlanApproval ||
		native.input.ManagedPreparation == nil ||
		native.input.ManagedEndpointApproval != prepared.AuthorityInput ||
		len(native.input.Runtime) != 0 ||
		!slices.Contains(work.Authority.Conditions, gate) ||
		!slices.Contains(work.Authority.Conditions, native.guard) {
		t.Fatal("Managed Apply lost the reviewed Plan, endpoint or readiness authority")
	}
	replaceEndpoint = true
	changed, err := service.Review(t.Context(), request)
	if err != nil || changed.ManagedPlanApproval != approved.ManagedPlanApproval ||
		changed.Approval == approved.Approval {
		t.Fatalf("isolated endpoint change did not alter approval independently of the Plan: %v", err)
	}
	if _, err := service.Confirm(t.Context(), request, approved.Approval); err == nil {
		t.Fatal("earlier operator approval accepted a different endpoint")
	}
	if len(rejectedRuntime) == 0 || slices.ContainsFunc(rejectedRuntime, func(b byte) bool { return b != 0 }) {
		t.Fatal("rejected Managed runtime bytes were retained")
	}
	omitInstallationGuard = true
	if _, err := service.Review(t.Context(), request); err == nil {
		t.Fatal("review accepted a Managed endpoint without its installation revision guard")
	}
	if len(rejectedRuntime) == 0 || slices.ContainsFunc(rejectedRuntime, func(b byte) bool { return b != 0 }) {
		t.Fatal("invalid Managed preparation retained runtime bytes")
	}
}

func verifyManagedDesiredPublication(
	t *testing.T,
	service core.Service,
	owner backingrecords.BackupOwner,
	zone core.Zone,
	prepared executionplan.ManagedPostgresPreparation,
) {
	t.Helper()
	plan := prepared.Plan
	service.ID, service.Name, service.Image = owner.ServiceID, "postgres", "postgres:16.12-alpine"
	service.Restart = "unless-stopped"
	service.Zones = []string{zone.Name}
	service.Mounts[0].Volume = plan.PriorVolume
	volume := owner.Volumes[0]
	volume.Slug = "postgres-data"
	spec, err := adapters.BackingCreationSpec("postgres", "16", service.Authentication)
	if err != nil {
		t.Fatal(err)
	}
	spec.Image = service.Image
	authored, err := composerender.MarshalNormalizedEnvironmentProject(backingDesiredComposeProject(spec, zone,
		&core.Volume{ID: volume.ID, Key: volume.Key}, owner.Environment))
	if err != nil {
		t.Fatal(err)
	}
	baseline, err := environmentprojection.NewEnvironmentDesiredInput(
		owner.EnvironmentID,
		ids.New(ids.KindTask),
		owner.RenderGeneration,
		core.BlueprintDesiredInput{NormalizedCompose: authored, NetworkPool: "172.30.0.0/16"},
	)
	if err != nil {
		t.Fatal(err)
	}
	previous := environmentprojection.EnvironmentComposeProjection{
		EnvironmentID:     owner.EnvironmentID,
		NormalizedCompose: authored,
		RenderGeneration:  owner.RenderGeneration,
		DesiredServices: []servicerecord.EnvironmentServiceProjection{{EnvironmentID: owner.EnvironmentID,
			BackingNetworkID: owner.BackingNetworkID, Desired: service}},
		Volumes: []environmentprojection.EnvironmentVolumeIdentity{volume},
		VolumeMounts: []environmentprojection.EnvironmentServiceVolumeMount{
			{ServiceID: owner.ServiceID, VolumeID: volume.ID, Target: change.Postgres.DataPath()},
		},
	}
	runtime, err := executionplan.OpenManagedPostgresPreparation(
		plan,
		prepared.Authority,
		prepared.AuthorityInput,
		prepared.Authority.HostID,
		prepared.RuntimeInput,
	)
	if err != nil {
		t.Fatal(err)
	}
	compiled, desired, err := compileInstanceRestoreProjection(
		previous,
		baseline,
		ids.New(ids.KindTask),
		plan,
		runtime,
		&prepared.Authority,
	)
	if err != nil {
		t.Fatal(err)
	}
	if compiled.DesiredServices[0].Desired.ID != owner.ServiceID ||
		compiled.VolumeMounts[0].ServiceID != owner.ServiceID ||
		compiled.DesiredServices[0].BackingNetworkID != owner.BackingNetworkID ||
		compiled.Volumes[0].ID != plan.CandidateVolume ||
		compiled.DesiredServices[0].Desired.Restart != service.Restart ||
		strings.Contains(string(compiled.NormalizedCompose), prepared.Authority.CandidateComposeName) {
		t.Fatal("compiled Managed restore moved the logical owner or exposed physical identity in authored Compose")
	}
	verifyPostgresRestoreBlueprintPublication(t, baseline.RevisionID, owner.ProjectID, compiled, desired)
	changed := proto.CloneOf(runtime.GetCompose())
	changed.Services[0].ServiceId = ids.New(ids.KindService)
	changed.Services[0].ComposeName = "gp-db-instance-" + strings.ToLower(changed.Services[0].ServiceId)
	compiled.ComposeArtifact, err = (proto.MarshalOptions{Deterministic: true}).Marshal(changed)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := environmentprojection.EncodePreparedEnvironmentComposeProjectionStorage(compiled); err == nil {
		t.Fatal("Managed projection accepted an unreviewed physical primary identity")
	}
}

func verifyManagedReconnectCandidate(t *testing.T, prepared executionplan.ManagedPostgresPreparation,
	source *agentpb.BackupInstanceRestoreArtifact, original change.ManagedPostgresTopology,
) {
	t.Helper()
	plan := prepared.Plan
	planBytes, reference, err := executionplan.CaptureBackingChangePlan(plan)
	if err != nil {
		t.Fatal(err)
	}
	endpoint, endpointReference, err := executionplan.CaptureManagedEndpointAuthority(plan, prepared.Authority)
	if err != nil {
		t.Fatal(err)
	}
	archive, _, err := executionplan.CaptureBackupInstanceRestoreArtifact(plan.RestoreArtifact.ID, source)
	if err != nil {
		t.Fatal(err)
	}
	defer clear(archive)
	prior, err := executionplan.CaptureManagedPostgresPredecessor(plan, prepared.Authority, original)
	if err != nil {
		t.Fatal(err)
	}
	runtime, err := executionplan.OpenManagedPostgresPreparation(
		plan,
		prepared.Authority,
		prepared.AuthorityInput,
		prepared.Authority.HostID,
		prepared.RuntimeInput,
	)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	identity := workexecution.Identity{
		Executor:   workexecution.Agent,
		HostID:     prepared.Authority.HostID,
		AgentID:    ids.New(ids.KindAgent),
		Generation: 1,
	}
	attempt, err := workexecution.EncodeAgentAttempt(
		workexecution.Attempt{ID: ids.New(ids.KindAttempt), TaskID: ids.New(ids.KindTask),
			WorkItemID: ids.New(ids.KindWorkItem), Number: 1, Executor: identity, Direction: workexecution.Forward,
			Input: reference, AssignedAt: now, Deadline: now.Add(time.Hour)},
	)
	if err != nil {
		t.Fatal(err)
	}
	assignment := &agentpb.BackingChangeAssignment{
		Attempt:                  attempt,
		Plan:                     planBytes,
		ManagedEndpointAuthority: endpoint,
		PriorRuntimeInput:        prior,
		ManagedEndpointInput:     endpointReference,
		RuntimeInput:             prepared.RuntimeInput,
		RestoreArtifact:          archive,
	}
	dormant := executionplan.DormantBackingCandidate{
		Input:      plan.CandidateInput,
		ArtifactID: runtime.GetCompose().GetArtifactId(),
		ContainerID: strings.Repeat(
			"d",
			64,
		),
		LocalImageID:   "sha256:" + hex.EncodeToString(runtime.GetLocalImageIdSha256()),
		ConfigSHA256:   [32]byte{1},
		DataVolumeID:   plan.CandidateVolume,
		DataDockerName: "gp_vol_" + strings.ToLower(plan.CandidateVolume),
		DataDevice:     1,
		DataInode:      3,
	}
	generation, err := dormant.Generation()
	if err != nil {
		t.Fatal(err)
	}
	cutover, err := plan.NewCutover(reference)
	if err != nil {
		t.Fatal(err)
	}
	cutover, err = cutover.Begin(plan)
	if err != nil {
		t.Fatal(err)
	}
	cutover, err = cutover.Acknowledge(
		plan,
		change.Receipt{Effect: *cutover.Pending, Observed: generation, Proof: generation.Runtime},
	)
	if err != nil {
		t.Fatal(err)
	}
	assignment.CutoverProgress, err = executionplan.CaptureBackingChangeProgress(plan, cutover, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := executionplan.OpenBackingChangeAssignment(assignment, identity); err == nil {
		t.Fatal("Managed reconnect accepted a verification receipt without its exact candidate witness")
	}
	assignment.VerifiedPostgresCandidate = executionplan.EncodeDormantBackingCandidate(dormant)
	if bound, err := executionplan.OpenBackingChangeAssignment(assignment, identity); err != nil ||
		bound.VerifiedPostgresCandidate == nil || *bound.VerifiedPostgresCandidate != dormant {
		t.Fatalf("Managed reconnect could not open the exact verified assignment: %v", err)
	}
	verifyManagedStartedReconnect(t, plan, cutover, assignment, identity, prepared.Authority, original, dormant, now)
	substituted := proto.CloneOf(assignment)
	substituted.VerifiedPostgresCandidate.ContainerId = strings.Repeat("e", 64)
	if _, err := executionplan.OpenBackingChangeAssignment(substituted, identity); err == nil {
		t.Fatal("Managed reconnect accepted a different observed dormant container")
	}
	dormant.DataDevice, dormant.DataInode = original.PrimaryStorage.Device, original.PrimaryStorage.Inode
	alias, err := dormant.Generation()
	if err != nil {
		t.Fatal(err)
	}
	cutover.Receipts[0].Observed, cutover.Receipts[0].Proof = alias, alias.Runtime
	assignment.CutoverProgress, err = executionplan.CaptureBackingChangeProgress(plan, cutover, 0)
	if err != nil {
		t.Fatal(err)
	}
	assignment.VerifiedPostgresCandidate = executionplan.EncodeDormantBackingCandidate(dormant)
	if _, err := executionplan.OpenBackingChangeAssignment(assignment, identity); err == nil {
		t.Fatal(
			"Managed reconnect accepted a self-consistent candidate witness that aliases the original primary storage",
		)
	}
}

func verifyManagedStartedReconnect(
	t *testing.T,
	plan change.Plan,
	cutover change.Cutover,
	assignment *agentpb.BackingChangeAssignment,
	identity workexecution.Identity,
	authority change.ManagedEndpointAuthority,
	original change.ManagedPostgresTopology,
	candidate executionplan.DormantBackingCandidate,
	startedAt time.Time,
) {
	t.Helper()
	var pendingStart change.Cutover
	for _, step := range []change.Step{change.FenceOriginal, change.VerifyFinalData, change.EnableCandidate} {
		var err error
		cutover, err = cutover.Begin(plan)
		if err != nil {
			t.Fatal(err)
		}
		effect := *cutover.Pending
		if effect.Step != step {
			t.Fatalf("expected %s, got %s", step, effect.Step)
		}
		proof := effect.Plan
		if step == change.VerifyFinalData {
			proof.SHA256 = strings.Repeat("4", 64)
		}
		if step == change.EnableCandidate {
			pendingStart = cutover
			proof.SHA256 = strings.Repeat("5", 64)
		}
		cutover, err = cutover.Acknowledge(plan, change.Receipt{Effect: effect, Observed: effect.Target, Proof: proof})
		if err != nil {
			t.Fatal(err)
		}
	}
	assignment = proto.CloneOf(assignment)
	var err error
	assignment.CutoverProgress, err = executionplan.CaptureBackingChangeProgress(plan, cutover, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := executionplan.OpenBackingChangeAssignment(assignment, identity); err == nil {
		t.Fatal("enabled Managed assignment accepted without its started readback")
	}
	started := executionplan.StartedBackingPostgresCandidate{Prepared: candidate, StartedAt: startedAt,
		Network: "gp_net_" + authority.UpstreamNetwork.ID, NetworkID: authority.UpstreamNetwork.DockerID,
		EndpointID: strings.Repeat("c", 64), Address: authority.Transition.After.Upstream.String()}
	assignment.StartedPostgresCandidate = executionplan.EncodeStartedBackingPostgresCandidate(started)
	assignment.StartedPostgresDispatchRevision = 42
	bound, err := executionplan.OpenBackingChangeAssignment(assignment, identity)
	if err != nil || bound.StartedPostgresCandidate == nil || *bound.StartedPostgresCandidate != started {
		t.Fatalf("Managed reconnect failed to reopen the exact started upstream endpoint: %v", err)
	}
	verifyManagedInterruptedStartHandoff(t, bound, pendingStart, assignment, started)
	verifyManagedOriginalRetirementDelivery(t, bound, pendingStart, assignment)
	verifyManagedPublishedRestore(t, bound, cutover, authority, started)
	verifyManagedInterruptedServingDelivery(t, bound, cutover, assignment, started)
	for _, changed := range []executionplan.StartedBackingPostgresCandidate{
		{Prepared: candidate, StartedAt: startedAt, Network: started.Network, NetworkID: started.NetworkID,
			EndpointID: started.EndpointID, Address: authority.Transition.Before.Upstream.String()},
		{Prepared: candidate, StartedAt: startedAt, Network: started.Network, NetworkID: started.NetworkID,
			EndpointID: original.PrimaryEndpointID, Address: started.Address},
	} {
		assignment.StartedPostgresCandidate = executionplan.EncodeStartedBackingPostgresCandidate(changed)
		if _, err := executionplan.OpenBackingChangeAssignment(assignment, identity); err == nil {
			t.Fatal("Managed reconnect accepted an unapproved or already-owned upstream endpoint")
		}
	}
}

func verifyManagedOriginalRetirementDelivery(
	t *testing.T,
	bound executionplan.BoundBackingChange,
	pendingStart change.Cutover,
	assignment *agentpb.BackingChangeAssignment,
) {
	t.Helper()
	forward := bound.Attempt
	forward.StartedAt = &forward.AssignedAt
	replacement := forward.Executor
	replacement.Generation++
	original, candidate := bound.ManagedPredecessor, *bound.VerifiedPostgresCandidate
	wireAssignment := proto.CloneOf(assignment)
	wireAssignment.PendingGrantRevision = 44
	wireAssignment.StartedPostgresCandidate, wireAssignment.StartedPostgresDispatchRevision = nil, 0
	var err error
	wireAssignment.CutoverProgress, err = executionplan.CaptureBackingChangeProgress(
		bound.Plan,
		pendingStart,
		wireAssignment.PendingGrantRevision,
	)
	if err != nil {
		t.Fatal(err)
	}
	privateID := strings.Repeat("f", 64)
	delivery, err := executionplan.EncodeManagedPostgresOriginalDelivery(executionplan.ManagedPostgresOriginalDelivery{
		Scope: executionplan.ManagedPostgresOriginalScope{
			Forward:                forward,
			Replacement:            replacement,
			VerifiedRevision:       40,
			CandidateGrantRevision: 36,
			FenceRevision:          41,
			PhaseRevision:          44,
			Fence: executionplan.PostgresRollbackFencedRuntime{
				ContainerID: original.Primary.ContainerID,
				StartedAt:   original.Primary.StartedAt,
				FinishedAt:  forward.AssignedAt.Add(3 * time.Second),
				Storage:     original.PrimaryStorage,
			},
		},
		Stage: executionplan.ManagedPostgresOriginalRetireCandidate, Assignment: wireAssignment, PrivateLaunchRevision: 38,
		PrivateLaunch: &agentpb.BackingChangeCandidateLaunch{ContainerId: privateID,
			Engine: &agentpb.BackingChangeCandidateLaunch_Postgres{Postgres: &agentpb.BackingChangePostgresLaunch{
				StageVolumeName: "gp-pg-instance-" + strings.ToLower(forward.ID),
				PayloadDevice:   candidate.DataDevice, PayloadInode: candidate.DataInode + 1, DataInode: candidate.DataInode,
			}}},
		PrivateShutdown: executionplan.PostgresShutdownObservation{
			ContainerID:   privateID,
			StartedAt:     forward.AssignedAt.Add(time.Second),
			FinishedAt:    forward.AssignedAt.Add(2 * time.Second),
			ControlSHA256: [32]byte{1},
		},
	})
	if err != nil {
		t.Fatalf("encode original recovery using the reviewed native restore: %v", err)
	}
	defer executionplan.ClearManagedPostgresOriginalDelivery(delivery)
	opened, err := executionplan.OpenManagedPostgresOriginalDelivery(delivery, replacement)
	if err != nil || opened.Bound.VerifiedPostgresCandidate == nil ||
		*opened.Bound.VerifiedPostgresCandidate != candidate {
		t.Fatalf("open original recovery using the reviewed native restore: %v", err)
	}
	delivery.PrivateLaunch.GetPostgres().DataInode++
	if _, err := executionplan.OpenManagedPostgresOriginalDelivery(delivery, replacement); err == nil {
		t.Fatal("original recovery accepted a different private adopted inode")
	}
}

func verifyManagedInterruptedStartHandoff(
	t *testing.T,
	bound executionplan.BoundBackingChange,
	pendingStart change.Cutover,
	assignment *agentpb.BackingChangeAssignment,
	started executionplan.StartedBackingPostgresCandidate,
) {
	t.Helper()
	forward := bound.Attempt
	forward.StartedAt = &forward.AssignedAt
	replacement := forward.Executor
	replacement.Generation++
	original := bound.ManagedPredecessor
	scope := executionplan.InterruptedManagedPostgresStartScope{Forward: forward, Replacement: replacement,
		GrantRevision: 41, DispatchRevision: assignment.GetStartedPostgresDispatchRevision(), AdmittedAt: started.StartedAt,
		Fence: executionplan.PostgresRollbackFencedRuntime{
			ContainerID: original.Primary.ContainerID,
			StartedAt:   original.Primary.StartedAt,
			FinishedAt:  started.StartedAt.Add(-time.Millisecond),
			Storage:     original.PrimaryStorage,
		}}
	startAssignment := proto.CloneOf(assignment)
	startAssignment.PendingGrantRevision = scope.GrantRevision
	startAssignment.StartedPostgresCandidate, startAssignment.StartedPostgresDispatchRevision = nil, 0
	var err error
	startAssignment.CutoverProgress, err = executionplan.CaptureBackingChangeProgress(
		bound.Plan,
		pendingStart,
		scope.GrantRevision,
	)
	if err != nil {
		t.Fatal(err)
	}
	delivery, err := executionplan.EncodeInterruptedManagedPostgresStartDelivery(scope, startAssignment)
	if err != nil {
		t.Fatalf("encode interrupted start: %v", err)
	}
	defer executionplan.ClearInterruptedManagedPostgresStartDelivery(delivery)
	if _, _, got, err := executionplan.OpenInterruptedManagedPostgresStartDelivery(delivery, replacement); err != nil ||
		got.Cutover.Pending == nil || *got.Cutover.Pending != *pendingStart.Pending || !got.Attempt.StartedAt.Equal(*forward.StartedAt) {
		t.Fatalf("replacement lost exact start authority: %+v %v", got.Cutover, err)
	}
	report, err := executionplan.EncodeInterruptedManagedPostgresStartReport(
		delivery.GetScope(),
		started,
		started.StartedAt.Add(time.Second),
	)
	if err != nil {
		t.Fatalf("encode start report: %v", err)
	}
	receipt := bound.Cutover.Receipts[3]
	ack, err := executionplan.EncodeInterruptedManagedPostgresStartAck(report, receipt, 43)
	if err != nil {
		t.Fatalf("encode start acknowledgement: %v", err)
	}
	switching, err := bound.Cutover.Begin(bound.Plan)
	if err != nil {
		t.Fatal(err)
	}
	next := proto.CloneOf(assignment)
	next.PendingGrantRevision = 44
	next.CutoverProgress, err = executionplan.CaptureBackingChangeProgress(
		bound.Plan,
		switching,
		next.PendingGrantRevision,
	)
	if err != nil {
		t.Fatal(err)
	}
	switchScope := executionplan.InterruptedManagedEndpointScope{
		Forward:          forward,
		Replacement:      replacement,
		GrantRevision:    44,
		DispatchRevision: 45,
		AdmittedAt:       started.StartedAt.Add(2 * time.Second),
		Candidate:        started,
	}
	ack.EndpointDelivery, err = executionplan.EncodeInterruptedManagedEndpointDelivery(switchScope, next)
	if err != nil {
		t.Fatalf("encode endpoint continuation: %v", err)
	}
	defer executionplan.ClearInterruptedManagedEndpointDelivery(ack.GetEndpointDelivery())
	if got, revision, err := executionplan.OpenInterruptedManagedPostgresStartAck(ack, report, replacement); err != nil ||
		got != receipt ||
		revision != 43 {
		t.Fatalf("recovered start did not hand off to its reviewed switch: %+v %d %v", got, revision, err)
	}
	ack.EndpointDelivery.Assignment.StartedPostgresDispatchRevision--
	if _, _, err := executionplan.OpenInterruptedManagedPostgresStartAck(ack, report, replacement); err == nil {
		t.Fatal("switch accepted a different Docker start admission")
	}
}

func verifyManagedInterruptedServingDelivery(
	t *testing.T,
	bound executionplan.BoundBackingChange,
	cutover change.Cutover,
	assignment *agentpb.BackingChangeAssignment,
	started executionplan.StartedBackingPostgresCandidate,
) {
	t.Helper()
	plan := bound.Plan
	cutover, err := cutover.Begin(plan)
	if err != nil {
		t.Fatal(err)
	}
	switchEffect := *cutover.Pending
	cutover, err = cutover.Acknowledge(plan, change.Receipt{Effect: switchEffect, Observed: switchEffect.Target,
		Proof: switchEffect.Plan, ObservedEndpointEpoch: switchEffect.EndpointEpoch})
	if err != nil {
		t.Fatal(err)
	}
	cutover, err = cutover.Begin(plan)
	if err != nil {
		t.Fatal(err)
	}
	forward := bound.Attempt
	forward.StartedAt = &forward.AssignedAt
	replacement := forward.Executor
	replacement.Generation++
	scope := executionplan.InterruptedPostgresServingScope{Forward: forward, Replacement: replacement,
		GrantRevision: 60, DispatchRevision: assignment.GetStartedPostgresDispatchRevision(), Candidate: started}
	interrupted := proto.CloneOf(assignment)
	interrupted.PendingGrantRevision = scope.GrantRevision
	interrupted.CutoverProgress, err = executionplan.CaptureBackingChangeProgress(plan, cutover, scope.GrantRevision)
	if err != nil {
		t.Fatal(err)
	}
	wire, err := executionplan.EncodeInterruptedPostgresServingDelivery(scope, interrupted)
	if err != nil {
		t.Fatalf("committed Managed switch could not be inspected by the replacement: %v", err)
	}
	if _, _, err := executionplan.OpenInterruptedPostgresServingDelivery(wire, forward.Executor); err == nil {
		t.Fatal("original Agent generation opened the replacement inspection")
	}
	interrupted.ManagedEndpointAuthority = nil
	if _, err := executionplan.EncodeInterruptedPostgresServingDelivery(scope, interrupted); err == nil {
		t.Fatal("replacement inspection opened without the approved Managed endpoint")
	}
}

func verifyManagedPublishedRestore(t *testing.T, bound executionplan.BoundBackingChange, cutover change.Cutover,
	authority change.ManagedEndpointAuthority, started executionplan.StartedBackingPostgresCandidate,
) {
	t.Helper()
	attempt := bound.Attempt
	start, observed, finished := started.StartedAt, started.StartedAt.Add(
		time.Second,
	), started.StartedAt.Add(
		2*time.Second,
	)
	attempt.StartedAt, attempt.FinishedAt, attempt.Outcome = &start, &finished, workexecution.Succeeded
	witness := environmentprojection.BackingPostgresRestoreWitness{AttemptID: attempt.ID, GrantRevision: 53,
		Observation: executionplan.PostgresServingObservation{
			Candidate:           started,
			ServerVersion:       "16.12",
			PostmasterStartedAt: start,
			ObservedAt:          observed,
		}}
	encodedWitness, err := environmentprojection.EncodeBackingPostgresRestoreWitness(witness)
	if err != nil {
		t.Fatal(err)
	}
	witnessDigest := sha256.Sum256(encodedWitness)
	proof := workexecution.Input{ID: bound.Plan.ID, SHA256: hex.EncodeToString(witnessDigest[:])}
	attempt.Result = &proof
	for _, step := range []change.Step{change.SwitchEndpoint, change.VerifyServing} {
		cutover, err = cutover.Begin(bound.Plan)
		if err != nil {
			t.Fatal(err)
		}
		effect := *cutover.Pending
		if effect.Step != step {
			t.Fatalf("expected %s, got %s", step, effect.Step)
		}
		cutover, err = cutover.Acknowledge(
			bound.Plan,
			change.Receipt{Effect: effect, Observed: effect.Target, Proof: proof,
				ObservedEndpointEpoch: effect.EndpointEpoch},
		)
		if err != nil {
			t.Fatal(err)
		}
	}
	runtime := bound.Runtime
	artifact, err := (proto.MarshalOptions{Deterministic: true}).Marshal(runtime.GetCompose())
	if err != nil {
		t.Fatal(err)
	}
	artifactDigest := sha256.Sum256(artifact)
	receipt := environmentprojection.BackingRuntimeReceipt{
		ServiceID: bound.Plan.Service, Adapter: "postgres", LocalImageID: started.Prepared.LocalImageID,
		ManagedReleaseSHA256: strings.Repeat("a", 64), ArtifactSHA256: hex.EncodeToString(artifactDigest[:]),
		RenderGeneration: runtime.GetRenderGeneration(), Attempt: attempt, AcknowledgedAt: finished,
		Checkpoint: workexecution.Checkpoint{
			AttemptID:  attempt.ID,
			Evidence:   proof,
			Sequence:   12,
			RecordedAt: observed,
		},
		Restore: &environmentprojection.BackingRestoreRuntimeReceipt{
			Plan:            bound.Plan,
			Cutover:         cutover,
			Witness:         witness,
			ImageReference:  runtime.GetImageReference(),
			Files:           runtime.GetFiles(),
			ManagedEndpoint: &authority,
		},
	}
	record := backingpostgresruntime.Record{ServiceID: bound.Plan.Service, EnvironmentID: bound.Plan.Environment,
		LocalImageID: receipt.LocalImageID, Artifact: artifact, CatalogSHA256: receipt.ManagedReleaseSHA256,
		ToolsImage: runtime.GetCompose().GetServices()[0].GetPostgresToolsImage(), Restore: &receipt}
	raw, err := backingpostgresruntime.Encode(record)
	if err != nil {
		t.Fatalf("encode original Backing identity with exact Managed replacement: %v", err)
	}
	decoded, err := backingpostgresruntime.Decode(raw)
	if err != nil {
		t.Fatal(err)
	}
	_, current, err := environmentprojection.SelectBackingRestoreRuntime(*decoded.Restore, decoded.Artifact)
	if err != nil || current.GetServiceId() != authority.CandidateServiceID || decoded.ServiceID != bound.Plan.Service {
		t.Fatalf("published runtime changed the logical identity or lost the physical primary: %v", err)
	}
	_, selected, err := backingpostgresruntime.Select(decoded)
	if err != nil || selected.GetServiceId() != authority.CandidateServiceID {
		t.Fatalf("current PostgreSQL runtime lookup did not select the Managed primary: %v", err)
	}
	decoded.Restore.Restore.ManagedEndpoint.UpstreamNetwork.DockerID = strings.Repeat("b", 64)
	if _, err := backingpostgresruntime.Encode(decoded); err == nil {
		t.Fatal("published Managed runtime accepted a topology with a different private bridge")
	}
}
