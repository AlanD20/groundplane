package executionplan

import (
	"crypto/sha256"
	"encoding/hex"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const (
	ManagedPostgresOriginalRetireCandidate = agentpb.ManagedPostgresOriginalRecoveryStage_MANAGED_POSTGRES_ORIGINAL_RECOVERY_STAGE_RETIRE_CANDIDATE
	ManagedPostgresOriginalRestartOriginal = agentpb.ManagedPostgresOriginalRecoveryStage_MANAGED_POSTGRES_ORIGINAL_RECOVERY_STAGE_RESTART_ORIGINAL
	ManagedPostgresOriginalRestorePolicy   = agentpb.ManagedPostgresOriginalRecoveryStage_MANAGED_POSTGRES_ORIGINAL_RECOVERY_STAGE_RESTORE_POLICY
	ManagedPostgresOriginalPublishStage    = agentpb.ManagedPostgresOriginalRecoveryStage_MANAGED_POSTGRES_ORIGINAL_RECOVERY_STAGE_PUBLISH
)

type ManagedPostgresOriginalScope struct {
	Forward                workexecution.Attempt
	Replacement            workexecution.Identity
	VerifiedRevision       int64
	CandidateGrantRevision int64
	FenceRevision          int64
	PhaseRevision          int64
	Fence                  PostgresRollbackFencedRuntime
	FenceShutdownAt        time.Time
	FenceExpiresAt         time.Time
}

type ManagedPostgresOriginalDelivery struct {
	Scope                 ManagedPostgresOriginalScope
	Assignment            *agentpb.BackingChangeAssignment
	Bound                 BoundBackingChange
	Stage                 agentpb.ManagedPostgresOriginalRecoveryStage
	PrivateLaunch         *agentpb.BackingChangeCandidateLaunch
	PrivateLaunchRevision int64
	PrivateShutdown       PostgresShutdownObservation
	OriginalArtifact      []byte
	Resume                []byte
}

func EncodeManagedPostgresOriginalDelivery(
	input ManagedPostgresOriginalDelivery,
) (*agentpb.BackingChangeManagedPostgresOriginalDelivery, error) {
	scope, err := encodeManagedPostgresOriginalScope(input.Scope)
	if err != nil {
		return nil, err
	}
	wire := &agentpb.BackingChangeManagedPostgresOriginalDelivery{
		Scope:                 scope,
		Assignment:            input.Assignment,
		Stage:                 input.Stage,
		PrivateLaunch:         input.PrivateLaunch,
		PrivateLaunchRevision: input.PrivateLaunchRevision,
		OriginalArtifact:      input.OriginalArtifact,
		Resume:                input.Resume,
	}
	if input.PrivateShutdown != (PostgresShutdownObservation{}) {
		wire.PrivateShutdown = EncodePostgresShutdownObservation(input.PrivateShutdown)
	}
	if _, err := OpenManagedPostgresOriginalDelivery(wire, input.Scope.Replacement); err != nil {
		return nil, err
	}
	return proto.CloneOf(wire), nil
}

func OpenManagedPostgresOriginalDelivery(
	wire *agentpb.BackingChangeManagedPostgresOriginalDelivery,
	replacement workexecution.Identity,
) (
	ManagedPostgresOriginalDelivery, error,
) {
	var zero ManagedPostgresOriginalDelivery
	if wire == nil || RejectUnknown(wire) != nil || len(wire.GetOriginalArtifact()) > MaximumPlanBytes ||
		len(wire.GetResume()) != 0 && !validManagedPostgresOriginalBody(wire.GetResume()) {
		return zero, invalidBackingChangeDelivery()
	}
	scope, err := openManagedPostgresOriginalScope(wire.GetScope(), replacement)
	if err != nil {
		return zero, err
	}
	bound, err := OpenBackingChangeAssignment(wire.GetAssignment(), scope.Forward.Executor)
	if err != nil {
		return zero, err
	}
	if !scope.matchesAssignment(bound) {
		return zero, invalidBackingChangeDelivery()
	}
	bound.Attempt = scope.Forward
	delivery := ManagedPostgresOriginalDelivery{Scope: scope, Assignment: wire.GetAssignment(), Bound: bound,
		Stage: wire.GetStage(), PrivateLaunch: wire.GetPrivateLaunch(), PrivateLaunchRevision: wire.GetPrivateLaunchRevision(),
		OriginalArtifact: wire.GetOriginalArtifact(), Resume: wire.GetResume()}
	switch delivery.Stage {
	case ManagedPostgresOriginalRetireCandidate:
		shutdown, err := openManagedPostgresOriginalPrivateStage(wire, scope, bound)
		if err != nil || len(delivery.OriginalArtifact) != 0 {
			return zero, invalidBackingChangeDelivery()
		}
		delivery.PrivateShutdown = shutdown
	case ManagedPostgresOriginalRestartOriginal,
		ManagedPostgresOriginalRestorePolicy,
		ManagedPostgresOriginalPublishStage:
		if delivery.PrivateLaunch != nil || delivery.PrivateLaunchRevision != 0 || wire.GetPrivateShutdown() != nil ||
			len(
				delivery.Resume,
			) == 0 || !matchesManagedPostgresOriginalArtifact(delivery.OriginalArtifact, *bound.ManagedPredecessor) {
			return zero, invalidBackingChangeDelivery()
		}
	default:
		return zero, invalidBackingChangeDelivery()
	}
	return delivery, nil
}

func ClearManagedPostgresOriginalDelivery(wire *agentpb.BackingChangeManagedPostgresOriginalDelivery) {
	if wire == nil {
		return
	}
	if assignment := wire.GetAssignment(); assignment != nil {
		clear(assignment.GetRestoreArtifact())
		clear(assignment.GetRuntimeInput())
		clear(assignment.GetPriorRuntimeInput())
		clear(assignment.GetPriorAbsenceInput())
		clear(assignment.GetManagedEndpointAuthority())
		wire.Assignment = nil
	}
	clear(wire.OriginalArtifact)
	clear(wire.Resume)
	wire.OriginalArtifact, wire.Resume = nil, nil
}

func encodeManagedPostgresOriginalScope(
	scope ManagedPostgresOriginalScope,
) (*agentpb.BackingChangeManagedPostgresOriginalScope, error) {
	if !scope.valid(scope.Replacement) {
		return nil, invalidBackingChangeDelivery()
	}
	forward, err := workexecution.EncodeAgentAttempt(scope.Forward)
	if err != nil {
		return nil, err
	}
	wire := &agentpb.BackingChangeManagedPostgresOriginalScope{Forward: forward,
		ForwardStartedAtUnixNano: scope.Forward.StartedAt.UnixNano(), ReplacementHostId: scope.Replacement.HostID,
		ReplacementAgentId: scope.Replacement.AgentID, ReplacementGeneration: scope.Replacement.Generation,
		VerifiedRevision: scope.VerifiedRevision, CandidateGrantRevision: scope.CandidateGrantRevision,
		FenceRevision: scope.FenceRevision, PhaseRevision: scope.PhaseRevision, Fence: encodePostgresRollbackFence(scope.Fence)}
	if !scope.FenceShutdownAt.IsZero() {
		wire.FenceShutdownAtUnixNano, wire.FenceExpiresAtUnixNano = scope.FenceShutdownAt.UnixNano(), scope.FenceExpiresAt.UnixNano()
	}
	return wire, nil
}

func openManagedPostgresOriginalScope(wire *agentpb.BackingChangeManagedPostgresOriginalScope,
	replacement workexecution.Identity,
) (ManagedPostgresOriginalScope, error) {
	var zero ManagedPostgresOriginalScope
	if wire == nil || RejectUnknown(wire) != nil {
		return zero, invalidBackingChangeDelivery()
	}
	forward, err := workexecution.DecodeAgentAttempt(wire.GetForward(), rollbackEchoIdentity(wire.GetForward()))
	if err != nil {
		return zero, err
	}
	started := time.Unix(0, wire.GetForwardStartedAtUnixNano()).UTC()
	forward.StartedAt = &started
	fence, err := decodePostgresRollbackFence(wire.GetFence())
	scope := ManagedPostgresOriginalScope{Forward: forward, Replacement: managedPostgresOriginalReplacement(wire),
		VerifiedRevision: wire.GetVerifiedRevision(), CandidateGrantRevision: wire.GetCandidateGrantRevision(),
		FenceRevision: wire.GetFenceRevision(), PhaseRevision: wire.GetPhaseRevision(), Fence: fence}
	if wire.GetFenceShutdownAtUnixNano() != 0 {
		scope.FenceShutdownAt = time.Unix(0, wire.GetFenceShutdownAtUnixNano()).UTC()
	}
	if wire.GetFenceExpiresAtUnixNano() != 0 {
		scope.FenceExpiresAt = time.Unix(0, wire.GetFenceExpiresAtUnixNano()).UTC()
	}
	if err != nil || !scope.valid(replacement) {
		return zero, invalidBackingChangeDelivery()
	}
	return scope, nil
}

func managedPostgresOriginalReplacement(
	wire *agentpb.BackingChangeManagedPostgresOriginalScope,
) workexecution.Identity {
	return workexecution.Identity{Executor: workexecution.Agent, HostID: wire.GetReplacementHostId(),
		AgentID: wire.GetReplacementAgentId(), Generation: wire.GetReplacementGeneration()}
}

func (scope ManagedPostgresOriginalScope) valid(replacement workexecution.Identity) bool {
	forward, fence := scope.Forward, scope.Fence
	return forward.Validate() == nil && forward.Direction == workexecution.Forward &&
		forward.Executor.Executor == workexecution.Agent &&
		forward.StartedAt != nil &&
		forward.FinishedAt == nil &&
		postgresRollbackWireInstant(*forward.StartedAt) &&
		forward.StartedAt.Location() == time.UTC &&
		replacement == scope.Replacement &&
		replacement.Validate() == nil &&
		replacement.Executor == workexecution.Agent &&
		replacement.HostID == forward.Executor.HostID &&
		replacement.Generation > forward.Executor.Generation &&
		scope.CandidateGrantRevision > 0 &&
		scope.VerifiedRevision > scope.CandidateGrantRevision &&
		scope.FenceRevision > scope.VerifiedRevision &&
		scope.PhaseRevision >= scope.FenceRevision &&
		fence.valid() &&
		fence.StartedAt.Location() == time.UTC &&
		fence.FinishedAt.Location() == time.UTC &&
		ValidManagedPostgresFenceWindow(forward, fence.FinishedAt, scope.FenceShutdownAt, scope.FenceExpiresAt)
}

func (scope ManagedPostgresOriginalScope) matchesAssignment(bound BoundBackingChange) bool {
	original, progress := bound.ManagedPredecessor, bound.Cutover
	if !workexecution.SameAssignment(bound.Attempt, scope.Forward) ||
		bound.Attempt.StartedAt != nil && !bound.Attempt.StartedAt.Equal(*scope.Forward.StartedAt) ||
		bound.Plan.Mode != backingchange.Managed || !bound.Plan.Operation.ReplacesFromRecoveryPoint() ||
		bound.ManagedEndpoint == nil || original == nil || bound.VerifiedPostgresCandidate == nil ||
		bound.StartedPostgresCandidate != nil || bound.StartedPostgresDispatchRevision != 0 ||
		scope.Fence.ContainerID != original.Primary.ContainerID || !scope.Fence.StartedAt.Equal(original.Primary.StartedAt) ||
		scope.Fence.Storage != original.PrimaryStorage || len(progress.Receipts) < 2 || len(progress.Receipts) > 3 ||
		progress.Receipts[0].Effect.Step != backingchange.VerifyCandidate || progress.Receipts[1].Effect.Step != backingchange.FenceOriginal {
		return false
	}
	if len(progress.Receipts) == 3 && progress.Receipts[2].Effect.Step != backingchange.VerifyFinalData {
		return false
	}
	if progress.Pending == nil {
		return bound.PendingGrantRevision == 0 &&
			(len(progress.Receipts) == 2) == (scope.PhaseRevision == scope.FenceRevision)
	}
	if bound.PendingGrantRevision != scope.PhaseRevision || scope.PhaseRevision <= scope.FenceRevision {
		return false
	}
	return len(progress.Receipts) == 2 && progress.Pending.Step == backingchange.VerifyFinalData &&
		progress.Pending.Sequence == 3 ||
		len(progress.Receipts) == 3 && progress.Pending.Step == backingchange.EnableCandidate &&
			progress.Pending.Sequence == 4
}

func openManagedPostgresOriginalPrivateStage(wire *agentpb.BackingChangeManagedPostgresOriginalDelivery,
	scope ManagedPostgresOriginalScope, bound BoundBackingChange,
) (PostgresShutdownObservation, error) {
	var zero PostgresShutdownObservation
	launch, launchRevision := wire.GetPrivateLaunch(), wire.GetPrivateLaunchRevision()
	if launch == nil || launchRevision <= scope.CandidateGrantRevision || launchRevision >= scope.VerifiedRevision ||
		launch.GetContainerId() == scope.Fence.ContainerID || launch.GetContainerId() == bound.ManagedPredecessor.Proxy.ContainerID {
		return zero, invalidBackingChangeDelivery()
	}
	request := &agentpb.BackingChangeLaunchRequest{Attempt: wire.GetScope().GetForward(), EffectSequence: 1,
		GrantRevision: scope.CandidateGrantRevision, Action: &agentpb.BackingChangeLaunchRequest_Record{Record: launch}}
	storage, err := managedPostgresOriginalPrivateStorage(wire, scope, bound, request)
	if err != nil {
		return zero, err
	}
	if _, err := ValidateDormantPostgresCandidate(*bound.VerifiedPostgresCandidate, bound.Plan, bound.Runtime, storage); err != nil {
		return zero, err
	}
	shutdown, err := DecodePostgresShutdownObservation(wire.GetPrivateShutdown())
	if err != nil || shutdown.ContainerID != launch.GetContainerId() ||
		shutdown.StartedAt.Before(*scope.Forward.StartedAt) ||
		!shutdown.FinishedAt.Before(scope.Forward.Deadline) ||
		shutdown.FinishedAt.After(scope.Fence.FinishedAt) {
		return zero, invalidBackingChangeDelivery()
	}
	return shutdown, nil
}

func managedPostgresOriginalPrivateStorage(wire *agentpb.BackingChangeManagedPostgresOriginalDelivery,
	scope ManagedPostgresOriginalScope, bound BoundBackingChange, request *agentpb.BackingChangeLaunchRequest,
) (PostgresRecoveryObservation, error) {
	record := request.GetRecord()
	storage := PostgresRecoveryObservation{ContainerID: record.GetContainerId()}
	if bound.Plan.Operation == backingchange.ReplaceWithDatabase {
		artifact, err := OpenBackingInstanceRestoreCandidateArtifact(
			scope.Forward,
			bound.Plan,
			bound.Cutover.Receipts[0].Effect,
			wire.GetAssignment().GetRestoreArtifact(),
		)
		private := record.GetPostgresLogical()
		if err != nil || private == nil ||
			ValidateBackingChangeLogicalLaunch(request, scope.Forward, bound.Plan, artifact) != nil {
			return PostgresRecoveryObservation{}, invalidBackingChangeDelivery()
		}
		// The importer launch seals the stage before PGDATA exists. Native
		// recovery separately binds the dormant inode to the committed import.
		storage.PayloadDevice, storage.DataInode = private.GetPayloadDevice(), bound.VerifiedPostgresCandidate.DataInode
	} else {
		private := record.GetPostgres()
		if private == nil || ValidateBackingChangeLaunch(request, scope.Forward,
			agentpb.BackupInstanceArchiveFormat_BACKUP_INSTANCE_ARCHIVE_FORMAT_POSTGRES_BASE_BACKUP_V1) != nil {
			return PostgresRecoveryObservation{}, invalidBackingChangeDelivery()
		}
		storage.PayloadDevice, storage.DataInode = private.GetPayloadDevice(), private.GetDataInode()
	}
	return storage, nil
}

func matchesManagedPostgresOriginalArtifact(raw []byte, topology backingchange.ManagedPostgresTopology) bool {
	if len(raw) == 0 {
		return false
	}
	digest := sha256.Sum256(raw)
	if hex.EncodeToString(digest[:]) != topology.PrimaryArtifactSHA256 {
		return false
	}
	artifact, err := OpenNativePredecessorArtifact(topology.Primary.EnvironmentID, raw)
	if err != nil || artifact.GetArtifactId() != topology.PrimaryArtifactID ||
		ValidateCapturedArtifact(topology.Primary.AppliedPlanID, topology.Primary.RenderGeneration, artifact) != nil {
		return false
	}
	for _, workload := range artifact.GetServices() {
		if workload.GetServiceId() == topology.Primary.ServiceID &&
			workload.GetComposeName() == topology.Primary.ComposeName {
			_, err := OpenBackingPostgresTuning(artifact, workload)
			return err == nil
		}
	}
	return false
}
