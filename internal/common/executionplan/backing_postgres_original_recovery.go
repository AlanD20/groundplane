package executionplan

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type InterruptedPostgresOriginalRecoveryScope struct {
	Forward               workexecution.Attempt
	Replacement           workexecution.Identity
	FenceRevision         int64
	FinalDataRevision     int64
	EnableGrantRevision   int64
	StartDispatchRevision int64
	DispatchAdmittedAt    time.Time
}

// PostgresOriginalRecoveryFence binds an independently verified clean exit and
// disabled restart policy to retained storage.
type PostgresOriginalRecoveryFence struct {
	ContainerID string
	StartedAt   time.Time
	FinishedAt  time.Time
	Data        backingchange.PostgresStorageIdentity
}

type InterruptedPostgresOriginalRecoveryObservation struct {
	Original                PostgresOriginalRecoveryFence
	Candidate               DormantBackingCandidate
	CandidateNeverStarted   bool
	CandidateRestartPolicy  string
	CandidateEndpointAbsent bool
	ObservedAt              time.Time
}

func EncodeInterruptedPostgresOriginalRecoveryDelivery(
	scope InterruptedPostgresOriginalRecoveryScope,
	assignment *agentpb.BackingChangeAssignment,
	original PostgresOriginalRecoveryFence,
) (*agentpb.BackingChangePostgresOriginalRecoveryDelivery, error) {
	if !scope.valid(scope.Replacement) || !original.valid() {
		return nil, invalidBackingChangeDelivery()
	}
	forward, err := workexecution.EncodeAgentAttempt(scope.Forward)
	if err != nil {
		return nil, err
	}
	wire := &agentpb.BackingChangePostgresOriginalRecoveryDelivery{
		Scope: &agentpb.BackingChangePostgresOriginalRecoveryScope{
			Forward: forward, ForwardStartedAtUnixNano: scope.Forward.StartedAt.UnixNano(),
			ReplacementHostId: scope.Replacement.HostID, ReplacementAgentId: scope.Replacement.AgentID,
			ReplacementGeneration: scope.Replacement.Generation, FenceRevision: scope.FenceRevision,
			FinalDataRevision: scope.FinalDataRevision, EnableGrantRevision: scope.EnableGrantRevision,
			StartDispatchRevision: scope.StartDispatchRevision, DispatchAdmittedAtUnixNano: scope.DispatchAdmittedAt.UnixNano(),
		},
		Assignment: assignment, Original: encodePostgresOriginalRecoveryFence(original),
	}
	if _, _, _, err := OpenInterruptedPostgresOriginalRecoveryDelivery(wire, scope.Replacement); err != nil {
		return nil, err
	}
	return proto.CloneOf(wire), nil
}

func OpenInterruptedPostgresOriginalRecoveryDelivery(
	wire *agentpb.BackingChangePostgresOriginalRecoveryDelivery, authenticated workexecution.Identity,
) (InterruptedPostgresOriginalRecoveryScope, BoundBackingChange, PostgresOriginalRecoveryFence, error) {
	var noScope InterruptedPostgresOriginalRecoveryScope
	var noAssignment BoundBackingChange
	var noOriginal PostgresOriginalRecoveryFence
	if wire == nil || RejectUnknown(wire) != nil {
		return noScope, noAssignment, noOriginal, invalidBackingChangeDelivery()
	}
	scope, err := openInterruptedPostgresOriginalRecoveryScope(wire.GetScope(), authenticated)
	if err != nil {
		return noScope, noAssignment, noOriginal, err
	}
	bound, err := OpenBackingChangeAssignment(wire.GetAssignment(), scope.Forward.Executor)
	if err != nil {
		return noScope, noAssignment, noOriginal, err
	}
	progress := bound.Cutover
	original, err := decodePostgresOriginalRecoveryFence(wire.GetOriginal())
	if err != nil || bound.Plan.Mode != backingchange.Direct || bound.Prior == nil ||
		bound.Prior.Target.Engine != backingchange.Postgres ||
		!workexecution.SameAssignment(bound.Attempt, scope.Forward) ||
		len(progress.Receipts) != 3 ||
		progress.Pending == nil ||
		progress.Pending.Step != backingchange.EnableCandidate ||
		progress.Pending.Sequence != 4 ||
		scope.EnableGrantRevision != bound.PendingGrantRevision ||
		bound.VerifiedPostgresCandidate == nil ||
		bound.StartedPostgresCandidate != nil ||
		original.ContainerID != bound.Prior.Target.ContainerID ||
		!original.StartedAt.Equal(bound.Prior.Target.StartedAt) ||
		original.FinishedAt.After(scope.DispatchAdmittedAt) ||
		original.ContainerID == bound.VerifiedPostgresCandidate.ContainerID ||
		original.Data == (backingchange.PostgresStorageIdentity{
			Device: bound.VerifiedPostgresCandidate.DataDevice, Inode: bound.VerifiedPostgresCandidate.DataInode,
		}) {
		return noScope, noAssignment, noOriginal, invalidBackingChangeDelivery()
	}
	if grant := wire.GetRetirement(); grant != nil {
		if _, err := OpenInterruptedPostgresOriginalRetirementGrant(grant, scope); err != nil || grant.GetDispatch() {
			return noScope, noAssignment, noOriginal, invalidBackingChangeDelivery()
		}
	}
	if restart := wire.GetRestart(); restart != nil {
		if wire.GetRetirement() != nil {
			return noScope, noAssignment, noOriginal, invalidBackingChangeDelivery()
		}
		if _, err := OpenInterruptedPostgresOriginalRestartDelivery(restart, wire.GetScope(), bound, original, authenticated); err != nil {
			return noScope, noAssignment, noOriginal, err
		}
	}
	return scope, bound, original, nil
}

func (scope InterruptedPostgresOriginalRecoveryScope) valid(authenticated workexecution.Identity) bool {
	forward := scope.Forward
	return authenticated.Validate() == nil && authenticated.Executor == workexecution.Agent &&
		authenticated == scope.Replacement &&
		forward.Validate() == nil &&
		forward.Direction == workexecution.Forward &&
		forward.Executor.Executor == workexecution.Agent &&
		forward.Executor.HostID == authenticated.HostID &&
		forward.Executor.Generation < authenticated.Generation &&
		forward.StartedAt != nil &&
		postgresRollbackWireInstant(*forward.StartedAt) &&
		postgresRollbackWireInstant(scope.DispatchAdmittedAt) &&
		!scope.DispatchAdmittedAt.Before(*forward.StartedAt) &&
		scope.DispatchAdmittedAt.Before(forward.Deadline) &&
		scope.FenceRevision > 0 &&
		scope.FenceRevision < scope.FinalDataRevision &&
		scope.FinalDataRevision < scope.EnableGrantRevision &&
		scope.EnableGrantRevision < scope.StartDispatchRevision
}

func openInterruptedPostgresOriginalRecoveryScope(wire *agentpb.BackingChangePostgresOriginalRecoveryScope,
	authenticated workexecution.Identity,
) (InterruptedPostgresOriginalRecoveryScope, error) {
	var zero InterruptedPostgresOriginalRecoveryScope
	if wire == nil || RejectUnknown(wire) != nil {
		return zero, invalidBackingChangeDelivery()
	}
	forward, err := workexecution.DecodeAgentAttempt(wire.GetForward(), rollbackEchoIdentity(wire.GetForward()))
	if err != nil {
		return zero, err
	}
	started := time.Unix(0, wire.GetForwardStartedAtUnixNano()).UTC()
	forward.StartedAt = &started
	scope := InterruptedPostgresOriginalRecoveryScope{
		Forward:               forward,
		Replacement:           postgresOriginalRecoveryReplacement(wire),
		FenceRevision:         wire.GetFenceRevision(),
		FinalDataRevision:     wire.GetFinalDataRevision(),
		EnableGrantRevision:   wire.GetEnableGrantRevision(),
		StartDispatchRevision: wire.GetStartDispatchRevision(),
		DispatchAdmittedAt:    time.Unix(0, wire.GetDispatchAdmittedAtUnixNano()).UTC(),
	}
	if !scope.valid(authenticated) {
		return zero, invalidBackingChangeDelivery()
	}
	return scope, nil
}

func postgresOriginalRecoveryReplacement(
	wire *agentpb.BackingChangePostgresOriginalRecoveryScope,
) workexecution.Identity {
	return workexecution.Identity{Executor: workexecution.Agent,
		HostID: wire.GetReplacementHostId(), AgentID: wire.GetReplacementAgentId(), Generation: wire.GetReplacementGeneration()}
}

func (fence PostgresOriginalRecoveryFence) valid() bool {
	return backupCheckpointHexID(fence.ContainerID) && postgresRollbackWireInstant(fence.StartedAt) &&
		postgresRollbackWireInstant(fence.FinishedAt) && fence.FinishedAt.After(fence.StartedAt) && fence.Data.Valid()
}

func encodePostgresOriginalRecoveryFence(
	fence PostgresOriginalRecoveryFence,
) *agentpb.BackingChangePostgresFencedRuntime {
	exit := int32(0)
	return &agentpb.BackingChangePostgresFencedRuntime{
		ContainerId:        fence.ContainerID,
		StartedAtUnixNano:  fence.StartedAt.UnixNano(),
		FinishedAtUnixNano: fence.FinishedAt.UnixNano(),
		RestartDisabled:    true,
		ExitCode:           &exit,
		DataDevice:         fence.Data.Device,
		DataInode:          fence.Data.Inode,
	}
}

func decodePostgresOriginalRecoveryFence(
	wire *agentpb.BackingChangePostgresFencedRuntime,
) (PostgresOriginalRecoveryFence, error) {
	if wire == nil || !wire.GetRestartDisabled() || wire.ExitCode == nil || wire.GetExitCode() != 0 {
		return PostgresOriginalRecoveryFence{}, invalidBackingChangeDelivery()
	}
	fence := PostgresOriginalRecoveryFence{ContainerID: wire.GetContainerId(),
		StartedAt: time.Unix(0, wire.GetStartedAtUnixNano()).
			UTC(),
		FinishedAt: time.Unix(0, wire.GetFinishedAtUnixNano()).UTC(),
		Data:       backingchange.PostgresStorageIdentity{Device: wire.GetDataDevice(), Inode: wire.GetDataInode()}}
	if !fence.valid() {
		return PostgresOriginalRecoveryFence{}, invalidBackingChangeDelivery()
	}
	return fence, nil
}

func EncodeInterruptedPostgresOriginalRecoveryReport(
	scope *agentpb.BackingChangePostgresOriginalRecoveryScope, observed InterruptedPostgresOriginalRecoveryObservation,
) (*agentpb.BackingChangePostgresOriginalRecoveryReport, error) {
	if !postgresRollbackWireInstant(observed.ObservedAt) {
		return nil, invalidBackingChangeDelivery()
	}
	report := &agentpb.BackingChangePostgresOriginalRecoveryReport{Scope: proto.CloneOf(scope),
		Original: encodePostgresOriginalRecoveryFence(
			observed.Original,
		), Candidate: EncodeDormantBackingCandidate(observed.Candidate),
		CandidateNeverStarted: observed.CandidateNeverStarted, CandidateRestartPolicy: observed.CandidateRestartPolicy,
		CandidateEndpointAbsent: observed.CandidateEndpointAbsent, ObservedAtUnixNano: observed.ObservedAt.UnixNano()}
	if _, _, err := OpenInterruptedPostgresOriginalRecoveryReport(report, postgresOriginalRecoveryReplacement(scope)); err != nil {
		return nil, err
	}
	return report, nil
}

func OpenInterruptedPostgresOriginalRecoveryReport(
	wire *agentpb.BackingChangePostgresOriginalRecoveryReport, authenticated workexecution.Identity,
) (InterruptedPostgresOriginalRecoveryScope, InterruptedPostgresOriginalRecoveryObservation, error) {
	var noScope InterruptedPostgresOriginalRecoveryScope
	var noObservation InterruptedPostgresOriginalRecoveryObservation
	if wire == nil || RejectUnknown(wire) != nil {
		return noScope, noObservation, invalidBackingChangeDelivery()
	}
	scope, err := openInterruptedPostgresOriginalRecoveryScope(wire.GetScope(), authenticated)
	if err != nil {
		return noScope, noObservation, err
	}
	original, err := decodePostgresOriginalRecoveryFence(wire.GetOriginal())
	if err != nil {
		return noScope, noObservation, err
	}
	candidate, err := DecodeDormantBackingCandidate(wire.GetCandidate())
	if err != nil {
		return noScope, noObservation, err
	}
	at := time.Unix(0, wire.GetObservedAtUnixNano()).UTC()
	policy := wire.GetCandidateRestartPolicy()
	if !wire.GetCandidateNeverStarted() || !wire.GetCandidateEndpointAbsent() ||
		(policy != "no" && policy != "unless-stopped") || !postgresRollbackWireInstant(at) ||
		at.Before(scope.DispatchAdmittedAt) || original.FinishedAt.After(scope.DispatchAdmittedAt) ||
		original.ContainerID == candidate.ContainerID ||
		original.Data == (backingchange.PostgresStorageIdentity{Device: candidate.DataDevice, Inode: candidate.DataInode}) {
		return noScope, noObservation, invalidBackingChangeDelivery()
	}
	return scope, InterruptedPostgresOriginalRecoveryObservation{Original: original, Candidate: candidate,
		CandidateNeverStarted: true, CandidateRestartPolicy: policy, CandidateEndpointAbsent: true, ObservedAt: at}, nil
}

func EncodeInterruptedPostgresOriginalRecoveryAck(report *agentpb.BackingChangePostgresOriginalRecoveryReport,
	revision int64,
) (*agentpb.BackingChangePostgresOriginalRecoveryAck, error) {
	scope := report.GetScope()
	if _, _, err := OpenInterruptedPostgresOriginalRecoveryReport(report, postgresOriginalRecoveryReplacement(scope)); err != nil {
		return nil, err
	}
	if revision <= scope.GetStartDispatchRevision() {
		return nil, invalidBackingChangeDelivery()
	}
	return &agentpb.BackingChangePostgresOriginalRecoveryAck{
		Scope:              proto.CloneOf(scope),
		InspectionRevision: revision,
	}, nil
}

func OpenInterruptedPostgresOriginalRecoveryAck(ack *agentpb.BackingChangePostgresOriginalRecoveryAck,
	expected *agentpb.BackingChangePostgresOriginalRecoveryScope, authenticated workexecution.Identity,
) (int64, error) {
	if ack == nil || RejectUnknown(ack) != nil || !proto.Equal(ack.GetScope(), expected) {
		return 0, invalidBackingChangeDelivery()
	}
	scope, err := openInterruptedPostgresOriginalRecoveryScope(expected, authenticated)
	if err != nil || ack.GetInspectionRevision() <= scope.StartDispatchRevision {
		return 0, invalidBackingChangeDelivery()
	}
	if wire := ack.GetRetirement(); wire != nil {
		grant, err := OpenInterruptedPostgresOriginalRetirementGrant(wire, scope)
		if err != nil || grant.InspectionRevision != ack.GetInspectionRevision() {
			return 0, invalidBackingChangeDelivery()
		}
	}
	return ack.GetInspectionRevision(), nil
}

func ClearInterruptedPostgresOriginalRecoveryDelivery(wire *agentpb.BackingChangePostgresOriginalRecoveryDelivery) {
	ClearInterruptedPostgresOriginalRestartDelivery(wire.GetRestart())
	if assignment := wire.GetAssignment(); assignment != nil {
		clear(assignment.GetRestoreArtifact())
		clear(assignment.GetRuntimeInput())
		clear(assignment.GetPriorRuntimeInput())
		clear(assignment.GetPriorAbsenceInput())
		wire.Assignment = nil
	}
}

func ClearInterruptedPostgresOriginalRestartDelivery(wire *agentpb.BackingChangePostgresOriginalRestartDelivery) {
	clear(wire.GetOriginalAppliedArtifact())
}
