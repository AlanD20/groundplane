package executionplan

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type InterruptedDirectPostgresScope struct {
	Forward       workexecution.Attempt
	Replacement   workexecution.Identity
	EnableGrant   int64
	StartDispatch int64
	EndpointGrant int64
	AdmittedAt    time.Time
	Original      PostgresOriginalRecoveryFence
}

func (scope InterruptedDirectPostgresScope) encode() (*agentpb.BackingChangeDirectPostgresInterruptedScope, error) {
	if !scope.valid(scope.Replacement) {
		return nil, invalidBackingChangeDelivery()
	}
	forward, err := workexecution.EncodeAgentAttempt(scope.Forward)
	if err != nil {
		return nil, err
	}
	fence := PostgresRollbackFencedRuntime{ContainerID: scope.Original.ContainerID, StartedAt: scope.Original.StartedAt,
		FinishedAt: scope.Original.FinishedAt, Storage: scope.Original.Data}
	return &agentpb.BackingChangeDirectPostgresInterruptedScope{Forward: forward,
		ForwardStartedAtUnixNano: scope.Forward.StartedAt.UnixNano(), ReplacementHostId: scope.Replacement.HostID,
		ReplacementAgentId: scope.Replacement.AgentID, ReplacementGeneration: scope.Replacement.Generation,
		EnableGrantRevision: scope.EnableGrant, StartDispatchRevision: scope.StartDispatch, EndpointObservationGrantRevision: scope.EndpointGrant,
		AdmittedAtUnixNano: scope.AdmittedAt.UnixNano(), Fence: encodePostgresRollbackFence(fence)}, nil
}

func openInterruptedDirectPostgresScope(wire *agentpb.BackingChangeDirectPostgresInterruptedScope,
	identity workexecution.Identity,
) (InterruptedDirectPostgresScope, error) {
	var zero InterruptedDirectPostgresScope
	if wire == nil || RejectUnknown(wire) != nil {
		return zero, invalidBackingChangeDelivery()
	}
	forward, err := workexecution.DecodeAgentAttempt(wire.GetForward(), rollbackEchoIdentity(wire.GetForward()))
	if err != nil {
		return zero, err
	}
	startedAt := time.Unix(0, wire.GetForwardStartedAtUnixNano()).UTC()
	forward.StartedAt = &startedAt
	fence, err := decodePostgresRollbackFence(wire.GetFence())
	scope := InterruptedDirectPostgresScope{
		Forward: forward,
		Replacement: workexecution.Identity{Executor: workexecution.Agent,
			HostID: wire.GetReplacementHostId(), AgentID: wire.GetReplacementAgentId(), Generation: wire.GetReplacementGeneration()},
		EnableGrant:   wire.GetEnableGrantRevision(),
		StartDispatch: wire.GetStartDispatchRevision(),
		EndpointGrant: wire.GetEndpointObservationGrantRevision(),
		AdmittedAt:    time.Unix(0, wire.GetAdmittedAtUnixNano()).UTC(),
		Original: PostgresOriginalRecoveryFence{
			ContainerID: fence.ContainerID, StartedAt: fence.StartedAt, FinishedAt: fence.FinishedAt, Data: fence.Storage},
	}
	if err != nil || !scope.valid(identity) {
		return zero, invalidBackingChangeDelivery()
	}
	return scope, nil
}

func (scope InterruptedDirectPostgresScope) valid(identity workexecution.Identity) bool {
	forward := scope.Forward
	return identity == scope.Replacement && identity.Validate() == nil && identity.Executor == workexecution.Agent &&
		forward.Validate() == nil && forward.Direction == workexecution.Forward && forward.Executor.Executor == workexecution.Agent &&
		forward.Executor.HostID == identity.HostID && forward.Executor.Generation < identity.Generation && forward.StartedAt != nil &&
		forward.FinishedAt == nil && postgresRollbackWireInstant(*forward.StartedAt) && scope.Original.valid() &&
		scope.EnableGrant > 0 && scope.StartDispatch > scope.EnableGrant && (scope.EndpointGrant == 0 || scope.EndpointGrant > scope.StartDispatch) &&
		validManagedEndpointTimestamp(scope.AdmittedAt, forward) && !scope.AdmittedAt.Before(*forward.StartedAt) &&
		!scope.Original.FinishedAt.After(scope.AdmittedAt)
}

func (scope InterruptedDirectPostgresScope) matches(
	started StartedBackingPostgresCandidate,
	observedAt time.Time,
) bool {
	return started.Validate() == nil && started.StartedAt.Location() == time.UTC &&
		!started.StartedAt.Before(scope.AdmittedAt) && started.StartedAt.Before(scope.Forward.Deadline) &&
		started.StartedAt.After(
			scope.Original.FinishedAt,
		) && started.Prepared.ContainerID != scope.Original.ContainerID &&
		(started.Prepared.DataDevice != scope.Original.Data.Device || started.Prepared.DataInode != scope.Original.Data.Inode) &&
		postgresRollbackWireInstant(
			observedAt,
		) && observedAt.Location() == time.UTC && !observedAt.Before(started.StartedAt)
}

func EncodeInterruptedDirectPostgresDelivery(
	scope InterruptedDirectPostgresScope,
	assignment *agentpb.BackingChangeAssignment,
) (*agentpb.BackingChangeDirectPostgresInterruptedDelivery, error) {
	wire, err := scope.encode()
	if err != nil {
		return nil, err
	}
	delivery := &agentpb.BackingChangeDirectPostgresInterruptedDelivery{Scope: wire, Assignment: assignment}
	if _, _, err := OpenInterruptedDirectPostgresDelivery(delivery, scope.Replacement); err != nil {
		return nil, err
	}
	return proto.CloneOf(delivery), nil
}

func OpenInterruptedDirectPostgresDelivery(
	wire *agentpb.BackingChangeDirectPostgresInterruptedDelivery,
	identity workexecution.Identity,
) (InterruptedDirectPostgresScope, BoundBackingChange, error) {
	var zero InterruptedDirectPostgresScope
	var noAssignment BoundBackingChange
	if wire == nil || RejectUnknown(wire) != nil {
		return zero, noAssignment, invalidBackingChangeDelivery()
	}
	scope, err := openInterruptedDirectPostgresScope(wire.GetScope(), identity)
	if err != nil || scope.EndpointGrant == 0 {
		return zero, noAssignment, invalidBackingChangeDelivery()
	}
	bound, err := OpenBackingChangeAssignment(wire.GetAssignment(), scope.Forward.Executor)
	if err != nil || !workexecution.SameAssignment(bound.Attempt, scope.Forward) ||
		bound.Plan.Operation != backingchange.ReplaceWithDatabase ||
		bound.Plan.Mode != backingchange.Direct ||
		bound.Prior == nil ||
		bound.Prior.Target.Engine != backingchange.Postgres ||
		bound.Prior.Target.ContainerID != scope.Original.ContainerID ||
		!bound.Prior.Target.StartedAt.Equal(scope.Original.StartedAt) ||
		bound.PendingGrantRevision != scope.EndpointGrant ||
		bound.StartedPostgresDispatchRevision != scope.StartDispatch ||
		len(bound.Cutover.Receipts) != 4 ||
		bound.Cutover.Pending == nil ||
		bound.Cutover.Pending.Step != backingchange.SwitchEndpoint ||
		bound.Cutover.Pending.Sequence != 5 ||
		bound.StartedPostgresCandidate == nil ||
		bound.VerifiedPostgresCandidate == nil ||
		bound.StartedPostgresCandidate.Prepared != *bound.VerifiedPostgresCandidate ||
		!scope.matches(*bound.StartedPostgresCandidate, bound.StartedPostgresCandidate.StartedAt) {
		return zero, noAssignment, invalidBackingChangeDelivery()
	}
	bound.Attempt = scope.Forward
	return scope, bound, nil
}

func EncodeInterruptedDirectPostgresReport(
	scope InterruptedDirectPostgresScope,
	started StartedBackingPostgresCandidate,
	observedAt time.Time,
) (*agentpb.BackingChangeDirectPostgresInterruptedReport, error) {
	wire, err := scope.encode()
	if err != nil || !scope.matches(started, observedAt) {
		return nil, invalidBackingChangeDelivery()
	}
	return &agentpb.BackingChangeDirectPostgresInterruptedReport{Scope: wire,
		Started: EncodeStartedBackingPostgresCandidate(started), ObservedAtUnixNano: observedAt.UnixNano()}, nil
}

func OpenInterruptedDirectPostgresReport(
	wire *agentpb.BackingChangeDirectPostgresInterruptedReport,
	identity workexecution.Identity,
) (InterruptedDirectPostgresScope, StartedBackingPostgresCandidate, time.Time, error) {
	var zero InterruptedDirectPostgresScope
	var noStarted StartedBackingPostgresCandidate
	if wire == nil || RejectUnknown(wire) != nil {
		return zero, noStarted, time.Time{}, invalidBackingChangeDelivery()
	}
	scope, err := openInterruptedDirectPostgresScope(wire.GetScope(), identity)
	started, startedErr := DecodeStartedBackingPostgresCandidate(wire.GetStarted())
	observedAt := time.Unix(0, wire.GetObservedAtUnixNano()).UTC()
	if err != nil || startedErr != nil || !scope.matches(started, observedAt) {
		return zero, noStarted, time.Time{}, invalidBackingChangeDelivery()
	}
	return scope, started, observedAt, nil
}

func ClearInterruptedDirectPostgresDelivery(wire *agentpb.BackingChangeDirectPostgresInterruptedDelivery) {
	if assignment := wire.GetAssignment(); assignment != nil {
		clear(assignment.GetRestoreArtifact())
		clear(assignment.GetRuntimeInput())
		clear(assignment.GetPriorRuntimeInput())
		clear(assignment.GetPriorAbsenceInput())
		wire.Assignment = nil
	}
}

func EncodeInterruptedDirectPostgresReceipt(receipt backingchange.Receipt) ([]byte, error) {
	return encodeManagedEndpointJSON(receipt)
}

func OpenInterruptedDirectPostgresAck(ack *agentpb.BackingChangeDirectPostgresInterruptedAck,
	accepted *agentpb.BackingChangeDirectPostgresInterruptedReport, identity workexecution.Identity,
) (backingchange.Receipt, error) {
	var zero backingchange.Receipt
	if ack == nil || accepted == nil || RejectUnknown(ack) != nil || !proto.Equal(ack.GetAccepted(), accepted) {
		return zero, invalidBackingChangeDelivery()
	}
	scope, started, _, err := OpenInterruptedDirectPostgresReport(accepted, identity)
	receipt, receiptErr := decodeManagedEndpointJSON[backingchange.Receipt](ack.GetReceipt())
	target, targetErr := started.Prepared.Generation()
	step, sequence, grant := backingchange.EnableCandidate, uint64(4), scope.StartDispatch
	if scope.EndpointGrant > 0 {
		step, sequence, grant = backingchange.SwitchEndpoint, 5, scope.EndpointGrant
	}
	effect := receipt.Effect
	if err != nil || receiptErr != nil || targetErr != nil || ack.GetReceiptRevision() <= grant ||
		effect.Plan != scope.Forward.Input || effect.Step != step || effect.Sequence != sequence || effect.Target != target ||
		effect.EndpointEpoch != 0 || !validManagedEndpointReference(scope.Forward, effect.After) ||
		effect.CandidateInput != (workexecution.Input{}) || effect.FinalCommit != (workexecution.Input{}) ||
		receipt.Observed != target || receipt.ObservedEndpointEpoch != 0 || receipt.FinalCommit != (workexecution.Input{}) ||
		!validManagedEndpointReference(scope.Forward, receipt.Proof) || receipt.Proof == effect.After {
		return zero, invalidBackingChangeDelivery()
	}
	if next := ack.GetEndpointDelivery(); next != nil {
		endpoint, bound, err := OpenInterruptedDirectPostgresDelivery(next, identity)
		if err != nil || scope.EndpointGrant != 0 || !workexecution.SameAssignment(endpoint.Forward, scope.Forward) ||
			!endpoint.Forward.StartedAt.Equal(*scope.Forward.StartedAt) || endpoint.EnableGrant != scope.EnableGrant ||
			endpoint.StartDispatch != scope.StartDispatch || endpoint.Original != scope.Original || !endpoint.AdmittedAt.Equal(scope.AdmittedAt) ||
			endpoint.EndpointGrant <= ack.GetReceiptRevision() || *bound.StartedPostgresCandidate != started || bound.Cutover.Receipts[3] != receipt {
			return zero, invalidBackingChangeDelivery()
		}
	}
	if next := ack.GetServingDelivery(); next != nil {
		serving, assignment, err := OpenInterruptedPostgresServingDelivery(next, identity)
		if err != nil || scope.EndpointGrant == 0 || !workexecution.SameAssignment(serving.Forward, scope.Forward) ||
			!serving.Forward.StartedAt.Equal(
				*scope.Forward.StartedAt,
			) || serving.DispatchRevision != scope.StartDispatch ||
			serving.Candidate != started || serving.GrantRevision <= ack.GetReceiptRevision() {
			return zero, invalidBackingChangeDelivery()
		}
		bound, err := OpenBackingChangeAssignment(assignment, serving.Forward.Executor)
		if err != nil || bound.Plan.Mode != backingchange.Direct || len(bound.Cutover.Receipts) != 5 ||
			bound.Cutover.Receipts[4] != receipt {
			return zero, invalidBackingChangeDelivery()
		}
	}
	return receipt, nil
}
