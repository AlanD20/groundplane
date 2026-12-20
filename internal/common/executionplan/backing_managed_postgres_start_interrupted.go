package executionplan

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// InterruptedManagedPostgresStartScope authorizes only readback of an
// already-dispatched Start, on the same host by its replacement Agent.
type InterruptedManagedPostgresStartScope struct {
	Forward          workexecution.Attempt
	Replacement      workexecution.Identity
	GrantRevision    int64
	DispatchRevision int64
	AdmittedAt       time.Time
	Fence            PostgresRollbackFencedRuntime
	PriorAbsence     workexecution.Input
}

func EncodeInterruptedManagedPostgresStartDelivery(scope InterruptedManagedPostgresStartScope,
	assignment *agentpb.BackingChangeAssignment,
) (*agentpb.BackingChangeManagedPostgresStartInterruptedDelivery, error) {
	if _, err := openInterruptedManagedPostgresStartAssignment(scope, scope.Replacement, assignment); err != nil {
		return nil, err
	}
	forward, err := workexecution.EncodeAgentAttempt(scope.Forward)
	if err != nil {
		return nil, err
	}
	wire := &agentpb.BackingChangeManagedPostgresStartInterruptedScope{
		Forward: forward, ForwardStartedAtUnixNano: scope.Forward.StartedAt.UnixNano(),
		ReplacementHostId: scope.Replacement.HostID, ReplacementAgentId: scope.Replacement.AgentID,
		ReplacementGeneration: scope.Replacement.Generation, GrantRevision: scope.GrantRevision,
		DispatchRevision: scope.DispatchRevision, AdmittedAtUnixNano: scope.AdmittedAt.UnixNano(),
	}
	if scope.PriorAbsence == (workexecution.Input{}) {
		wire.Fence = encodePostgresRollbackFence(scope.Fence)
	} else {
		wire.PriorAbsence = encodeManagedAdoptionInput(scope.PriorAbsence)
	}
	return &agentpb.BackingChangeManagedPostgresStartInterruptedDelivery{
		Scope:      wire,
		Assignment: proto.CloneOf(assignment),
	}, nil
}

func OpenInterruptedManagedPostgresStartDelivery(wire *agentpb.BackingChangeManagedPostgresStartInterruptedDelivery,
	authenticated workexecution.Identity,
) (InterruptedManagedPostgresStartScope, *agentpb.BackingChangeAssignment, BoundBackingChange, error) {
	if wire == nil || RejectUnknown(wire) != nil {
		return InterruptedManagedPostgresStartScope{}, nil, BoundBackingChange{}, invalidBackingChangeDelivery()
	}
	scope, err := openInterruptedManagedPostgresStartScope(wire.GetScope(), authenticated)
	if err != nil {
		return InterruptedManagedPostgresStartScope{}, nil, BoundBackingChange{}, err
	}
	bound, err := openInterruptedManagedPostgresStartAssignment(scope, authenticated, wire.GetAssignment())
	if err != nil {
		return InterruptedManagedPostgresStartScope{}, nil, BoundBackingChange{}, err
	}
	return scope, wire.GetAssignment(), bound, nil
}

func openInterruptedManagedPostgresStartAssignment(
	scope InterruptedManagedPostgresStartScope,
	authenticated workexecution.Identity,
	assignment *agentpb.BackingChangeAssignment,
) (BoundBackingChange, error) {
	if !scope.valid(authenticated) {
		return BoundBackingChange{}, invalidBackingChangeDelivery()
	}
	bound, err := OpenBackingChangeAssignment(assignment, scope.Forward.Executor)
	if err != nil {
		return BoundBackingChange{}, err
	}
	if !scope.matchesAssignment(bound) {
		return BoundBackingChange{}, invalidBackingChangeDelivery()
	}
	bound.Attempt = scope.Forward
	return bound, nil
}

func EncodeInterruptedManagedPostgresStartReport(wire *agentpb.BackingChangeManagedPostgresStartInterruptedScope,
	started StartedBackingPostgresCandidate, observedAt time.Time,
) (*agentpb.BackingChangeManagedPostgresStartInterruptedReport, error) {
	scope, err := openInterruptedManagedPostgresStartScope(wire, interruptedManagedPostgresStartIdentity(wire))
	if err != nil || !scope.matchesReport(started, observedAt) {
		return nil, invalidBackingChangeDelivery()
	}
	return &agentpb.BackingChangeManagedPostgresStartInterruptedReport{Scope: proto.CloneOf(wire),
		Started: EncodeStartedBackingPostgresCandidate(started), ObservedAtUnixNano: observedAt.UnixNano()}, nil
}

func OpenInterruptedManagedPostgresStartReport(wire *agentpb.BackingChangeManagedPostgresStartInterruptedReport,
	authenticated workexecution.Identity,
) (InterruptedManagedPostgresStartScope, StartedBackingPostgresCandidate, time.Time, error) {
	var zero InterruptedManagedPostgresStartScope
	if wire == nil || wire.GetNeverStarted() != nil || RejectUnknown(wire) != nil {
		return zero, StartedBackingPostgresCandidate{}, time.Time{}, invalidBackingChangeDelivery()
	}
	scope, err := openInterruptedManagedPostgresStartScope(wire.GetScope(), authenticated)
	started, startedErr := DecodeStartedBackingPostgresCandidate(wire.GetStarted())
	observedAt := time.Unix(0, wire.GetObservedAtUnixNano()).UTC()
	if err != nil || startedErr != nil || !scope.matchesReport(started, observedAt) {
		return zero, StartedBackingPostgresCandidate{}, time.Time{}, invalidBackingChangeDelivery()
	}
	return scope, started, observedAt, nil
}

func EncodeInterruptedManagedPostgresNeverStartedReport(wire *agentpb.BackingChangeManagedPostgresStartInterruptedScope,
	candidate DormantBackingCandidate, observedAt time.Time,
) (*agentpb.BackingChangeManagedPostgresStartInterruptedReport, error) {
	result := &agentpb.BackingChangeManagedPostgresStartInterruptedReport{Scope: proto.CloneOf(wire),
		NeverStarted: EncodeDormantBackingCandidate(candidate), ObservedAtUnixNano: observedAt.UnixNano()}
	if _, _, _, err := OpenInterruptedManagedPostgresNeverStartedReport(result, interruptedManagedPostgresStartIdentity(wire)); err != nil {
		return nil, err
	}
	return result, nil
}

func OpenInterruptedManagedPostgresNeverStartedReport(wire *agentpb.BackingChangeManagedPostgresStartInterruptedReport,
	authenticated workexecution.Identity,
) (InterruptedManagedPostgresStartScope, DormantBackingCandidate, time.Time, error) {
	var noScope InterruptedManagedPostgresStartScope
	var noCandidate DormantBackingCandidate
	if wire == nil || wire.GetStarted() != nil || wire.GetNeverStarted() == nil || RejectUnknown(wire) != nil {
		return noScope, noCandidate, time.Time{}, invalidBackingChangeDelivery()
	}
	scope, err := openInterruptedManagedPostgresStartScope(wire.GetScope(), authenticated)
	candidate, candidateErr := DecodeDormantBackingCandidate(wire.GetNeverStarted())
	observedAt := time.Unix(0, wire.GetObservedAtUnixNano()).UTC()
	if err != nil || candidateErr != nil || scope.PriorAbsence == (workexecution.Input{}) ||
		!postgresRollbackWireInstant(observedAt) || observedAt.Before(scope.Forward.Deadline) {
		return noScope, noCandidate, time.Time{}, invalidBackingChangeDelivery()
	}
	return scope, candidate, observedAt, nil
}

// ValidateInterruptedManagedPostgresStartReport binds the observed candidate
// to the same sealed assignment the Controller admitted for the replacement.
func ValidateInterruptedManagedPostgresStartReport(scope InterruptedManagedPostgresStartScope, bound BoundBackingChange,
	started StartedBackingPostgresCandidate, observedAt time.Time,
) error {
	if !scope.valid(scope.Replacement) || !scope.matchesAssignment(bound) ||
		!scope.matchesReport(started, observedAt) ||
		started.Prepared != *bound.VerifiedPostgresCandidate ||
		ValidateManagedPostgresCandidateNetwork(started, *bound.ManagedEndpoint) != nil ||
		started.EndpointID == bound.ManagedPostgresPriorTopology().PrimaryEndpointID ||
		started.EndpointID == bound.ManagedPostgresPriorTopology().ProxyUpstreamEndpointID {
		return invalidBackingChangeDelivery()
	}
	return nil
}

func EncodeInterruptedManagedPostgresStartAck(report *agentpb.BackingChangeManagedPostgresStartInterruptedReport,
	receipt backingchange.Receipt, revision int64,
) (*agentpb.BackingChangeManagedPostgresStartInterruptedAck, error) {
	raw, err := encodeManagedEndpointJSON(receipt)
	if err != nil {
		return nil, err
	}
	wire := &agentpb.BackingChangeManagedPostgresStartInterruptedAck{
		Accepted: proto.CloneOf(report), Receipt: raw, ReceiptRevision: revision,
	}
	if _, _, err := OpenInterruptedManagedPostgresStartAck(wire, report, interruptedManagedPostgresStartIdentity(report.GetScope())); err != nil {
		return nil, err
	}
	return wire, nil
}

func OpenInterruptedManagedPostgresStartAck(wire *agentpb.BackingChangeManagedPostgresStartInterruptedAck,
	expectedReport *agentpb.BackingChangeManagedPostgresStartInterruptedReport, identity workexecution.Identity,
) (backingchange.Receipt, int64, error) {
	var zero backingchange.Receipt
	if wire == nil || RejectUnknown(wire) != nil || !proto.Equal(wire.GetAccepted(), expectedReport) {
		return zero, 0, invalidBackingChangeDelivery()
	}
	if expectedReport.GetNeverStarted() != nil {
		scope, _, _, err := OpenInterruptedManagedPostgresNeverStartedReport(expectedReport, identity)
		if err != nil || len(wire.GetReceipt()) != 0 || wire.GetEndpointDelivery() != nil ||
			wire.GetReceiptRevision() <= scope.DispatchRevision {
			return zero, 0, invalidBackingChangeDelivery()
		}
		return zero, wire.GetReceiptRevision(), nil
	}
	scope, started, _, err := OpenInterruptedManagedPostgresStartReport(expectedReport, identity)
	receipt, receiptErr := decodeManagedEndpointJSON[backingchange.Receipt](wire.GetReceipt())
	target, targetErr := started.Prepared.Generation()
	effect := receipt.Effect
	if err != nil || receiptErr != nil || targetErr != nil || wire.GetReceiptRevision() <= scope.DispatchRevision ||
		effect.Plan != scope.Forward.Input || effect.Step != backingchange.EnableCandidate || effect.Sequence != 4 ||
		effect.Target != target || effect.EndpointEpoch != 0 || !validManagedEndpointReference(scope.Forward, effect.After) ||
		effect.CandidateInput != (workexecution.Input{}) || effect.FinalCommit != (workexecution.Input{}) ||
		receipt.Observed != target || receipt.ObservedEndpointEpoch != 0 || receipt.FinalCommit != (workexecution.Input{}) ||
		!validManagedEndpointReference(scope.Forward, receipt.Proof) || receipt.Proof == effect.After {
		return zero, 0, invalidBackingChangeDelivery()
	}
	if next := wire.GetEndpointDelivery(); next != nil {
		endpoint, assignment, err := OpenInterruptedManagedEndpointDelivery(next, identity)
		if err != nil || !workexecution.SameAssignment(endpoint.Forward, scope.Forward) ||
			!endpoint.Forward.StartedAt.Equal(*scope.Forward.StartedAt) || endpoint.Candidate != started ||
			endpoint.GrantRevision <= wire.GetReceiptRevision() {
			return zero, 0, invalidBackingChangeDelivery()
		}
		bound, err := OpenInterruptedManagedEndpointAssignment(endpoint, identity, assignment)
		if err != nil || bound.Cutover.Receipts[3] != receipt ||
			bound.StartedPostgresDispatchRevision != scope.DispatchRevision {
			return zero, 0, invalidBackingChangeDelivery()
		}
	}
	return receipt, wire.GetReceiptRevision(), nil
}

func ClearInterruptedManagedPostgresStartDelivery(wire *agentpb.BackingChangeManagedPostgresStartInterruptedDelivery) {
	if assignment := wire.GetAssignment(); assignment != nil {
		clear(assignment.GetRestoreArtifact())
		clear(assignment.GetRuntimeInput())
		clear(assignment.GetPriorRuntimeInput())
		clear(assignment.GetPriorAbsenceInput())
		wire.Assignment = nil
	}
}

func openInterruptedManagedPostgresStartScope(wire *agentpb.BackingChangeManagedPostgresStartInterruptedScope,
	authenticated workexecution.Identity,
) (InterruptedManagedPostgresStartScope, error) {
	var zero InterruptedManagedPostgresStartScope
	if wire == nil || RejectUnknown(wire) != nil {
		return zero, invalidBackingChangeDelivery()
	}
	forward, err := workexecution.DecodeAgentAttempt(wire.GetForward(), rollbackEchoIdentity(wire.GetForward()))
	if err != nil {
		return zero, err
	}
	startedAt := time.Unix(0, wire.GetForwardStartedAtUnixNano()).UTC()
	forward.StartedAt = &startedAt
	scope := InterruptedManagedPostgresStartScope{
		Forward:          forward,
		Replacement:      interruptedManagedPostgresStartIdentity(wire),
		GrantRevision:    wire.GetGrantRevision(),
		DispatchRevision: wire.GetDispatchRevision(),
		AdmittedAt:       time.Unix(0, wire.GetAdmittedAtUnixNano()).UTC(),
	}
	if absent := wire.GetPriorAbsence(); absent != nil {
		if wire.GetFence() != nil {
			return zero, invalidBackingChangeDelivery()
		}
		scope.PriorAbsence = managedEndpointInput(absent)
	} else {
		scope.Fence, err = decodePostgresRollbackFence(wire.GetFence())
	}
	if err != nil || !scope.valid(authenticated) {
		return zero, invalidBackingChangeDelivery()
	}
	return scope, nil
}

func interruptedManagedPostgresStartIdentity(
	wire *agentpb.BackingChangeManagedPostgresStartInterruptedScope,
) workexecution.Identity {
	return workexecution.Identity{Executor: workexecution.Agent, HostID: wire.GetReplacementHostId(),
		AgentID: wire.GetReplacementAgentId(), Generation: wire.GetReplacementGeneration()}
}

func (scope InterruptedManagedPostgresStartScope) valid(authenticated workexecution.Identity) bool {
	forward, replacement := scope.Forward, scope.Replacement
	return forward.Validate() == nil && forward.Direction == workexecution.Forward &&
		forward.Executor.Executor == workexecution.Agent &&
		forward.StartedAt != nil &&
		forward.FinishedAt == nil &&
		postgresRollbackWireInstant(*forward.StartedAt) &&
		forward.StartedAt.Location() == time.UTC &&
		replacement == authenticated &&
		replacement.Validate() == nil &&
		replacement.Executor == workexecution.Agent &&
		replacement.HostID == forward.Executor.HostID &&
		replacement.Generation > forward.Executor.Generation &&
		scope.GrantRevision > 0 &&
		scope.DispatchRevision > scope.GrantRevision &&
		validManagedEndpointTimestamp(scope.AdmittedAt, forward) &&
		!scope.AdmittedAt.Before(*forward.StartedAt) &&
		scope.validPredecessor()
}

func (scope InterruptedManagedPostgresStartScope) validPredecessor() bool {
	if scope.PriorAbsence != (workexecution.Input{}) {
		return scope.Fence == (PostgresRollbackFencedRuntime{}) && scope.PriorAbsence.Validate() == nil &&
			scope.PriorAbsence != scope.Forward.Input
	}
	return scope.Fence.valid() && scope.Fence.StartedAt.Location() == time.UTC &&
		scope.Fence.FinishedAt.Location() == time.UTC &&
		!scope.Fence.FinishedAt.After(scope.AdmittedAt)
}

func (scope InterruptedManagedPostgresStartScope) matchesAssignment(bound BoundBackingChange) bool {
	pending := bound.Cutover.Pending
	return workexecution.SameAssignment(bound.Attempt, scope.Forward) &&
		(bound.Attempt.StartedAt == nil || bound.Attempt.StartedAt.Equal(*scope.Forward.StartedAt)) &&
		bound.Plan.Mode == backingchange.Managed && ValidatePostgresBackingRestoreArtifact(bound.Plan, bound.Artifact) == nil &&
		bound.ManagedEndpoint != nil && bound.PendingGrantRevision == scope.GrantRevision &&
		len(bound.Cutover.Receipts) == 3 && pending != nil && pending.Step == backingchange.EnableCandidate &&
		bound.VerifiedPostgresCandidate != nil && bound.StartedPostgresCandidate == nil &&
		bound.StartedPostgresDispatchRevision == 0 && scope.matchesPredecessor(bound)
}

func (scope InterruptedManagedPostgresStartScope) matchesPredecessor(bound BoundBackingChange) bool {
	if bound.Plan.PriorAbsence != nil {
		return bound.ManagedPredecessor == nil && bound.ManagedPredecessorAbsence != nil &&
			scope.PriorAbsence == *bound.Plan.PriorAbsence && scope.PriorAbsence == bound.ManagedEndpoint.OriginalAbsence
	}
	original := bound.ManagedPredecessor
	return original != nil && bound.ManagedPredecessorAbsence == nil && scope.PriorAbsence == (workexecution.Input{}) &&
		original.Primary.ContainerID == scope.Fence.ContainerID && original.Primary.StartedAt.Equal(scope.Fence.StartedAt) &&
		original.PrimaryStorage == scope.Fence.Storage
}

func (scope InterruptedManagedPostgresStartScope) matchesReport(
	started StartedBackingPostgresCandidate,
	observedAt time.Time,
) bool {
	return started.Validate() == nil && started.StartedAt.Location() == time.UTC &&
		!started.StartedAt.Before(scope.AdmittedAt) && started.StartedAt.Before(scope.Forward.Deadline) &&
		started.Prepared.ContainerID != scope.Fence.ContainerID &&
		(started.Prepared.DataDevice != scope.Fence.Storage.Device || started.Prepared.DataInode != scope.Fence.Storage.Inode) &&
		postgresRollbackWireInstant(
			observedAt,
		) && observedAt.Location() == time.UTC && !observedAt.Before(started.StartedAt)
}
