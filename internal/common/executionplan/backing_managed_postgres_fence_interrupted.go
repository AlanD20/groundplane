package executionplan

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const InterruptedManagedPostgresFenceExchangeKind = "backing_change_managed_postgres_fence_interrupted"
const InterruptedManagedPostgresFenceShutdownExchangeKind = "backing_change_managed_postgres_fence_shutdown"
const ManagedPostgresFenceShutdownWindow = 2 * time.Minute

type InterruptedManagedPostgresFenceScope struct {
	Forward           workexecution.Attempt
	Replacement       workexecution.Identity
	GrantRevision     int64
	DisableRevision   int64
	DisableAt         time.Time
	ShutdownRevision  int64
	ShutdownAt        time.Time
	ShutdownExpiresAt time.Time
}

type InterruptedManagedPostgresFenceObservation struct {
	Original     PostgresRollbackFencedRuntime
	Route        backingendpoint.ManagedObservation
	ConfigSHA256 string
	ObservedAt   time.Time
}

func EncodeInterruptedManagedPostgresFenceDelivery(
	scope InterruptedManagedPostgresFenceScope,
	assignment *agentpb.BackingChangeAssignment,
) (*agentpb.BackingChangeManagedPostgresFenceInterruptedDelivery, error) {
	if !scope.valid(scope.Replacement) {
		return nil, invalidBackingChangeDelivery()
	}
	forward, err := workexecution.EncodeAgentAttempt(scope.Forward)
	if err != nil {
		return nil, err
	}
	wire := &agentpb.BackingChangeManagedPostgresFenceInterruptedDelivery{
		Scope: &agentpb.BackingChangeManagedPostgresFenceInterruptedScope{
			Forward: forward, ForwardStartedAtUnixNano: scope.Forward.StartedAt.UnixNano(),
			ReplacementHostId: scope.Replacement.HostID, ReplacementAgentId: scope.Replacement.AgentID,
			ReplacementGeneration: scope.Replacement.Generation, GrantRevision: scope.GrantRevision,
			DisableRevision: scope.DisableRevision, ShutdownRevision: scope.ShutdownRevision,
		},
		Assignment: assignment,
	}
	if scope.DisableRevision != 0 {
		wire.Scope.DisableAtUnixNano = scope.DisableAt.UnixNano()
	}
	if scope.ShutdownRevision != 0 {
		wire.Scope.ShutdownAtUnixNano = scope.ShutdownAt.UnixNano()
		wire.Scope.ShutdownExpiresAtUnixNano = scope.ShutdownExpiresAt.UnixNano()
	}
	if _, _, _, err := OpenInterruptedManagedPostgresFenceDelivery(wire, scope.Replacement); err != nil {
		return nil, err
	}
	return proto.CloneOf(wire), nil
}

func OpenInterruptedManagedPostgresFenceDelivery(wire *agentpb.BackingChangeManagedPostgresFenceInterruptedDelivery,
	authenticated workexecution.Identity,
) (InterruptedManagedPostgresFenceScope, *agentpb.BackingChangeAssignment, BoundBackingChange, error) {
	var zero InterruptedManagedPostgresFenceScope
	if wire == nil || RejectUnknown(wire) != nil {
		return zero, nil, BoundBackingChange{}, invalidBackingChangeDelivery()
	}
	scope, err := openInterruptedManagedPostgresFenceScope(wire.GetScope(), authenticated)
	if err != nil {
		return zero, nil, BoundBackingChange{}, err
	}
	assignment := wire.GetAssignment()
	bound, err := OpenBackingChangeAssignment(assignment, scope.Forward.Executor)
	if err != nil {
		return zero, nil, BoundBackingChange{}, err
	}
	pending := bound.Cutover.Pending
	if !workexecution.SameAssignment(bound.Attempt, scope.Forward) ||
		bound.Attempt.StartedAt != nil && !bound.Attempt.StartedAt.Equal(*scope.Forward.StartedAt) ||
		bound.Plan.Mode != backingchange.Managed || ValidatePostgresBackingRestoreArtifact(bound.Plan, bound.Artifact) != nil ||
		bound.PendingGrantRevision != scope.GrantRevision || bound.ManagedEndpoint == nil || bound.ManagedPredecessor == nil ||
		bound.VerifiedPostgresCandidate == nil || len(bound.Cutover.Receipts) != 1 || pending == nil ||
		pending.Step != backingchange.FenceOriginal || pending.Sequence != 2 || bound.StartedPostgresCandidate != nil {
		return zero, nil, BoundBackingChange{}, invalidBackingChangeDelivery()
	}
	bound.Attempt = scope.Forward
	return scope, assignment, bound, nil
}

func EncodeInterruptedManagedPostgresFenceReport(wireScope *agentpb.BackingChangeManagedPostgresFenceInterruptedScope,
	observation InterruptedManagedPostgresFenceObservation,
) (*agentpb.BackingChangeManagedPostgresFenceInterruptedReport, error) {
	scope, err := openInterruptedManagedPostgresFenceScope(
		wireScope,
		interruptedManagedPostgresFenceIdentity(wireScope),
	)
	if err != nil || !scope.matchesObservation(observation) {
		return nil, invalidBackingChangeDelivery()
	}
	return &agentpb.BackingChangeManagedPostgresFenceInterruptedReport{
		Scope: proto.CloneOf(wireScope), Original: encodePostgresRollbackFence(observation.Original),
		ActiveGeneration: observation.Route.ActiveGeneration, SavedGeneration: observation.Route.SavedGeneration,
		RestartGeneration: observation.Route.RestartGeneration, ConfigSha256: observation.ConfigSHA256, ObservedAtUnixNano: observation.ObservedAt.UnixNano(),
	}, nil
}

func OpenInterruptedManagedPostgresFenceReport(wire *agentpb.BackingChangeManagedPostgresFenceInterruptedReport,
	authenticated workexecution.Identity,
) (InterruptedManagedPostgresFenceScope, InterruptedManagedPostgresFenceObservation, error) {
	var zero InterruptedManagedPostgresFenceScope
	if wire == nil || RejectUnknown(wire) != nil {
		return zero, InterruptedManagedPostgresFenceObservation{}, invalidBackingChangeDelivery()
	}
	scope, err := openInterruptedManagedPostgresFenceScope(wire.GetScope(), authenticated)
	original, originalErr := decodePostgresRollbackFence(wire.GetOriginal())
	observation := InterruptedManagedPostgresFenceObservation{Original: original, ConfigSHA256: wire.GetConfigSha256(),
		ObservedAt: time.Unix(0, wire.GetObservedAtUnixNano()).UTC(),
		Route: backingendpoint.ManagedObservation{ActiveGeneration: wire.GetActiveGeneration(),
			SavedGeneration: wire.GetSavedGeneration(), RestartGeneration: wire.GetRestartGeneration()}}
	if err != nil || originalErr != nil || !scope.matchesObservation(observation) {
		return zero, InterruptedManagedPostgresFenceObservation{}, invalidBackingChangeDelivery()
	}
	return scope, observation, nil
}

func EncodeInterruptedManagedPostgresFenceAck(report *agentpb.BackingChangeManagedPostgresFenceInterruptedReport,
	receipt backingchange.Receipt, revision int64, next *agentpb.BackingChangeManagedPostgresOriginalDelivery,
) (*agentpb.BackingChangeManagedPostgresFenceInterruptedAck, error) {
	raw, err := encodeManagedEndpointJSON(receipt)
	if err != nil {
		return nil, err
	}
	wire := &agentpb.BackingChangeManagedPostgresFenceInterruptedAck{Accepted: proto.CloneOf(report),
		Receipt: raw, ReceiptRevision: revision, Next: next}
	if _, _, err := OpenInterruptedManagedPostgresFenceAck(wire, report, interruptedManagedPostgresFenceIdentity(report.GetScope())); err != nil {
		return nil, err
	}
	return wire, nil
}

func OpenInterruptedManagedPostgresFenceAck(wire *agentpb.BackingChangeManagedPostgresFenceInterruptedAck,
	expected *agentpb.BackingChangeManagedPostgresFenceInterruptedReport, authenticated workexecution.Identity,
) (backingchange.Receipt, int64, error) {
	var zero backingchange.Receipt
	if wire == nil || RejectUnknown(wire) != nil || !proto.Equal(wire.GetAccepted(), expected) {
		return zero, 0, invalidBackingChangeDelivery()
	}
	scope, observation, err := OpenInterruptedManagedPostgresFenceReport(expected, authenticated)
	receipt, receiptErr := decodeManagedEndpointJSON[backingchange.Receipt](wire.GetReceipt())
	effect := receipt.Effect
	if err != nil || receiptErr != nil || wire.GetReceiptRevision() <= scope.ShutdownRevision ||
		effect.Plan != scope.Forward.Input || effect.Sequence != 2 || effect.Step != backingchange.FenceOriginal ||
		effect.Target.Runtime.Validate() != nil || ids.Validate(ids.KindVolume, effect.Target.VolumeID) != nil ||
		effect.EndpointEpoch != 0 || !validManagedEndpointReference(scope.Forward, effect.After) ||
		effect.CandidateInput != (workexecution.Input{}) || effect.FinalCommit != (workexecution.Input{}) ||
		receipt.Observed != effect.Target || receipt.ObservedEndpointEpoch != 0 || receipt.FinalCommit != (workexecution.Input{}) ||
		!validManagedEndpointReference(scope.Forward, receipt.Proof) {
		return zero, 0, invalidBackingChangeDelivery()
	}
	if wire.GetNext() != nil {
		next, err := OpenManagedPostgresOriginalDelivery(wire.GetNext(), authenticated)
		if err != nil || !workexecution.SameAssignment(next.Scope.Forward, scope.Forward) ||
			!next.Scope.Forward.StartedAt.Equal(
				*scope.Forward.StartedAt,
			) || next.Scope.FenceRevision != wire.GetReceiptRevision() ||
			next.Scope.Fence != observation.Original || !scope.MatchesOriginalFenceWindow(next.Scope) || next.Bound.Cutover.Receipts[1] != receipt {
			return zero, 0, invalidBackingChangeDelivery()
		}
	}
	return receipt, wire.GetReceiptRevision(), nil
}

// MatchesOriginalFenceWindow binds the recovery handoff to the acknowledged
// physical shutdown window.
func (scope InterruptedManagedPostgresFenceScope) MatchesOriginalFenceWindow(next ManagedPostgresOriginalScope) bool {
	if next.FenceShutdownAt.IsZero() && next.FenceExpiresAt.IsZero() {
		return scope.ShutdownExpiresAt.Equal(scope.Forward.Deadline)
	}
	return scope.ShutdownAt.Equal(next.FenceShutdownAt) && scope.ShutdownExpiresAt.Equal(next.FenceExpiresAt)
}

func ClearInterruptedManagedPostgresFenceDelivery(wire *agentpb.BackingChangeManagedPostgresFenceInterruptedDelivery) {
	if assignment := wire.GetAssignment(); assignment != nil {
		clear(assignment.GetRestoreArtifact())
		clear(assignment.GetRuntimeInput())
		clear(assignment.GetPriorRuntimeInput())
		clear(assignment.GetPriorAbsenceInput())
		wire.Assignment = nil
	}
}

func openInterruptedManagedPostgresFenceScope(wire *agentpb.BackingChangeManagedPostgresFenceInterruptedScope,
	authenticated workexecution.Identity,
) (InterruptedManagedPostgresFenceScope, error) {
	if wire == nil || RejectUnknown(wire) != nil {
		return InterruptedManagedPostgresFenceScope{}, invalidBackingChangeDelivery()
	}
	forward, err := workexecution.DecodeAgentAttempt(wire.GetForward(), rollbackEchoIdentity(wire.GetForward()))
	if err != nil {
		return InterruptedManagedPostgresFenceScope{}, err
	}
	startedAt := time.Unix(0, wire.GetForwardStartedAtUnixNano()).UTC()
	forward.StartedAt = &startedAt
	scope := InterruptedManagedPostgresFenceScope{
		Forward:          forward,
		Replacement:      interruptedManagedPostgresFenceIdentity(wire),
		GrantRevision:    wire.GetGrantRevision(),
		DisableRevision:  wire.GetDisableRevision(),
		ShutdownRevision: wire.GetShutdownRevision(),
	}
	if wire.GetDisableAtUnixNano() != 0 {
		scope.DisableAt = time.Unix(0, wire.GetDisableAtUnixNano()).UTC()
	}
	if wire.GetShutdownAtUnixNano() != 0 {
		scope.ShutdownAt = time.Unix(0, wire.GetShutdownAtUnixNano()).UTC()
	}
	if wire.GetShutdownExpiresAtUnixNano() != 0 {
		scope.ShutdownExpiresAt = time.Unix(0, wire.GetShutdownExpiresAtUnixNano()).UTC()
	}
	if !scope.valid(authenticated) {
		return InterruptedManagedPostgresFenceScope{}, invalidBackingChangeDelivery()
	}
	return scope, nil
}

func interruptedManagedPostgresFenceIdentity(
	wire *agentpb.BackingChangeManagedPostgresFenceInterruptedScope,
) workexecution.Identity {
	return workexecution.Identity{Executor: workexecution.Agent, HostID: wire.GetReplacementHostId(),
		AgentID: wire.GetReplacementAgentId(), Generation: wire.GetReplacementGeneration()}
}

func (scope InterruptedManagedPostgresFenceScope) valid(authenticated workexecution.Identity) bool {
	forward, replacement := scope.Forward, scope.Replacement
	base := forward.Validate() == nil && forward.Direction == workexecution.Forward &&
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
		scope.GrantRevision > 0
	if !base || (scope.DisableRevision == 0) != scope.DisableAt.IsZero() {
		return false
	}
	if scope.DisableRevision != 0 &&
		(scope.DisableRevision <= scope.GrantRevision || !validManagedEndpointTimestamp(scope.DisableAt, forward) ||
			scope.DisableAt.Before(*forward.StartedAt)) {
		return false
	}
	if scope.ShutdownRevision == 0 {
		return scope.DisableRevision > 0 && scope.ShutdownAt.IsZero() && scope.ShutdownExpiresAt.IsZero()
	}
	return scope.ShutdownRevision > max(scope.GrantRevision, scope.DisableRevision) &&
		postgresRollbackWireInstant(scope.ShutdownAt) && scope.ShutdownAt.Location() == time.UTC &&
		!scope.ShutdownAt.Before(*forward.StartedAt) && !scope.ShutdownAt.Before(scope.DisableAt) &&
		postgresRollbackWireInstant(scope.ShutdownExpiresAt) && scope.ShutdownExpiresAt.Location() == time.UTC &&
		scope.ShutdownAt.Before(scope.ShutdownExpiresAt) &&
		(scope.ShutdownExpiresAt.Equal(forward.Deadline) ||
			scope.DisableRevision > 0 && scope.ShutdownExpiresAt.Equal(scope.ShutdownAt.Add(ManagedPostgresFenceShutdownWindow)))
}

func (scope InterruptedManagedPostgresFenceScope) matchesObservation(
	observation InterruptedManagedPostgresFenceObservation,
) bool {
	original := observation.Original
	return scope.ShutdownRevision != 0 && original.valid() && original.StartedAt.Location() == time.UTC &&
		original.FinishedAt.Location() == time.UTC &&
		!original.FinishedAt.Before(scope.ShutdownAt) &&
		original.FinishedAt.Before(scope.ShutdownExpiresAt) &&
		postgresRollbackWireInstant(observation.ObservedAt) &&
		observation.ObservedAt.Location() == time.UTC &&
		!observation.ObservedAt.Before(original.FinishedAt) &&
		observation.Route.Converged(observation.Route.ActiveGeneration) &&
		validPostgresRollbackDigest(observation.ConfigSHA256)
}
