package executionplan

import (
	"encoding/hex"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

// InterruptedManagedEndpointScope permits observation of an already-dispatched
// switch by the authenticated replacement Agent on the original host.
type InterruptedManagedEndpointScope struct {
	Forward               workexecution.Attempt
	Replacement           workexecution.Identity
	GrantRevision         int64
	DispatchRevision      int64
	AdmittedAt            time.Time
	Candidate             StartedBackingPostgresCandidate
	ContinuationRevision  int64
	ContinuationExpiresAt time.Time
}

func EncodeInterruptedManagedEndpointDelivery(
	scope InterruptedManagedEndpointScope,
	assignment *agentpb.BackingChangeAssignment,
) (
	*agentpb.BackingChangeManagedEndpointInterruptedDelivery, error,
) {
	if _, err := OpenInterruptedManagedEndpointAssignment(scope, scope.Replacement, assignment); err != nil {
		return nil, err
	}
	forward, err := workexecution.EncodeAgentAttempt(scope.Forward)
	if err != nil {
		return nil, err
	}
	wire := &agentpb.BackingChangeManagedEndpointInterruptedScope{
		Forward: forward, ForwardStartedAtUnixNano: scope.Forward.StartedAt.UnixNano(), ReplacementHostId: scope.Replacement.HostID,
		ReplacementAgentId: scope.Replacement.AgentID, ReplacementGeneration: scope.Replacement.Generation,
		GrantRevision: scope.GrantRevision, DispatchRevision: scope.DispatchRevision, AdmittedAtUnixNano: scope.AdmittedAt.UnixNano(),
		Candidate: EncodeStartedBackingPostgresCandidate(scope.Candidate),
	}
	if scope.ContinuationRevision != 0 {
		wire.ContinuationRevision, wire.ContinuationExpiresAtUnixNano = scope.ContinuationRevision, scope.ContinuationExpiresAt.UnixNano()
	}
	return &agentpb.BackingChangeManagedEndpointInterruptedDelivery{
		Scope:      wire,
		Assignment: proto.CloneOf(assignment),
	}, nil
}

func OpenInterruptedManagedEndpointDelivery(
	wire *agentpb.BackingChangeManagedEndpointInterruptedDelivery,
	authenticated workexecution.Identity,
) (
	InterruptedManagedEndpointScope, *agentpb.BackingChangeAssignment, error,
) {
	var zero InterruptedManagedEndpointScope
	if wire == nil || RejectUnknown(wire) != nil {
		return zero, nil, invalidBackingChangeDelivery()
	}
	scope, err := openInterruptedManagedEndpointScope(wire.GetScope(), authenticated)
	if err != nil {
		return zero, nil, err
	}
	if _, err := OpenInterruptedManagedEndpointAssignment(scope, authenticated, wire.GetAssignment()); err != nil {
		return zero, nil, err
	}
	return scope, wire.GetAssignment(), nil
}

func OpenInterruptedManagedEndpointAssignment(
	scope InterruptedManagedEndpointScope,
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
	return bound, nil
}

func EncodeInterruptedManagedEndpointReport(wire *agentpb.BackingChangeManagedEndpointInterruptedScope,
	report backingchange.ManagedEndpointSwitchReport,
) (*agentpb.BackingChangeManagedEndpointInterruptedReport, error) {
	scope, err := openInterruptedManagedEndpointScope(wire, interruptedManagedEndpointIdentity(wire))
	if err != nil || !scope.matchesReport(report) {
		return nil, invalidBackingChangeDelivery()
	}
	raw, err := encodeManagedEndpointJSON(report)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangeManagedEndpointInterruptedReport{Scope: proto.CloneOf(wire), Report: raw}, nil
}

func OpenInterruptedManagedEndpointReport(
	wire *agentpb.BackingChangeManagedEndpointInterruptedReport,
	authenticated workexecution.Identity,
) (
	InterruptedManagedEndpointScope, backingchange.ManagedEndpointSwitchReport, error,
) {
	var zero InterruptedManagedEndpointScope
	var noReport backingchange.ManagedEndpointSwitchReport
	if wire == nil || RejectUnknown(wire) != nil {
		return zero, noReport, invalidBackingChangeDelivery()
	}
	scope, err := openInterruptedManagedEndpointScope(wire.GetScope(), authenticated)
	report, reportErr := decodeManagedEndpointJSON[backingchange.ManagedEndpointSwitchReport](wire.GetReport())
	if err != nil || reportErr != nil || !scope.matchesReport(report) {
		return zero, noReport, invalidBackingChangeDelivery()
	}
	return scope, report, nil
}

// ValidateInterruptedManagedEndpointReport compares readback to the exact
// reviewed authority and pending assignment. The Controller separately checks
// the committed dispatch and authenticated replacement before accepting it.
func ValidateInterruptedManagedEndpointReport(scope InterruptedManagedEndpointScope, bound BoundBackingChange,
	report backingchange.ManagedEndpointSwitchReport,
) error {
	if !scope.valid(scope.Replacement) || !scope.matchesAssignment(bound) || !scope.matchesReport(report) {
		return invalidBackingChangeDelivery()
	}
	authority := bound.ManagedEndpoint
	sealed, err := authority.Transition.Seal()
	digest := sealed.AfterDigest()
	if err != nil || report.Authority != bound.ManagedEndpointInput || report.Proxy != authority.Proxy ||
		report.Original != authority.Original || !report.Observation.Converged(bound.Cutover.Pending.EndpointEpoch) ||
		report.ConfigSHA256 != hex.EncodeToString(digest[:]) {
		return invalidBackingChangeDelivery()
	}
	return nil
}

func EncodeInterruptedManagedEndpointAck(report *agentpb.BackingChangeManagedEndpointInterruptedReport,
	receipt backingchange.Receipt, revision int64,
) (*agentpb.BackingChangeManagedEndpointInterruptedAck, error) {
	raw, err := encodeManagedEndpointJSON(receipt)
	if err != nil {
		return nil, err
	}
	wire := &agentpb.BackingChangeManagedEndpointInterruptedAck{
		Accepted:        proto.CloneOf(report),
		Receipt:         raw,
		ReceiptRevision: revision,
	}
	if _, _, err := OpenInterruptedManagedEndpointAck(wire, report, interruptedManagedEndpointIdentity(report.GetScope())); err != nil {
		return nil, err
	}
	return wire, nil
}

func OpenInterruptedManagedEndpointAck(wire *agentpb.BackingChangeManagedEndpointInterruptedAck,
	expected *agentpb.BackingChangeManagedEndpointInterruptedReport, authenticated workexecution.Identity,
) (backingchange.Receipt, int64, error) {
	var zero backingchange.Receipt
	if wire == nil || RejectUnknown(wire) != nil || !proto.Equal(wire.GetAccepted(), expected) {
		return zero, 0, invalidBackingChangeDelivery()
	}
	scope, report, err := OpenInterruptedManagedEndpointReport(expected, authenticated)
	receipt, receiptErr := decodeManagedEndpointJSON[backingchange.Receipt](wire.GetReceipt())
	if err != nil || receiptErr != nil ||
		wire.GetReceiptRevision() <= max(scope.DispatchRevision, scope.ContinuationRevision) ||
		!validManagedEndpointEffect(receipt.Effect, scope.Forward) ||
		receipt.Effect.Target != report.Candidate ||
		receipt.Observed != report.Candidate ||
		receipt.ObservedEndpointEpoch != receipt.Effect.EndpointEpoch ||
		!report.Observation.Converged(receipt.ObservedEndpointEpoch) ||
		receipt.FinalCommit != (workexecution.Input{}) ||
		!validManagedEndpointReference(scope.Forward, receipt.Proof) ||
		receipt.Proof == report.Authority {
		return zero, 0, invalidBackingChangeDelivery()
	}
	return receipt, wire.GetReceiptRevision(), nil
}

func ClearInterruptedManagedEndpointDelivery(wire *agentpb.BackingChangeManagedEndpointInterruptedDelivery) {
	if assignment := wire.GetAssignment(); assignment != nil {
		clear(assignment.GetRestoreArtifact())
		clear(assignment.GetRuntimeInput())
		clear(assignment.GetPriorRuntimeInput())
		clear(assignment.GetPriorAbsenceInput())
		wire.Assignment = nil
	}
}

func openInterruptedManagedEndpointScope(
	wire *agentpb.BackingChangeManagedEndpointInterruptedScope,
	authenticated workexecution.Identity,
) (
	InterruptedManagedEndpointScope, error,
) {
	var zero InterruptedManagedEndpointScope
	if wire == nil || RejectUnknown(wire) != nil {
		return zero, invalidBackingChangeDelivery()
	}
	forward, err := workexecution.DecodeAgentAttempt(wire.GetForward(), rollbackEchoIdentity(wire.GetForward()))
	if err != nil {
		return zero, err
	}
	startedAt := time.Unix(0, wire.GetForwardStartedAtUnixNano()).UTC()
	forward.StartedAt = &startedAt
	candidate, err := DecodeStartedBackingPostgresCandidate(wire.GetCandidate())
	scope := InterruptedManagedEndpointScope{Forward: forward, Replacement: interruptedManagedEndpointIdentity(wire),
		GrantRevision: wire.GetGrantRevision(), DispatchRevision: wire.GetDispatchRevision(), Candidate: candidate,
		AdmittedAt: time.Unix(0, wire.GetAdmittedAtUnixNano()).
			UTC(),
		ContinuationRevision: wire.GetContinuationRevision()}
	if wire.GetContinuationExpiresAtUnixNano() != 0 {
		scope.ContinuationExpiresAt = time.Unix(0, wire.GetContinuationExpiresAtUnixNano()).UTC()
	}
	if err != nil || !scope.valid(authenticated) {
		return zero, invalidBackingChangeDelivery()
	}
	return scope, nil
}

func interruptedManagedEndpointIdentity(
	wire *agentpb.BackingChangeManagedEndpointInterruptedScope,
) workexecution.Identity {
	return workexecution.Identity{Executor: workexecution.Agent, HostID: wire.GetReplacementHostId(),
		AgentID: wire.GetReplacementAgentId(), Generation: wire.GetReplacementGeneration()}
}

func (scope InterruptedManagedEndpointScope) valid(authenticated workexecution.Identity) bool {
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
		scope.validContinuation() &&
		scope.Candidate.Validate() == nil &&
		scope.Candidate.StartedAt.Location() == time.UTC &&
		!scope.Candidate.StartedAt.Before(*forward.StartedAt) &&
		scope.Candidate.StartedAt.Before(forward.Deadline) &&
		scope.AdmittedAt.After(scope.Candidate.StartedAt)
}

func (scope InterruptedManagedEndpointScope) validContinuation() bool {
	if scope.ContinuationRevision == 0 && scope.ContinuationExpiresAt.IsZero() {
		return validManagedEndpointTimestamp(scope.AdmittedAt, scope.Forward)
	}
	expiry := scope.ContinuationExpiresAt
	return scope.ContinuationRevision >= scope.DispatchRevision && postgresRollbackWireInstant(expiry) &&
		expiry.Location() == time.UTC &&
		postgresRollbackWireInstant(scope.AdmittedAt) &&
		scope.AdmittedAt.Location() == time.UTC &&
		expiry.After(scope.AdmittedAt)
}

func (scope InterruptedManagedEndpointScope) matchesAssignment(bound BoundBackingChange) bool {
	pending := bound.Cutover.Pending
	candidate, err := scope.Candidate.Prepared.Generation()
	return err == nil && workexecution.SameAssignment(bound.Attempt, scope.Forward) &&
		bound.Plan.Mode == backingchange.Managed &&
		bound.ManagedEndpoint != nil &&
		bound.ManagedPostgresPriorTopology() != nil &&
		bound.PendingGrantRevision == scope.GrantRevision &&
		len(bound.Cutover.Receipts) == 4 &&
		pending != nil &&
		validManagedEndpointEffect(*pending, scope.Forward) &&
		pending.Target == candidate &&
		pending.EndpointEpoch == bound.ManagedEndpoint.Transition.After.Generation &&
		bound.StartedPostgresCandidate != nil &&
		*bound.StartedPostgresCandidate == scope.Candidate &&
		bound.StartedPostgresDispatchRevision > 0 &&
		bound.StartedPostgresDispatchRevision < scope.GrantRevision &&
		ValidateManagedPostgresCandidateNetwork(scope.Candidate, *bound.ManagedEndpoint) == nil
}

func (scope InterruptedManagedEndpointScope) matchesReport(report backingchange.ManagedEndpointSwitchReport) bool {
	proxy := report.Proxy
	candidate, err := scope.Candidate.Prepared.Generation()
	return err == nil && report.GrantRevision == scope.GrantRevision &&
		report.DispatchRevision == scope.DispatchRevision &&
		validManagedEndpointReference(scope.Forward, report.Authority) &&
		report.Candidate == candidate &&
		validManagedForwardOriginal(report) &&
		report.Original.Runtime != candidate.Runtime &&
		report.Original.VolumeID != candidate.VolumeID &&
		ids.Validate(ids.KindService, proxy.ServiceID) == nil &&
		ids.Validate(ids.KindPlan, proxy.AppliedPlanID) == nil &&
		validPostgresRollbackDigest(proxy.ContainerID) &&
		workloadimage.LocalIDValid(proxy.ImageID) &&
		proxy.RenderGeneration > 0 &&
		proxy.ComposeName != "" &&
		postgresRollbackWireInstant(proxy.StartedAt) &&
		proxy.StartedAt.Location() == time.UTC &&
		validPostgresRollbackDigest(report.ConfigSHA256) &&
		postgresRollbackWireInstant(report.ObservedAt) &&
		report.ObservedAt.Location() == time.UTC &&
		report.ObservedAt.After(scope.AdmittedAt) &&
		!report.ObservedAt.Before(proxy.StartedAt) &&
		(scope.ContinuationExpiresAt.IsZero() || report.ObservedAt.Before(scope.ContinuationExpiresAt)) &&
		report.Observation.Converged(report.Observation.ActiveGeneration)
}

func validManagedForwardOriginal(report backingchange.ManagedEndpointSwitchReport) bool {
	return (report.Original.Runtime == (workexecution.Input{}) || report.Original.Runtime.Validate() == nil) &&
		ids.Validate(ids.KindVolume, report.Original.VolumeID) == nil
}
