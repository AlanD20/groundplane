package executionplan

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type InterruptedPostgresServingScope struct {
	Forward            workexecution.Attempt
	Replacement        workexecution.Identity
	GrantRevision      int64
	DispatchRevision   int64
	Candidate          StartedBackingPostgresCandidate
	ProbeAuthorization InterruptedPostgresServingProbeAuthorization
}

type InterruptedPostgresServingProbeAuthorization struct {
	AuthorizationRevision int64
	ExpiresAt             time.Time
}

func EncodeInterruptedPostgresServingDelivery(
	scope InterruptedPostgresServingScope,
	assignment *agentpb.BackingChangeAssignment,
) (
	*agentpb.BackingChangePostgresInterruptedServingDelivery, error,
) {
	if _, err := OpenInterruptedPostgresServingAssignment(scope, scope.Replacement, assignment); err != nil {
		return nil, err
	}
	forward, err := workexecution.EncodeAgentAttempt(scope.Forward)
	if err != nil {
		return nil, err
	}
	target := scope.Replacement
	wire := &agentpb.BackingChangePostgresInterruptedServingScope{Forward: forward,
		ForwardStartedAtUnixNano: scope.Forward.StartedAt.UnixNano(), ReplacementHostId: target.HostID,
		ReplacementAgentId: target.AgentID, ReplacementGeneration: target.Generation, GrantRevision: scope.GrantRevision,
		DispatchRevision: scope.DispatchRevision, Candidate: EncodeStartedBackingPostgresCandidate(scope.Candidate)}
	if authorization := scope.ProbeAuthorization; authorization != (InterruptedPostgresServingProbeAuthorization{}) {
		wire.ProbeAuthorization = &agentpb.BackingChangePostgresServingReplacement{
			HostId:                target.HostID,
			AgentId:               target.AgentID,
			Generation:            target.Generation,
			AuthorizationRevision: authorization.AuthorizationRevision,
			ExpiresAtUnixNano:     authorization.ExpiresAt.UnixNano(),
		}
	}
	return &agentpb.BackingChangePostgresInterruptedServingDelivery{
		Assignment: proto.CloneOf(assignment),
		Scope:      wire,
	}, nil
}

func OpenInterruptedPostgresServingDelivery(
	wire *agentpb.BackingChangePostgresInterruptedServingDelivery,
	authenticated workexecution.Identity,
) (
	InterruptedPostgresServingScope, *agentpb.BackingChangeAssignment, error,
) {
	var zero InterruptedPostgresServingScope
	if wire == nil || RejectUnknown(wire) != nil {
		return zero, nil, invalidBackingChangeDelivery()
	}
	scope, err := openInterruptedPostgresServingScope(wire.GetScope(), authenticated)
	if err != nil {
		return zero, nil, err
	}
	assignment := wire.GetAssignment()
	if _, err := OpenInterruptedPostgresServingAssignment(scope, authenticated, assignment); err != nil {
		return zero, nil, err
	}
	return scope, assignment, nil
}

// OpenInterruptedPostgresServingAssignment only accepts the captured forward
// attempt's final pending effect. The replacement authorization permits no new
// attempt, effect or candidate selection.
func OpenInterruptedPostgresServingAssignment(
	scope InterruptedPostgresServingScope,
	authenticated workexecution.Identity,
	assignment *agentpb.BackingChangeAssignment,
) (BoundBackingChange, error) {
	var zero BoundBackingChange
	if !scope.valid(authenticated) {
		return zero, invalidBackingChangeDelivery()
	}
	bound, err := OpenBackingChangeAssignment(assignment, scope.Forward.Executor)
	if err != nil {
		return zero, err
	}
	progress, verified, candidate := bound.Cutover, bound.VerifiedPostgresCandidate, bound.StartedPostgresCandidate
	if !workexecution.SameAssignment(bound.Attempt, scope.Forward) ||
		ValidatePostgresBackingRestoreArtifact(bound.Plan, bound.Artifact) != nil ||
		len(
			progress.Receipts,
		) != 5 || progress.Pending == nil || progress.Pending.Step != backingchange.VerifyServing ||
		progress.Pending.Sequence != 6 ||
		bound.PendingGrantRevision != scope.GrantRevision || bound.StartedPostgresDispatchRevision != scope.DispatchRevision ||
		verified == nil || candidate == nil || *candidate != scope.Candidate || *verified != candidate.Prepared {
		return zero, invalidBackingChangeDelivery()
	}
	if bound.Plan.Mode == backingchange.Managed {
		if bound.ManagedEndpoint == nil || bound.ManagedPostgresPriorTopology() == nil ||
			progress.Pending.EndpointEpoch != bound.ManagedEndpoint.Transition.After.Generation ||
			progress.Receipts[4].ObservedEndpointEpoch != progress.Pending.EndpointEpoch ||
			ValidateManagedPostgresCandidateNetwork(*candidate, *bound.ManagedEndpoint) != nil {
			return zero, invalidBackingChangeDelivery()
		}
	} else if bound.Plan.Mode != backingchange.Direct || progress.Pending.EndpointEpoch != 0 {
		return zero, invalidBackingChangeDelivery()
	}
	return bound, nil
}

func EncodeInterruptedPostgresServingReport(wire *agentpb.BackingChangePostgresInterruptedServingScope,
	observation PostgresServingObservation,
) (*agentpb.BackingChangePostgresInterruptedServingReport, error) {
	scope, err := openInterruptedPostgresServingScope(wire, interruptedPostgresServingIdentity(wire))
	if err != nil || !scope.matchesObservation(observation) {
		return nil, invalidBackingChangeDelivery()
	}
	return &agentpb.BackingChangePostgresInterruptedServingReport{
		Scope: proto.CloneOf(wire),
		Observed: &agentpb.BackingChangePostgresServingReport{
			Attempt: proto.CloneOf(wire.GetForward()), GrantRevision: scope.GrantRevision,
			Started: EncodeStartedBackingPostgresCandidate(
				observation.Candidate,
			), ServerVersion: observation.ServerVersion,
			PostmasterStartedAtUnixNano: observation.PostmasterStartedAt.UnixNano(), ObservedAtUnixNano: observation.ObservedAt.UnixNano(),
		},
	}, nil
}

func OpenInterruptedPostgresServingReport(
	wire *agentpb.BackingChangePostgresInterruptedServingReport,
	authenticated workexecution.Identity,
) (
	InterruptedPostgresServingScope, PostgresServingObservation, error,
) {
	if wire == nil || RejectUnknown(wire) != nil {
		return InterruptedPostgresServingScope{}, PostgresServingObservation{}, invalidBackingChangeDelivery()
	}
	scope, err := openInterruptedPostgresServingScope(wire.GetScope(), authenticated)
	observed := wire.GetObserved()
	if err != nil || observed.GetGrantRevision() != scope.GrantRevision ||
		!proto.Equal(wire.GetScope().GetForward(), observed.GetAttempt()) {
		return InterruptedPostgresServingScope{}, PostgresServingObservation{}, invalidBackingChangeDelivery()
	}
	candidate, err := DecodeStartedBackingPostgresCandidate(observed.GetStarted())
	observation := PostgresServingObservation{Candidate: candidate, ServerVersion: observed.GetServerVersion(),
		PostmasterStartedAt: time.Unix(0, observed.GetPostmasterStartedAtUnixNano()).UTC(),
		ObservedAt:          time.Unix(0, observed.GetObservedAtUnixNano()).UTC()}
	if err != nil || !scope.matchesObservation(observation) {
		return InterruptedPostgresServingScope{}, PostgresServingObservation{}, invalidBackingChangeDelivery()
	}
	return scope, observation, nil
}

func EncodeInterruptedPostgresServingAck(report *agentpb.BackingChangePostgresInterruptedServingReport,
	proof workexecution.Input, receiptRevision int64,
) (*agentpb.BackingChangePostgresInterruptedServingAck, error) {
	scope, _, err := OpenInterruptedPostgresServingReport(report, interruptedPostgresServingIdentity(report.GetScope()))
	if err != nil || !validInterruptedPostgresServingProof(scope, proof, receiptRevision) {
		return nil, invalidBackingChangeDelivery()
	}
	return &agentpb.BackingChangePostgresInterruptedServingAck{Scope: proto.CloneOf(report.GetScope()),
		ReceiptRevision: receiptRevision, Proof: managedEndpointWireReference(proof)}, nil
}

func OpenInterruptedPostgresServingAck(ack *agentpb.BackingChangePostgresInterruptedServingAck,
	expected *agentpb.BackingChangePostgresInterruptedServingScope, authenticated workexecution.Identity,
) (workexecution.Input, int64, error) {
	if ack == nil || RejectUnknown(ack) != nil || !proto.Equal(expected, ack.GetScope()) {
		return workexecution.Input{}, 0, invalidBackingChangeDelivery()
	}
	scope, err := openInterruptedPostgresServingScope(expected, authenticated)
	proof, revision := managedEndpointInput(ack.GetProof()), ack.GetReceiptRevision()
	if err != nil || !validInterruptedPostgresServingProof(scope, proof, revision) {
		return workexecution.Input{}, 0, invalidBackingChangeDelivery()
	}
	return proof, revision, nil
}

func ClearInterruptedPostgresServingDelivery(wire *agentpb.BackingChangePostgresInterruptedServingDelivery) {
	if assignment := wire.GetAssignment(); assignment != nil {
		clear(assignment.GetRestoreArtifact())
		clear(assignment.GetRuntimeInput())
		clear(assignment.GetPriorRuntimeInput())
		clear(assignment.GetPriorAbsenceInput())
		wire.Assignment = nil
	}
}

func openInterruptedPostgresServingScope(
	wire *agentpb.BackingChangePostgresInterruptedServingScope,
	authenticated workexecution.Identity,
) (
	InterruptedPostgresServingScope, error,
) {
	var zero InterruptedPostgresServingScope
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
	scope := InterruptedPostgresServingScope{Forward: forward, Replacement: interruptedPostgresServingIdentity(wire),
		GrantRevision: wire.GetGrantRevision(), DispatchRevision: wire.GetDispatchRevision(), Candidate: candidate}
	if authorization := wire.GetProbeAuthorization(); authorization != nil {
		if authorization.GetHostId() != authenticated.HostID || authorization.GetAgentId() != authenticated.AgentID ||
			authorization.GetGeneration() != authenticated.Generation {
			return zero, invalidBackingChangeDelivery()
		}
		scope.ProbeAuthorization = InterruptedPostgresServingProbeAuthorization{
			AuthorizationRevision: authorization.GetAuthorizationRevision(),
			ExpiresAt:             time.Unix(0, authorization.GetExpiresAtUnixNano()).UTC(),
		}
	}
	if err != nil || !scope.valid(authenticated) {
		return zero, invalidBackingChangeDelivery()
	}
	return scope, nil
}

func interruptedPostgresServingIdentity(
	wire *agentpb.BackingChangePostgresInterruptedServingScope,
) workexecution.Identity {
	return workexecution.Identity{Executor: workexecution.Agent, HostID: wire.GetReplacementHostId(),
		AgentID: wire.GetReplacementAgentId(), Generation: wire.GetReplacementGeneration()}
}

func (scope InterruptedPostgresServingScope) valid(authenticated workexecution.Identity) bool {
	forward, replacement := scope.Forward, scope.Replacement
	authorization := scope.ProbeAuthorization
	if authorization != (InterruptedPostgresServingProbeAuthorization{}) &&
		(authorization.AuthorizationRevision <= scope.GrantRevision || !postgresRollbackWireInstant(authorization.ExpiresAt) ||
			!authorization.ExpiresAt.After(scope.Candidate.StartedAt)) {
		return false
	}
	return forward.Validate() == nil && forward.Direction == workexecution.Forward &&
		forward.Executor.Executor == workexecution.Agent &&
		forward.StartedAt != nil &&
		forward.FinishedAt == nil &&
		postgresRollbackWireInstant(*forward.StartedAt) &&
		forward.StartedAt.Before(forward.Deadline) &&
		replacement == authenticated &&
		replacement.Validate() == nil &&
		replacement.Executor == workexecution.Agent &&
		replacement.HostID == forward.Executor.HostID &&
		replacement.Generation > forward.Executor.Generation &&
		scope.DispatchRevision > 0 &&
		scope.GrantRevision > scope.DispatchRevision &&
		scope.Candidate.Validate() == nil &&
		!scope.Candidate.StartedAt.Before(*forward.StartedAt) &&
		scope.Candidate.StartedAt.Before(forward.Deadline)
}

func (scope InterruptedPostgresServingScope) matchesObservation(observation PostgresServingObservation) bool {
	return observation.Validate() == nil && observation.Candidate == scope.Candidate &&
		postgresRollbackWireInstant(observation.ObservedAt) &&
		postgresRollbackWireInstant(observation.PostmasterStartedAt) &&
		(scope.ProbeAuthorization.ExpiresAt.IsZero() || observation.ObservedAt.Before(scope.ProbeAuthorization.ExpiresAt))
}

func validInterruptedPostgresServingProof(
	scope InterruptedPostgresServingScope,
	proof workexecution.Input,
	revision int64,
) bool {
	return revision > scope.GrantRevision && proof.Validate() == nil && proof.ID == scope.Forward.Input.ID &&
		proof != scope.Forward.Input
}
