package executionplan

import (
	"encoding/hex"
	"math"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type ManagedPostgresRestartBasis struct {
	ServingRevision int64                       `json:"serving_revision"`
	ServingProof    workexecution.Input         `json:"serving_proof"`
	SwitchProof     workexecution.Input         `json:"switch_proof"`
	EndpointInput   workexecution.Input         `json:"endpoint_input"`
	Serving         PostgresServingObservation  `json:"serving"`
	EndpointEpoch   uint64                      `json:"endpoint_epoch"`
	ConfigSHA256    string                      `json:"config_sha256"`
	Policy          backingchange.RestartPolicy `json:"policy"`
}

type ManagedPostgresRestartObservation struct {
	Serving       PostgresServingObservation  `json:"serving"`
	EndpointEpoch uint64                      `json:"endpoint_epoch"`
	ConfigSHA256  string                      `json:"config_sha256"`
	Policy        backingchange.RestartPolicy `json:"policy"`
}

type ManagedPostgresRestartReport struct {
	Basis          ManagedPostgresRestartBasis       `json:"basis"`
	ActionRevision int64                             `json:"action_revision"`
	Observed       ManagedPostgresRestartObservation `json:"observed"`
}

type ManagedPostgresRestartScope struct {
	Forward         workexecution.Attempt
	Actor           workexecution.Identity
	Switch          backingchange.ManagedEndpointSwitchReport
	SwitchRevision  int64
	Basis           ManagedPostgresRestartBasis
	ReceiptRevision int64
	ReceiptProof    workexecution.Input
}

type ManagedPostgresRestartGrant struct {
	Revision   int64
	AdmittedAt time.Time
	ExpiresAt  time.Time
	Replay     bool
	Absent     bool
}

func EncodeManagedPostgresRestartRequest(forward workexecution.Attempt, actor workexecution.Identity) (
	*agentpb.BackingChangeManagedPostgresRestartRequest, error,
) {
	if !managedPostgresRestartActor(forward, actor) {
		return nil, invalidBackingChangeDelivery()
	}
	identity, err := workexecution.EncodeAgentAttempt(forward)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangeManagedPostgresRestartRequest{Forward: identity, ActorHostId: actor.HostID,
		ActorAgentId: actor.AgentID, ActorGeneration: actor.Generation}, nil
}

func OpenManagedPostgresRestartRequest(
	wire *agentpb.BackingChangeManagedPostgresRestartRequest,
	authenticated workexecution.Identity,
) (
	workexecution.Attempt, error,
) {
	if wire == nil || RejectUnknown(wire) != nil || managedPostgresRestartWireActor(wire) != authenticated {
		return workexecution.Attempt{}, invalidBackingChangeDelivery()
	}
	forward, err := workexecution.DecodeAgentAttempt(wire.GetForward(), rollbackEchoIdentity(wire.GetForward()))
	if err != nil || !managedPostgresRestartActor(forward, authenticated) {
		return workexecution.Attempt{}, invalidBackingChangeDelivery()
	}
	return forward, nil
}

func EncodeManagedPostgresRestartDelivery(
	scope ManagedPostgresRestartScope,
	assignment *agentpb.BackingChangeAssignment,
) (
	*agentpb.BackingChangeManagedPostgresRestartDelivery, error,
) {
	if _, err := OpenManagedPostgresRestartAssignment(scope, scope.Actor, assignment); err != nil {
		return nil, err
	}
	wire, err := encodeManagedPostgresRestartScope(scope)
	if err != nil {
		return nil, err
	}
	result := &agentpb.BackingChangeManagedPostgresRestartDelivery{Scope: wire, Assignment: proto.CloneOf(assignment)}
	if scope.ReceiptRevision != 0 {
		result.CommittedReceiptRevision = scope.ReceiptRevision
		result.CommittedReceiptProof = managedEndpointWireReference(scope.ReceiptProof)
	}
	return result, nil
}

func OpenManagedPostgresRestartDelivery(
	wire *agentpb.BackingChangeManagedPostgresRestartDelivery,
	authenticated workexecution.Identity,
) (
	ManagedPostgresRestartScope, *agentpb.BackingChangeAssignment, error,
) {
	if wire == nil || proto.Size(wire) > MaximumPlanBytes || RejectUnknown(wire) != nil {
		return ManagedPostgresRestartScope{}, nil, invalidBackingChangeDelivery()
	}
	scope, err := openManagedPostgresRestartScope(wire.GetScope(), authenticated)
	if err != nil {
		return ManagedPostgresRestartScope{}, nil, err
	}
	scope.ReceiptRevision, scope.ReceiptProof = wire.GetCommittedReceiptRevision(), managedEndpointInput(
		wire.GetCommittedReceiptProof(),
	)
	if (scope.ReceiptRevision == 0) != (wire.GetCommittedReceiptProof() == nil) {
		return ManagedPostgresRestartScope{}, nil, invalidBackingChangeDelivery()
	}
	if _, err := OpenManagedPostgresRestartAssignment(scope, authenticated, wire.GetAssignment()); err != nil {
		return ManagedPostgresRestartScope{}, nil, err
	}
	return scope, proto.CloneOf(wire.GetAssignment()), nil
}

func OpenManagedPostgresRestartAssignment(scope ManagedPostgresRestartScope, authenticated workexecution.Identity,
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
	if !scope.matchesAssignment(bound) {
		return zero, invalidBackingChangeDelivery()
	}
	return bound, nil
}

// ClearManagedPostgresRestartDelivery retires the captured runtime/config
// bytes held by a completed or abandoned delivery.
func ClearManagedPostgresRestartDelivery(wire *agentpb.BackingChangeManagedPostgresRestartDelivery) {
	clear(wire.GetScope().GetSwitchReport())
	assignment := wire.GetAssignment()
	if assignment == nil {
		return
	}
	clear(assignment.GetPlan())
	clear(assignment.GetRestoreArtifact())
	clear(assignment.GetRuntimeInput())
	clear(assignment.GetPriorRuntimeInput())
	clear(assignment.GetPriorAbsenceInput())
	clear(assignment.GetManagedEndpointAuthority())
	clear(assignment.GetCutoverProgress())
}

func encodeManagedPostgresRestartScope(
	scope ManagedPostgresRestartScope,
) (*agentpb.BackingChangeManagedPostgresRestartScope, error) {
	if !scope.valid(scope.Actor) {
		return nil, invalidBackingChangeDelivery()
	}
	request, err := EncodeManagedPostgresRestartRequest(scope.Forward, scope.Actor)
	if err != nil {
		return nil, err
	}
	raw, err := encodeManagedEndpointJSON(scope.Switch)
	if err != nil {
		return nil, err
	}
	basis := scope.Basis
	return &agentpb.BackingChangeManagedPostgresRestartScope{
		Request: request, ForwardStartedAtUnixNano: scope.Forward.StartedAt.UnixNano(), SwitchReport: raw,
		SwitchRevision: scope.SwitchRevision,
		Basis: &agentpb.BackingChangeManagedPostgresRestartBasis{ServingRevision: basis.ServingRevision,
			ServingProof: managedEndpointWireReference(
				basis.ServingProof,
			), SwitchProof: managedEndpointWireReference(basis.SwitchProof),
			EndpointInput: managedEndpointWireReference(basis.EndpointInput),
			Accepted: encodeManagedPostgresRestartObservation(ManagedPostgresRestartObservation{
				Serving: basis.Serving, EndpointEpoch: basis.EndpointEpoch, ConfigSHA256: basis.ConfigSHA256, Policy: basis.Policy}),
		},
	}, nil
}

func openManagedPostgresRestartScope(
	wire *agentpb.BackingChangeManagedPostgresRestartScope,
	authenticated workexecution.Identity,
) (
	ManagedPostgresRestartScope, error,
) {
	var zero ManagedPostgresRestartScope
	if wire == nil || RejectUnknown(wire) != nil || wire.GetForwardStartedAtUnixNano() <= 0 || wire.GetBasis() == nil {
		return zero, invalidBackingChangeDelivery()
	}
	forward, err := OpenManagedPostgresRestartRequest(wire.GetRequest(), authenticated)
	if err != nil {
		return zero, err
	}
	startedAt := time.Unix(0, wire.GetForwardStartedAtUnixNano()).UTC()
	forward.StartedAt = &startedAt
	switched, err := decodeManagedEndpointJSON[backingchange.ManagedEndpointSwitchReport](wire.GetSwitchReport())
	if err != nil {
		return zero, err
	}
	basis := wire.GetBasis()
	accepted, err := openManagedPostgresRestartObservation(basis.GetAccepted())
	if err != nil {
		return zero, err
	}
	scope := ManagedPostgresRestartScope{
		Forward:        forward,
		Actor:          authenticated,
		Switch:         switched,
		SwitchRevision: wire.GetSwitchRevision(),
		Basis: ManagedPostgresRestartBasis{ServingRevision: basis.GetServingRevision(),
			ServingProof: managedEndpointInput(
				basis.GetServingProof(),
			), SwitchProof: managedEndpointInput(basis.GetSwitchProof()),
			EndpointInput: managedEndpointInput(basis.GetEndpointInput()), Serving: accepted.Serving,
			EndpointEpoch: accepted.EndpointEpoch, ConfigSHA256: accepted.ConfigSHA256, Policy: accepted.Policy},
	}
	if !scope.valid(authenticated) {
		return zero, invalidBackingChangeDelivery()
	}
	return scope, nil
}

func managedPostgresRestartWireActor(wire *agentpb.BackingChangeManagedPostgresRestartRequest) workexecution.Identity {
	return workexecution.Identity{Executor: workexecution.Agent, HostID: wire.GetActorHostId(),
		AgentID: wire.GetActorAgentId(), Generation: wire.GetActorGeneration()}
}

func managedPostgresRestartActor(forward workexecution.Attempt, actor workexecution.Identity) bool {
	return forward.Validate() == nil && forward.Direction == workexecution.Forward && forward.FinishedAt == nil &&
		forward.Executor.Executor == workexecution.Agent && actor.Validate() == nil && actor.Executor == workexecution.Agent &&
		actor.HostID == forward.Executor.HostID && (actor == forward.Executor || actor.Generation > forward.Executor.Generation)
}

func managedPostgresRestartActive(policy backingchange.RestartPolicy) bool {
	switch policy.Name {
	case "always", "unless-stopped":
		return policy.MaximumRetryCount == 0
	case "on-failure":
		return policy.MaximumRetryCount >= 0 && policy.MaximumRetryCount <= math.MaxInt32
	default:
		return false
	}
}

func encodeManagedPostgresRestartObservation(
	observed ManagedPostgresRestartObservation,
) *agentpb.BackingChangeManagedPostgresRestartObservation {
	serving := observed.Serving
	digest, _ := hex.DecodeString(observed.ConfigSHA256)
	return &agentpb.BackingChangeManagedPostgresRestartObservation{
		Candidate: EncodeStartedBackingPostgresCandidate(serving.Candidate), ServerVersion: serving.ServerVersion,
		PostmasterStartedAtUnixNano: serving.PostmasterStartedAt.UnixNano(), ObservedAtUnixNano: serving.ObservedAt.UnixNano(),
		EndpointEpoch: observed.EndpointEpoch, ConfigSha256: digest,
		Policy: &agentpb.BackingChangeManagedPostgresRestartPolicy{Name: observed.Policy.Name,
			MaximumRetryCount: int32(observed.Policy.MaximumRetryCount)},
	}
}

func openManagedPostgresRestartObservation(wire *agentpb.BackingChangeManagedPostgresRestartObservation) (
	ManagedPostgresRestartObservation, error,
) {
	var zero ManagedPostgresRestartObservation
	if wire == nil || RejectUnknown(wire) != nil || wire.GetPolicy() == nil || wire.GetObservedAtUnixNano() <= 0 ||
		wire.GetPostmasterStartedAtUnixNano() <= 0 {
		return zero, invalidBackingChangeDelivery()
	}
	candidate, err := DecodeStartedBackingPostgresCandidate(wire.GetCandidate())
	if err != nil {
		return zero, err
	}
	result := ManagedPostgresRestartObservation{
		Serving: PostgresServingObservation{Candidate: candidate, ServerVersion: wire.GetServerVersion(),
			PostmasterStartedAt: time.Unix(0, wire.GetPostmasterStartedAtUnixNano()).
				UTC(),
			ObservedAt: time.Unix(0, wire.GetObservedAtUnixNano()).UTC()},
		EndpointEpoch: wire.GetEndpointEpoch(),
		ConfigSHA256:  hex.EncodeToString(wire.GetConfigSha256()),
		Policy: backingchange.RestartPolicy{
			Name:              wire.GetPolicy().GetName(),
			MaximumRetryCount: int(wire.GetPolicy().GetMaximumRetryCount()),
		},
	}
	if !validManagedPostgresRestartObservation(result) {
		return zero, invalidBackingChangeDelivery()
	}
	return result, nil
}

func validManagedPostgresRestartObservation(observed ManagedPostgresRestartObservation) bool {
	serving := observed.Serving
	return serving.Validate() == nil && postgresRollbackWireInstant(serving.ObservedAt) &&
		postgresRollbackWireInstant(serving.PostmasterStartedAt) && observed.EndpointEpoch > 0 &&
		validPostgresRollbackDigest(observed.ConfigSHA256) &&
		(observed.Policy == (backingchange.RestartPolicy{Name: "no"}) || managedPostgresRestartActive(observed.Policy))
}

func (scope ManagedPostgresRestartScope) valid(authenticated workexecution.Identity) bool {
	forward, basis, report := scope.Forward, scope.Basis, scope.Switch
	candidate := basis.Serving.Candidate
	instance, err := candidate.Prepared.Generation()
	return err == nil && scope.Actor == authenticated && managedPostgresRestartActor(forward, authenticated) &&
		forward.StartedAt != nil && postgresRollbackWireInstant(*forward.StartedAt) && forward.StartedAt.Location() == time.UTC &&
		basis.Serving.Validate() == nil && !candidate.StartedAt.Before(*forward.StartedAt) && candidate.StartedAt.Before(forward.Deadline) &&
		postgresRollbackWireInstant(
			basis.Serving.ObservedAt,
		) && postgresRollbackWireInstant(basis.Serving.PostmasterStartedAt) &&
		report.GrantRevision > 0 && report.DispatchRevision > report.GrantRevision && scope.SwitchRevision > report.DispatchRevision &&
		basis.ServingRevision > scope.SwitchRevision && report.Candidate == instance && report.Authority == basis.EndpointInput &&
		validManagedEndpointReference(
			forward,
			basis.EndpointInput,
		) && validManagedEndpointReference(forward, basis.ServingProof) &&
		validManagedEndpointReference(forward, basis.SwitchProof) && basis.ServingProof != basis.SwitchProof &&
		basis.EndpointInput != basis.ServingProof && basis.EndpointInput != basis.SwitchProof &&
		postgresRollbackWireInstant(report.ObservedAt) && report.ObservedAt.Location() == time.UTC &&
		!report.ObservedAt.Before(candidate.StartedAt) && !basis.Serving.ObservedAt.Before(report.ObservedAt) &&
		validManagedPostgresRestartSwitchRuntime(report) &&
		report.Observation.Converged(basis.EndpointEpoch) && report.ConfigSHA256 == basis.ConfigSHA256 &&
		validPostgresRollbackDigest(
			basis.ConfigSHA256,
		) && managedPostgresRestartActive(basis.Policy) && scope.validReceipt()
}

func validManagedPostgresRestartSwitchRuntime(report backingchange.ManagedEndpointSwitchReport) bool {
	proxy := report.Proxy
	return validManagedForwardOriginal(report) &&
		report.Original.Runtime != report.Candidate.Runtime && report.Original.VolumeID != report.Candidate.VolumeID &&
		ids.Validate(
			ids.KindService,
			proxy.ServiceID,
		) == nil && ids.Validate(ids.KindPlan, proxy.AppliedPlanID) == nil &&
		validPostgresRollbackDigest(
			proxy.ContainerID,
		) && workloadimage.LocalIDValid(proxy.ImageID) && proxy.RenderGeneration > 0 &&
		proxy.ComposeName != "" && postgresRollbackWireInstant(proxy.StartedAt) && proxy.StartedAt.Location() == time.UTC &&
		!report.ObservedAt.Before(proxy.StartedAt)
}

func (scope ManagedPostgresRestartScope) validReceipt() bool {
	if scope.ReceiptRevision == 0 {
		return scope.ReceiptProof == (workexecution.Input{})
	}
	return scope.ReceiptRevision > scope.Basis.ServingRevision &&
		validManagedEndpointReference(scope.Forward, scope.ReceiptProof) &&
		scope.ReceiptProof != scope.Basis.ServingProof &&
		scope.ReceiptProof != scope.Basis.SwitchProof &&
		scope.ReceiptProof != scope.Basis.EndpointInput
}

func (scope ManagedPostgresRestartScope) matchesAssignment(bound BoundBackingChange) bool {
	cutover, basis, report := bound.Cutover, scope.Basis, scope.Switch
	authority := bound.ManagedEndpoint
	if !workexecution.SameAssignment(bound.Attempt, scope.Forward) || bound.Plan.Mode != backingchange.Managed ||
		authority == nil || bound.ManagedPostgresPriorTopology() == nil || bound.ManagedEndpointInput != basis.EndpointInput ||
		cutover.Pending != nil || len(cutover.Receipts) != 6 || bound.PendingGrantRevision != 0 ||
		bound.StartedPostgresCandidate == nil || *bound.StartedPostgresCandidate != basis.Serving.Candidate ||
		bound.VerifiedPostgresCandidate == nil || *bound.VerifiedPostgresCandidate != basis.Serving.Candidate.Prepared ||
		bound.StartedPostgresDispatchRevision <= 0 || bound.StartedPostgresDispatchRevision >= report.GrantRevision ||
		report.Proxy != authority.Proxy || report.Original != authority.Original ||
		ValidateManagedPostgresCandidateNetwork(basis.Serving.Candidate, *authority) != nil {
		return false
	}
	switched, serving := cutover.Receipts[4], cutover.Receipts[5]
	sealed, err := authority.Transition.Seal()
	digest := sealed.AfterDigest()
	return err == nil && switched.Effect.Step == backingchange.SwitchEndpoint &&
		serving.Effect.Step == backingchange.VerifyServing &&
		switched.Proof == basis.SwitchProof &&
		serving.Proof == basis.ServingProof &&
		serving.Effect.After == switched.Proof &&
		switched.Observed == report.Candidate &&
		serving.Observed == report.Candidate &&
		switched.ObservedEndpointEpoch == basis.EndpointEpoch &&
		serving.ObservedEndpointEpoch == basis.EndpointEpoch &&
		basis.EndpointEpoch == authority.Transition.After.Generation &&
		basis.ConfigSHA256 == hex.EncodeToString(digest[:])
}
