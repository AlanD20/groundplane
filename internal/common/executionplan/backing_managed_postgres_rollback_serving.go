package executionplan

import (
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type ManagedPostgresRollbackServingReadback struct {
	OriginalContainerID string                             `json:"original_container_id"`
	OriginalStartedAt   time.Time                          `json:"original_started_at"`
	OriginalEndpointID  string                             `json:"original_endpoint_id"`
	ServerVersion       string                             `json:"server_version"`
	PostmasterStartedAt time.Time                          `json:"postmaster_started_at"`
	StableAlias         string                             `json:"stable_alias"`
	Route               backingendpoint.ManagedObservation `json:"route"`
	ConfigSHA256        string                             `json:"config_sha256"`
	Policy              backingchange.RestartPolicy        `json:"policy"`
	ObservedAt          time.Time                          `json:"observed_at"`
}

type ManagedPostgresRollbackServingObservation struct {
	GrantRevision    int64                                  `json:"grant_revision"`
	DispatchRevision int64                                  `json:"dispatch_revision"`
	SwitchRevision   int64                                  `json:"switch_revision"`
	SwitchProof      workexecution.Input                    `json:"switch_proof"`
	Readback         ManagedPostgresRollbackServingReadback `json:"readback"`
	Recovery         ManagedPostgresRollbackServingRecovery `json:"recovery,omitzero"`
}

type ManagedPostgresRollbackServingReceipt struct {
	Revision int64
	Proof    workexecution.Input
}

func EncodeManagedPostgresRollbackServingReport(
	attempt workexecution.Attempt,
	observed ManagedPostgresRollbackServingObservation,
) (
	*agentpb.BackingChangeManagedPostgresRollbackServingReport, error,
) {
	if observed.Recovery != (ManagedPostgresRollbackServingRecovery{}) ||
		!validManagedPostgresRollbackServingShape(attempt, observed) {
		return nil, invalidBackingChangeDelivery()
	}
	request, err := EncodeManagedPostgresRollbackServingRequest(attempt, observed.SwitchRevision, observed.SwitchProof)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangeManagedPostgresRollbackServingReport{ServingRequest: request,
		GrantRevision: observed.GrantRevision, DispatchRevision: observed.DispatchRevision,
		Readback: encodeManagedPostgresRollbackServingReadback(observed.Readback)}, nil
}

func OpenManagedPostgresRollbackServingReport(
	wire *agentpb.BackingChangeManagedPostgresRollbackServingReport,
	identity workexecution.Identity,
) (
	workexecution.Attempt, ManagedPostgresRollbackServingObservation, error,
) {
	var zero ManagedPostgresRollbackServingObservation
	if wire == nil || RejectUnknown(wire) != nil {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	attempt, revision, proof, err := OpenManagedPostgresRollbackServingRequest(wire.GetServingRequest(), identity)
	if err != nil {
		return workexecution.Attempt{}, zero, err
	}
	readback, err := openManagedPostgresRollbackServingReadback(wire.GetReadback())
	observed := ManagedPostgresRollbackServingObservation{
		GrantRevision:    wire.GetGrantRevision(),
		DispatchRevision: wire.GetDispatchRevision(),
		SwitchRevision:   revision,
		SwitchProof:      proof,
		Readback:         readback,
	}
	if err != nil || !validManagedPostgresRollbackServingShape(attempt, observed) {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	return attempt, observed, nil
}

func EncodeManagedPostgresRollbackServingAck(report *agentpb.BackingChangeManagedPostgresRollbackServingReport,
	revision int64, proof workexecution.Input,
) (*agentpb.BackingChangeManagedPostgresRollbackServingAck, error) {
	if proof.Validate() != nil {
		return nil, invalidBackingChangeDelivery()
	}
	wire := &agentpb.BackingChangeManagedPostgresRollbackServingAck{Accepted: proto.CloneOf(report),
		ReceiptRevision: revision, Proof: managedEndpointWireReference(proof)}
	if _, err := OpenManagedPostgresRollbackServingAck(wire, report); err != nil {
		return nil, err
	}
	return wire, nil
}

func OpenManagedPostgresRollbackServingAck(wire *agentpb.BackingChangeManagedPostgresRollbackServingAck,
	expectedReport *agentpb.BackingChangeManagedPostgresRollbackServingReport,
) (ManagedPostgresRollbackServingReceipt, error) {
	var zero ManagedPostgresRollbackServingReceipt
	if wire == nil || RejectUnknown(wire) != nil || !proto.Equal(wire.GetAccepted(), expectedReport) {
		return zero, invalidBackingChangeDelivery()
	}
	attempt, observed, err := OpenManagedPostgresRollbackServingReport(expectedReport,
		rollbackEchoIdentity(expectedReport.GetServingRequest().GetAttempt()))
	proof := managedEndpointInput(wire.GetProof())
	if err != nil || !validPostgresRollbackAckRevision(observed.DispatchRevision, wire.GetReceiptRevision()) ||
		!validManagedEndpointReference(attempt, proof) || proof == observed.SwitchProof {
		return zero, invalidBackingChangeDelivery()
	}
	return ManagedPostgresRollbackServingReceipt{Revision: wire.GetReceiptRevision(), Proof: proof}, nil
}

// ValidateManagedPostgresRollbackServingBefore checks pre-dispatch readiness
// and permits only the temporary disabled state or the reviewed final policy.
func ValidateManagedPostgresRollbackServingBefore(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	admission ManagedPostgresRollbackServingAdmission,
	before ManagedPostgresRollbackServingReadback,
) error {
	if scope := admission.Takeover; scope != nil {
		revision, at := scope.AnchorRevision, scope.AnchorAt
		if revision == snapshot.SwitchRevision {
			revision, at = scope.Recovery.Revision, scope.Recovery.AdmittedAt
		}
		if !admission.Replay || admission.Before == nil || *admission.Before != before ||
			admission.Revision != revision || !admission.AdmittedAt.Equal(at) || !canonicalManagedPostgresRollbackInstant(admission.AdmittedAt) ||
			admission.DispatchRevision <= scope.Recovery.Revision {
			return invalidBackingChangeDelivery()
		}
		return ValidateManagedPostgresRollbackPolicyTakeoverBefore(
			attempt,
			snapshot,
			admission.Effect,
			scope.AnchorRevision,
			scope.AnchorAt,
			scope.Recovery,
			before,
		)
	}
	if !validManagedPostgresRollbackServingAdmission(attempt, snapshot, admission) ||
		!matchesManagedPostgresRollbackServingReadback(
			attempt,
			snapshot,
			before,
		) || before.ObservedAt.Before(admission.AdmittedAt) ||
		before.Policy != (backingchange.RestartPolicy{Name: "no"}) &&
			before.Policy != snapshot.Original.Primary.RestartPolicy {
		return invalidBackingChangeDelivery()
	}
	return nil
}

// ValidateManagedPostgresRollbackServingObservation compares the final
// readback with the reserved effect and immutable dispatch observation. The
// operation owner independently checks the recorded dispatch and freshness.
func ValidateManagedPostgresRollbackServingObservation(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	admission ManagedPostgresRollbackServingAdmission,
	before ManagedPostgresRollbackServingReadback,
	observation ManagedPostgresRollbackServingObservation,
) error {
	if observation.Recovery != (ManagedPostgresRollbackServingRecovery{}) || admission.Takeover != nil {
		return invalidBackingChangeDelivery()
	}
	return validateManagedPostgresRollbackServingObservation(attempt, snapshot, admission, before, observation)
}

func validateManagedPostgresRollbackServingObservation(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	admission ManagedPostgresRollbackServingAdmission,
	before ManagedPostgresRollbackServingReadback,
	observation ManagedPostgresRollbackServingObservation,
) error {
	if err := ValidateManagedPostgresRollbackServingBefore(attempt, snapshot, admission, before); err != nil {
		return err
	}
	if admission.Before != nil && *admission.Before != before || admission.Revision != observation.GrantRevision ||
		admission.DispatchRevision != observation.DispatchRevision || observation.Readback.ObservedAt.Before(before.ObservedAt) {
		return invalidBackingChangeDelivery()
	}
	after := observation.Readback
	after.Policy, after.ObservedAt = before.Policy, before.ObservedAt
	if after != before {
		return invalidBackingChangeDelivery()
	}
	return validateManagedPostgresRollbackServingReadback(attempt, snapshot, observation)
}

func validateManagedPostgresRollbackServingReadback(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	observed ManagedPostgresRollbackServingObservation,
) error {
	if !validManagedPostgresRollbackServingShape(attempt, observed) ||
		observed.SwitchRevision != snapshot.SwitchRevision || observed.SwitchProof != snapshot.SwitchProof ||
		!matchesManagedPostgresRollbackServingSwitch(snapshot, observed.Readback) ||
		observed.Readback.Policy != snapshot.Original.Primary.RestartPolicy {
		return invalidBackingChangeDelivery()
	}
	return nil
}

func matchesManagedPostgresRollbackServingReadback(
	attempt workexecution.Attempt,
	snapshot ManagedPostgresRollbackAssignment,
	actual ManagedPostgresRollbackServingReadback,
) bool {
	return validManagedPostgresRollbackServingAttemptReadback(attempt, actual) &&
		matchesManagedPostgresRollbackServingSwitch(snapshot, actual)
}

func matchesManagedPostgresRollbackServingSwitch(
	snapshot ManagedPostgresRollbackAssignment,
	actual ManagedPostgresRollbackServingReadback,
) bool {
	switched := snapshot.Switched
	return switched != nil &&
		actual.OriginalContainerID == switched.OriginalContainerID && actual.OriginalStartedAt.Equal(switched.OriginalStartedAt) &&
		actual.OriginalEndpointID == switched.OriginalEndpointID && actual.StableAlias == backingendpoint.New(snapshot.Original.ServiceID) &&
		actual.Route == switched.Route && actual.ConfigSHA256 == switched.ConfigSHA256 && !actual.ObservedAt.Before(switched.ObservedAt)
}

func validManagedPostgresRollbackServingShape(
	attempt workexecution.Attempt,
	observed ManagedPostgresRollbackServingObservation,
) bool {
	if observed.Recovery != (ManagedPostgresRollbackServingRecovery{}) {
		return validManagedPostgresRollbackOriginalFenceScope(attempt, observed.SwitchRevision, observed.SwitchProof) &&
			observed.GrantRevision > observed.SwitchRevision && observed.DispatchRevision > observed.GrantRevision &&
			observed.Recovery.valid(attempt, observed.Recovery.Actor, observed.DispatchRevision) &&
			validManagedPostgresRollbackServingReadbackShape(observed.Readback) &&
			!observed.Readback.OriginalStartedAt.Before(*attempt.StartedAt) &&
			!observed.Readback.ObservedAt.Before(
				observed.Recovery.AdmittedAt,
			) && observed.Readback.ObservedAt.Before(observed.Recovery.ExpiresAt)
	}
	return validManagedPostgresRollbackOriginalFenceScope(attempt, observed.SwitchRevision, observed.SwitchProof) &&
		observed.GrantRevision > observed.SwitchRevision && observed.DispatchRevision > observed.GrantRevision &&
		validManagedPostgresRollbackServingAttemptReadback(attempt, observed.Readback)
}

func validManagedPostgresRollbackServingAttemptReadback(
	attempt workexecution.Attempt,
	actual ManagedPostgresRollbackServingReadback,
) bool {
	return validRunningManagedPostgresRollbackAttempt(attempt) &&
		validManagedPostgresRollbackServingReadbackShape(actual) &&
		!actual.OriginalStartedAt.Before(*attempt.StartedAt) &&
		actual.ObservedAt.Before(attempt.Deadline)
}

func validManagedPostgresRollbackServingReadbackShape(actual ManagedPostgresRollbackServingReadback) bool {
	version, err := postgres16protocol.ParseServerVersion(actual.ServerVersion)
	service, prefixed := strings.CutPrefix(actual.StableAlias, "gp-svc-")
	serviceID := string(ids.KindService) + "_" + strings.ToUpper(service)
	policy := actual.Policy
	return backupCheckpointHexID(actual.OriginalContainerID) && backupCheckpointHexID(actual.OriginalEndpointID) &&
		canonicalManagedPostgresRollbackInstant(actual.OriginalStartedAt) &&
		canonicalManagedPostgresRollbackInstant(
			actual.PostmasterStartedAt,
		) && canonicalManagedPostgresRollbackInstant(actual.ObservedAt) &&
		!actual.PostmasterStartedAt.Before(actual.OriginalStartedAt.Truncate(time.Microsecond)) &&
		!actual.ObservedAt.Before(actual.OriginalStartedAt) && !actual.ObservedAt.Before(actual.PostmasterStartedAt) &&
		err == nil && version == actual.ServerVersion && prefixed && ids.Validate(ids.KindService, serviceID) == nil &&
		backingendpoint.New(serviceID) == actual.StableAlias && actual.Route.Converged(actual.Route.ActiveGeneration) &&
		validPostgresRollbackDigest(actual.ConfigSHA256) &&
		(policy == (backingchange.RestartPolicy{Name: "no"}) || managedPostgresRestartActive(policy))
}

func encodeManagedPostgresRollbackServingReadback(
	observed ManagedPostgresRollbackServingReadback,
) *agentpb.BackingChangeManagedPostgresRollbackServingReadback {
	route := observed.Route
	return &agentpb.BackingChangeManagedPostgresRollbackServingReadback{
		OriginalContainerId:         observed.OriginalContainerID,
		OriginalStartedAtUnixNano:   observed.OriginalStartedAt.UnixNano(),
		OriginalEndpointId:          observed.OriginalEndpointID,
		ServerVersion:               observed.ServerVersion,
		PostmasterStartedAtUnixNano: observed.PostmasterStartedAt.UnixNano(),
		StableAlias:                 observed.StableAlias,
		ActiveGeneration:            route.ActiveGeneration,
		RestartGeneration:           route.RestartGeneration,
		SavedGeneration:             route.SavedGeneration,
		ConfigSha256:                observed.ConfigSHA256,
		ObservedAtUnixNano:          observed.ObservedAt.UnixNano(),
		Policy: &agentpb.BackingChangeManagedPostgresRestartPolicy{Name: observed.Policy.Name,
			MaximumRetryCount: int32(observed.Policy.MaximumRetryCount)},
	}
}

func openManagedPostgresRollbackServingReadback(wire *agentpb.BackingChangeManagedPostgresRollbackServingReadback) (
	ManagedPostgresRollbackServingReadback, error,
) {
	if wire == nil || wire.GetPolicy() == nil || RejectUnknown(wire) != nil {
		return ManagedPostgresRollbackServingReadback{}, invalidBackingChangeDelivery()
	}
	observed := ManagedPostgresRollbackServingReadback{OriginalContainerID: wire.GetOriginalContainerId(),
		OriginalStartedAt: time.Unix(0, wire.GetOriginalStartedAtUnixNano()).
			UTC(),
		OriginalEndpointID: wire.GetOriginalEndpointId(),
		ServerVersion:      wire.GetServerVersion(), PostmasterStartedAt: time.Unix(0, wire.GetPostmasterStartedAtUnixNano()).UTC(),
		StableAlias: wire.GetStableAlias(), Route: backingendpoint.ManagedObservation{ActiveGeneration: wire.GetActiveGeneration(),
			RestartGeneration: wire.GetRestartGeneration(), SavedGeneration: wire.GetSavedGeneration()}, ConfigSHA256: wire.GetConfigSha256(),
		Policy: backingchange.RestartPolicy{
			Name:              wire.GetPolicy().GetName(),
			MaximumRetryCount: int(wire.GetPolicy().GetMaximumRetryCount()),
		},
		ObservedAt: time.Unix(0, wire.GetObservedAtUnixNano()).UTC()}
	if !validManagedPostgresRollbackServingReadbackShape(observed) {
		return ManagedPostgresRollbackServingReadback{}, invalidBackingChangeDelivery()
	}
	return observed, nil
}
