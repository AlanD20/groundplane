package executionplan

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/common/workloadimage"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const maximumManagedEndpointMessageBytes = 8 * 1024

// CaptureManagedEndpointAuthority carries only reviewed route/topology evidence.
func CaptureManagedEndpointAuthority(plan backingchange.Plan, authority backingchange.ManagedEndpointAuthority) (
	[]byte, *agentpb.WorkInputReference, error,
) {
	reference, err := authority.Reference(plan)
	if err != nil {
		return nil, nil, err
	}
	authority.Proxy.StartedAt = authority.Proxy.StartedAt.UTC()
	payload, err := encodeManagedEndpointJSON(authority)
	if err != nil {
		return nil, nil, err
	}
	return payload, managedEndpointWireReference(reference), nil
}

func OpenManagedEndpointAuthority(
	plan backingchange.Plan,
	hostID string,
	raw []byte,
	wire *agentpb.WorkInputReference,
) (
	backingchange.ManagedEndpointAuthority, workexecution.Input, error,
) {
	var zero backingchange.ManagedEndpointAuthority
	authority, err := decodeManagedEndpointJSON[backingchange.ManagedEndpointAuthority](raw)
	if err != nil || authority.HostID != hostID {
		return zero, workexecution.Input{}, invalidBackingChangeDelivery()
	}
	canonical, expected, err := CaptureManagedEndpointAuthority(plan, authority)
	if err != nil || wire == nil || RejectUnknown(wire) != nil || !bytes.Equal(canonical, raw) ||
		!proto.Equal(expected, wire) {
		return zero, workexecution.Input{}, invalidBackingChangeDelivery()
	}
	return authority, managedEndpointInput(wire), nil
}

func EncodeManagedEndpointRequest(attempt workexecution.Attempt, grantRevision int64, authority workexecution.Input) (
	*agentpb.BackingChangeManagedEndpointRequest, error,
) {
	if attempt.StartedAt == nil || !validManagedEndpointReference(attempt, authority) || grantRevision <= 0 ||
		attempt.Direction != workexecution.Forward {
		return nil, invalidBackingChangeDelivery()
	}
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangeManagedEndpointRequest{Attempt: identity, GrantRevision: grantRevision,
		Authority: managedEndpointWireReference(authority)}, nil
}

func DecodeManagedEndpointRequest(
	request *agentpb.BackingChangeManagedEndpointRequest,
	identity workexecution.Identity,
) (
	workexecution.Attempt, workexecution.Input, error,
) {
	if request == nil || RejectUnknown(request) != nil || request.GetGrantRevision() <= 0 {
		return workexecution.Attempt{}, workexecution.Input{}, invalidBackingChangeDelivery()
	}
	attempt, err := workexecution.DecodeAgentAttempt(request.GetAttempt(), identity)
	if err != nil {
		return workexecution.Attempt{}, workexecution.Input{}, err
	}
	reference := managedEndpointInput(request.GetAuthority())
	if attempt.Direction != workexecution.Forward || !validManagedEndpointReference(attempt, reference) {
		return workexecution.Attempt{}, workexecution.Input{}, invalidBackingChangeDelivery()
	}
	return attempt, reference, nil
}

func EncodeManagedEndpointAdmission(
	request *agentpb.BackingChangeManagedEndpointRequest,
	admission backingchange.ManagedEndpointAdmission,
) (
	*agentpb.BackingChangeManagedEndpointAdmission, error,
) {
	effect, err := encodeManagedEndpointJSON(admission.Effect)
	if err != nil {
		return nil, err
	}
	wire := &agentpb.BackingChangeManagedEndpointAdmission{Accepted: proto.CloneOf(request), Effect: effect,
		DispatchRevision: admission.Revision, AdmittedAtUnixNano: admission.AdmittedAt.UnixNano(), Replay: admission.Replay}
	decoded, err := OpenManagedEndpointAdmission(wire, request)
	if err != nil || decoded.AuthorityInput != admission.AuthorityInput ||
		decoded.GrantRevision != admission.GrantRevision {
		return nil, invalidBackingChangeDelivery()
	}
	return wire, nil
}

// OpenManagedEndpointAdmission binds the returned data to the exact request.
// The Agent must then compare Effect and AuthorityInput with the authenticated
// work assignment before supplying its opened Authority to the local switch.
func OpenManagedEndpointAdmission(
	wire *agentpb.BackingChangeManagedEndpointAdmission,
	request *agentpb.BackingChangeManagedEndpointRequest,
) (
	backingchange.ManagedEndpointAdmission, error,
) {
	var zero backingchange.ManagedEndpointAdmission
	if wire == nil || RejectUnknown(wire) != nil || !proto.Equal(wire.GetAccepted(), request) {
		return zero, invalidBackingChangeDelivery()
	}
	attempt, reference, err := DecodeManagedEndpointRequest(request, rollbackEchoIdentity(request.GetAttempt()))
	effect, effectErr := decodeManagedEndpointJSON[backingchange.Effect](wire.GetEffect())
	at := time.Unix(0, wire.GetAdmittedAtUnixNano()).UTC()
	if err != nil || effectErr != nil || !validManagedEndpointEffect(effect, attempt) ||
		wire.GetDispatchRevision() <= request.GetGrantRevision() || !validManagedEndpointTimestamp(at, attempt) {
		return zero, invalidBackingChangeDelivery()
	}
	return backingchange.ManagedEndpointAdmission{
		AuthorityInput: reference,
		Effect:         effect,
		GrantRevision:  request.GetGrantRevision(),
		Revision:       wire.GetDispatchRevision(),
		AdmittedAt:     at,
		Replay:         wire.GetReplay(),
	}, nil
}

func EncodeManagedEndpointReport(attempt workexecution.Attempt, report backingchange.ManagedEndpointSwitchReport) (
	*agentpb.BackingChangeManagedEndpointReport, error,
) {
	if attempt.StartedAt == nil || report.ObservedAt.Before(*attempt.StartedAt) ||
		!validManagedEndpointReport(report, attempt) {
		return nil, invalidBackingChangeDelivery()
	}
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return nil, err
	}
	raw, err := encodeManagedEndpointJSON(report)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangeManagedEndpointReport{Attempt: identity, Report: raw}, nil
}

func DecodeManagedEndpointReport(wire *agentpb.BackingChangeManagedEndpointReport, identity workexecution.Identity) (
	workexecution.Attempt, backingchange.ManagedEndpointSwitchReport, error,
) {
	var zero backingchange.ManagedEndpointSwitchReport
	if wire == nil || RejectUnknown(wire) != nil {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	attempt, err := workexecution.DecodeAgentAttempt(wire.GetAttempt(), identity)
	report, reportErr := decodeManagedEndpointJSON[backingchange.ManagedEndpointSwitchReport](wire.GetReport())
	if err != nil || reportErr != nil || !validManagedEndpointReport(report, attempt) {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	return attempt, report, nil
}

func EncodeManagedEndpointAck(
	request *agentpb.BackingChangeManagedEndpointReport,
	receipt backingchange.Receipt,
	revision int64,
) (
	*agentpb.BackingChangeManagedEndpointAck, error,
) {
	raw, err := encodeManagedEndpointJSON(receipt)
	if err != nil {
		return nil, err
	}
	wire := &agentpb.BackingChangeManagedEndpointAck{
		Accepted:        proto.CloneOf(request),
		Receipt:         raw,
		ReceiptRevision: revision,
	}
	if _, _, err := OpenManagedEndpointAck(wire, request); err != nil {
		return nil, err
	}
	return wire, nil
}

func OpenManagedEndpointAck(
	wire *agentpb.BackingChangeManagedEndpointAck,
	request *agentpb.BackingChangeManagedEndpointReport,
) (
	backingchange.Receipt, int64, error,
) {
	var zero backingchange.Receipt
	if wire == nil || RejectUnknown(wire) != nil || !proto.Equal(wire.GetAccepted(), request) {
		return zero, 0, invalidBackingChangeDelivery()
	}
	attempt, report, err := DecodeManagedEndpointReport(request, rollbackEchoIdentity(request.GetAttempt()))
	receipt, receiptErr := decodeManagedEndpointJSON[backingchange.Receipt](wire.GetReceipt())
	if err != nil || receiptErr != nil || !validManagedEndpointEffect(receipt.Effect, attempt) ||
		receipt.Effect.Target != report.Candidate || receipt.Observed != report.Candidate ||
		receipt.ObservedEndpointEpoch != receipt.Effect.EndpointEpoch || !report.Observation.Converged(receipt.ObservedEndpointEpoch) ||
		receipt.FinalCommit != (workexecution.Input{}) || !validManagedEndpointReference(attempt, receipt.Proof) ||
		receipt.Proof == report.Authority || wire.GetReceiptRevision() <= report.DispatchRevision {
		return zero, 0, invalidBackingChangeDelivery()
	}
	return receipt, wire.GetReceiptRevision(), nil
}

func validManagedEndpointReport(report backingchange.ManagedEndpointSwitchReport, attempt workexecution.Attempt) bool {
	return attempt.Direction == workexecution.Forward && validManagedEndpointReference(attempt, report.Authority) &&
		report.GrantRevision > 0 && report.DispatchRevision > report.GrantRevision && report.Candidate.Runtime.Validate() == nil &&
		ids.Validate(ids.KindVolume, report.Candidate.VolumeID) == nil && report.Original != report.Candidate &&
		ids.Validate(
			ids.KindService,
			report.Proxy.ServiceID,
		) == nil && validPostgresRollbackDigest(report.Proxy.ContainerID) &&
		workloadimage.LocalIDValid(report.Proxy.ImageID) && validPostgresRollbackDigest(report.ConfigSHA256) &&
		postgresRollbackWireInstant(report.Proxy.StartedAt) && report.Proxy.StartedAt.Location() == time.UTC &&
		validManagedEndpointTimestamp(
			report.ObservedAt,
			attempt,
		) && !report.ObservedAt.Before(report.Proxy.StartedAt) &&
		report.Observation.Converged(report.Observation.ActiveGeneration)
}

func validManagedEndpointEffect(effect backingchange.Effect, attempt workexecution.Attempt) bool {
	return effect.Plan == attempt.Input && effect.Step == backingchange.SwitchEndpoint && effect.Sequence == 5 &&
		effect.EndpointEpoch > 0 && effect.Target.Runtime.Validate() == nil && ids.Validate(ids.KindVolume, effect.Target.VolumeID) == nil &&
		effect.After.Validate() == nil && effect.CandidateInput == (workexecution.Input{}) && effect.FinalCommit == (workexecution.Input{})
}

func validManagedEndpointTimestamp(at time.Time, attempt workexecution.Attempt) bool {
	return postgresRollbackWireInstant(at) && at.Location() == time.UTC && !at.Before(attempt.AssignedAt) &&
		at.Before(attempt.Deadline)
}

func validManagedEndpointReference(attempt workexecution.Attempt, reference workexecution.Input) bool {
	return reference.Validate() == nil && reference.ID == attempt.Input.ID && reference != attempt.Input
}

func managedEndpointInput(wire *agentpb.WorkInputReference) workexecution.Input {
	return workexecution.Input{ID: wire.GetInputId(), SHA256: hex.EncodeToString(wire.GetSha256())}
}

func managedEndpointWireReference(reference workexecution.Input) *agentpb.WorkInputReference {
	digest, _ := hex.DecodeString(reference.SHA256)
	return &agentpb.WorkInputReference{InputId: reference.ID, Sha256: digest}
}

func encodeManagedEndpointJSON(value any) ([]byte, error) {
	raw, err := json.Marshal(value)
	if err != nil {
		return nil, errs.Wrap(errs.KindInternal, err)
	}
	if len(raw) > maximumManagedEndpointMessageBytes {
		return nil, invalidBackingChangeDelivery()
	}
	return raw, nil
}

func decodeManagedEndpointJSON[T any](raw []byte) (T, error) {
	var value, zero T
	if len(raw) == 0 || len(raw) > maximumManagedEndpointMessageBytes || json.Unmarshal(raw, &value) != nil {
		return zero, invalidBackingChangeDelivery()
	}
	canonical, err := encodeManagedEndpointJSON(value)
	if err != nil || !bytes.Equal(raw, canonical) {
		return zero, invalidBackingChangeDelivery()
	}
	return value, nil
}
