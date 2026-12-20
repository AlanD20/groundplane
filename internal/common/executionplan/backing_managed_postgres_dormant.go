package executionplan

import (
	"net/netip"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func EncodeManagedPostgresDormantRequest(
	attempt workexecution.Attempt,
	grantRevision int64,
	authority workexecution.Input,
	preflight *backingchange.ManagedPostgresDormantCandidatePreflight,
) (*agentpb.BackingChangeManagedPostgresDormantRequest, error) {
	if attempt.StartedAt == nil || attempt.Direction != workexecution.Forward ||
		!validManagedEndpointReference(attempt, authority) ||
		grantRevision <= 0 {
		return nil, invalidBackingChangeDelivery()
	}
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return nil, err
	}
	request := &agentpb.BackingChangeManagedPostgresDormantRequest{Attempt: identity, GrantRevision: grantRevision,
		Authority: managedEndpointWireReference(authority)}
	if preflight == nil {
		request.Action = &agentpb.BackingChangeManagedPostgresDormantRequest_Lookup{Lookup: true}
		return request, nil
	}
	proof := *preflight
	proof.Address.ProxyStartedAt, proof.Address.ObservedAt = proof.Address.ProxyStartedAt.UTC(), proof.Address.ObservedAt.UTC()
	if !validManagedDormantPreflight(attempt, authority, proof) || proof.Address.ObservedAt.Before(*attempt.StartedAt) {
		return nil, invalidBackingChangeDelivery()
	}
	raw, err := encodeManagedEndpointJSON(proof)
	if err != nil {
		return nil, err
	}
	request.Action = &agentpb.BackingChangeManagedPostgresDormantRequest_Preflight{Preflight: raw}
	return request, nil
}

func DecodeManagedPostgresDormantRequest(
	request *agentpb.BackingChangeManagedPostgresDormantRequest,
	identity workexecution.Identity,
) (
	workexecution.Attempt, workexecution.Input, *backingchange.ManagedPostgresDormantCandidatePreflight, error,
) {
	var noAttempt workexecution.Attempt
	var noAuthority workexecution.Input
	if request == nil || RejectUnknown(request) != nil || request.GetGrantRevision() <= 0 {
		return noAttempt, noAuthority, nil, invalidBackingChangeDelivery()
	}
	attempt, err := workexecution.DecodeAgentAttempt(request.GetAttempt(), identity)
	authority := managedEndpointInput(request.GetAuthority())
	if err != nil || attempt.Direction != workexecution.Forward || !validManagedEndpointReference(attempt, authority) {
		return noAttempt, noAuthority, nil, invalidBackingChangeDelivery()
	}
	switch action := request.GetAction().(type) {
	case *agentpb.BackingChangeManagedPostgresDormantRequest_Lookup:
		if action.Lookup {
			return attempt, authority, nil, nil
		}
	case *agentpb.BackingChangeManagedPostgresDormantRequest_Transfer:
		if action.Transfer {
			return attempt, authority, nil, nil
		}
	case *agentpb.BackingChangeManagedPostgresDormantRequest_Preflight:
		proof, err := decodeManagedEndpointJSON[backingchange.ManagedPostgresDormantCandidatePreflight](action.Preflight)
		if err == nil && validManagedDormantPreflight(attempt, authority, proof) {
			return attempt, authority, &proof, nil
		}
	}
	return noAttempt, noAuthority, nil, invalidBackingChangeDelivery()
}

func EncodeManagedPostgresCandidateTransferRequest(attempt workexecution.Attempt, grantRevision int64,
	authority workexecution.Input,
) (*agentpb.BackingChangeManagedPostgresDormantRequest, error) {
	request, err := EncodeManagedPostgresDormantRequest(attempt, grantRevision, authority, nil)
	if err != nil {
		return nil, err
	}
	request.Action = &agentpb.BackingChangeManagedPostgresDormantRequest_Transfer{Transfer: true}
	return request, nil
}

func EncodeManagedPostgresDormantGrant(request *agentpb.BackingChangeManagedPostgresDormantRequest,
	admission backingchange.ManagedPostgresDormantAdmission,
) (*agentpb.BackingChangeManagedPostgresDormantGrant, error) {
	effect, err := encodeManagedEndpointJSON(admission.Effect)
	if err != nil {
		return nil, err
	}
	wire := &agentpb.BackingChangeManagedPostgresDormantGrant{Accepted: proto.CloneOf(request), Effect: effect,
		DispatchRevision: admission.Revision, RecoveryRevision: admission.RecoveryRevision, ShutdownRevision: admission.ShutdownRevision,
		Replay: admission.Replay, Absent: admission.Absent, TransferRevision: admission.TransferRevision}
	if !admission.Absent && admission.TransferRevision == 0 {
		wire.Preflight, err = encodeManagedEndpointJSON(admission.Preflight)
		if err != nil {
			return nil, err
		}
		wire.AdmittedAtUnixNano = admission.AdmittedAt.UnixNano()
	}
	opened, err := OpenManagedPostgresDormantGrant(wire, request)
	if err != nil || opened.AuthorityInput != admission.AuthorityInput ||
		opened.GrantRevision != admission.GrantRevision ||
		opened.Preflight != admission.Preflight ||
		!opened.AdmittedAt.Equal(admission.AdmittedAt) ||
		opened.TransferRevision != admission.TransferRevision {
		return nil, invalidBackingChangeDelivery()
	}
	return wire, nil
}

// OpenManagedPostgresDormantGrant binds the Controller response to the exact
// request. The Agent also compares the effect, runtime and clean shutdown
// against its authenticated work before admitting a local Docker action.
func OpenManagedPostgresDormantGrant(wire *agentpb.BackingChangeManagedPostgresDormantGrant,
	request *agentpb.BackingChangeManagedPostgresDormantRequest,
) (backingchange.ManagedPostgresDormantAdmission, error) {
	var zero backingchange.ManagedPostgresDormantAdmission
	if wire == nil || RejectUnknown(wire) != nil || !proto.Equal(wire.GetAccepted(), request) {
		return zero, invalidBackingChangeDelivery()
	}
	attempt, authority, requested, err := DecodeManagedPostgresDormantRequest(
		request,
		rollbackEchoIdentity(request.GetAttempt()),
	)
	effect, effectErr := decodeManagedEndpointJSON[backingchange.Effect](wire.GetEffect())
	if err != nil || effectErr != nil || !validManagedDormantEffect(effect, attempt) ||
		wire.GetRecoveryRevision() <= request.GetGrantRevision() || wire.GetShutdownRevision() <= wire.GetRecoveryRevision() {
		return zero, invalidBackingChangeDelivery()
	}
	admission := backingchange.ManagedPostgresDormantAdmission{
		Effect:           effect,
		AuthorityInput:   authority,
		GrantRevision:    request.GetGrantRevision(),
		RecoveryRevision: wire.GetRecoveryRevision(),
		ShutdownRevision: wire.GetShutdownRevision(),
		Absent:           wire.GetAbsent(),
	}
	if request.GetTransfer() {
		if admission.Absent || wire.GetTransferRevision() <= admission.ShutdownRevision ||
			wire.GetDispatchRevision() != 0 ||
			wire.GetAdmittedAtUnixNano() != 0 ||
			len(wire.GetPreflight()) != 0 {
			return zero, invalidBackingChangeDelivery()
		}
		admission.TransferRevision, admission.Replay = wire.GetTransferRevision(), wire.GetReplay()
		return admission, nil
	}
	if wire.GetTransferRevision() != 0 {
		return zero, invalidBackingChangeDelivery()
	}
	if admission.Absent {
		if requested != nil || wire.GetReplay() || wire.GetDispatchRevision() != 0 ||
			wire.GetAdmittedAtUnixNano() != 0 ||
			len(wire.GetPreflight()) != 0 {
			return zero, invalidBackingChangeDelivery()
		}
		return admission, nil
	}
	proof, proofErr := decodeManagedEndpointJSON[backingchange.ManagedPostgresDormantCandidatePreflight](
		wire.GetPreflight(),
	)
	at := time.Unix(0, wire.GetAdmittedAtUnixNano()).UTC()
	if proofErr != nil ||
		!validManagedDormantPreflight(
			attempt,
			authority,
			proof,
		) || !validManagedEndpointTimestamp(at, attempt) || at.Before(proof.Address.ObservedAt) ||
		requested == nil && !wire.GetReplay() || requested != nil && *requested != proof ||
		wire.GetDispatchRevision() <= wire.GetShutdownRevision() {
		return zero, invalidBackingChangeDelivery()
	}
	admission.Preflight, admission.Revision, admission.AdmittedAt, admission.Replay = proof, wire.GetDispatchRevision(), at, wire.GetReplay()
	return admission, nil
}

func validManagedDormantEffect(effect backingchange.Effect, attempt workexecution.Attempt) bool {
	return effect.Plan == attempt.Input && effect.Step == backingchange.VerifyCandidate && effect.Sequence == 1 &&
		ids.Validate(ids.KindVolume, effect.Target.VolumeID) == nil && effect.CandidateInput.Validate() == nil &&
		effect.Target.Runtime == (workexecution.Input{}) && effect.After == (workexecution.Input{}) &&
		effect.FinalCommit == (workexecution.Input{}) && effect.EndpointEpoch == 0
}

func validManagedDormantPreflight(attempt workexecution.Attempt, authority workexecution.Input,
	proof backingchange.ManagedPostgresDormantCandidatePreflight,
) bool {
	address := proof.Address
	return proof.Plan == attempt.Input && proof.Authority == authority && proof.Storage.Valid() &&
		validPostgresRollbackDigest(
			address.ProxyContainerID,
		) && validPostgresRollbackDigest(address.UpstreamDockerID) &&
		validPostgresRollbackDigest(address.ConfigSHA256) && postgresRollbackWireInstant(address.ProxyStartedAt) &&
		address.ProxyStartedAt.Location() == time.UTC && validManagedEndpointTimestamp(address.ObservedAt, attempt) &&
		!address.ObservedAt.Before(
			address.ProxyStartedAt,
		) && address.CandidateIP.Is4() && address.CandidateIP.IsPrivate() &&
		address.UpstreamSubnet != (netip.Prefix{}) && address.UpstreamSubnet == address.UpstreamSubnet.Masked() &&
		address.UpstreamSubnet.Contains(address.CandidateIP) && address.ServingEpoch > 0
}
