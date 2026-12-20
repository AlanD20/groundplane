package executionplan

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	MySQLCandidateStartLookup = agentpb.BackingChangeMySQLCandidateStartAction_BACKING_CHANGE_MYSQL_CANDIDATE_START_ACTION_LOOKUP
	MySQLCandidateStartAdmit  = agentpb.BackingChangeMySQLCandidateStartAction_BACKING_CHANGE_MYSQL_CANDIDATE_START_ACTION_ADMIT
)

type MySQLCandidateStartWireIntent struct {
	Grant          backingchange.Effect
	GrantRevision  int64
	FinalDataProof workexecution.Input
	Candidate      MySQLFinalDataObservation
}

type MySQLCandidateStartWireProof struct {
	Revision    int64
	AdmittedAt  time.Time
	MayDispatch bool
}

// MySQLCandidateStartExchangeKind keeps lookup and admission waiters
// independent, even when either acknowledgement is delayed.
func MySQLCandidateStartExchangeKind(action agentpb.BackingChangeMySQLCandidateStartAction) (string, error) {
	switch action {
	case MySQLCandidateStartLookup:
		return "backing_change_mysql_candidate_start_lookup", nil
	case MySQLCandidateStartAdmit:
		return "backing_change_mysql_candidate_start_admit", nil
	default:
		return "", invalidBackingChangeDelivery()
	}
}

func EncodeMySQLCandidateStartRequest(
	attempt workexecution.Attempt,
	action agentpb.BackingChangeMySQLCandidateStartAction,
	intent MySQLCandidateStartWireIntent,
) (*agentpb.BackingChangeMySQLCandidateStartRequest, error) {
	if attempt.Direction != workexecution.Forward || attempt.StartedAt == nil || intent.Grant.Plan != attempt.Input ||
		intent.FinalDataProof.Validate() != nil || intent.Candidate.Validate() != nil {
		return nil, invalidBackingChangeDelivery()
	}
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return nil, err
	}
	digest, err := mySQLFinalDataEffectSHA(intent.Grant)
	if err != nil {
		return nil, err
	}
	fence, err := hex.DecodeString(intent.FinalDataProof.SHA256)
	if err != nil {
		return nil, err
	}
	candidate := intent.Candidate
	wire := &agentpb.BackingChangeMySQLCandidateStartRequest{
		Attempt: identity, Action: action, GrantRevision: intent.GrantRevision, EffectSha256: digest[:],
		FinalDataProof: &agentpb.WorkInputReference{InputId: intent.FinalDataProof.ID, Sha256: fence},
		Candidate: EncodeDormantBackingCandidate(
			candidate.Candidate,
		), ConsumerDockerId: candidate.ConsumerDockerID,
		Storage: encodeMySQLFenceStorage(candidate.Storage), CatalogSha256: candidate.CatalogSHA256[:],
		TreeSha256: candidate.TreeSHA256[:], Bytes: candidate.Bytes, Entries: candidate.Entries,
	}
	reopened, err := DecodeMySQLCandidateStartRequest(wire)
	if err != nil || reopened != intent {
		return nil, invalidBackingChangeDelivery()
	}
	return wire, nil
}

// DecodeMySQLCandidateStartRequest derives the closed Direct enable effect
// from its typed evidence. Callers independently authenticate the attempt.
func DecodeMySQLCandidateStartRequest(
	wire *agentpb.BackingChangeMySQLCandidateStartRequest,
) (MySQLCandidateStartWireIntent, error) {
	var zero MySQLCandidateStartWireIntent
	identity := wire.GetAttempt()
	if _, err := MySQLCandidateStartExchangeKind(wire.GetAction()); err != nil || identity == nil ||
		RejectUnknown(wire) != nil ||
		identity.GetDirection() != agentpb.WorkDirection_WORK_DIRECTION_FORWARD ||
		wire.GetGrantRevision() <= 0 ||
		!nonzeroMySQLDigest(wire.GetEffectSha256()) ||
		!nonzeroMySQLDigest(wire.GetFinalDataProof().GetSha256()) ||
		!nonzeroMySQLDigest(wire.GetCatalogSha256()) ||
		!nonzeroMySQLDigest(wire.GetTreeSha256()) {
		return zero, invalidBackingChangeDelivery()
	}
	candidate, err := DecodeDormantBackingCandidate(wire.GetCandidate())
	if err != nil {
		return zero, err
	}
	generation, err := candidate.Generation()
	if err != nil {
		return zero, err
	}
	plan := workexecution.Input{
		ID:     identity.GetInput().GetInputId(),
		SHA256: hex.EncodeToString(identity.GetInput().GetSha256()),
	}
	fence := workexecution.Input{
		ID:     wire.GetFinalDataProof().GetInputId(),
		SHA256: hex.EncodeToString(wire.GetFinalDataProof().GetSha256()),
	}
	proof := MySQLFinalDataObservation{Candidate: candidate, ConsumerDockerID: wire.GetConsumerDockerId(),
		Storage: decodeMySQLFenceStorage(wire.GetStorage()), CatalogSHA256: [sha256.Size]byte(wire.GetCatalogSha256()),
		TreeSHA256: [sha256.Size]byte(wire.GetTreeSha256()), Bytes: wire.GetBytes(), Entries: wire.GetEntries()}
	if plan.Validate() != nil || fence.Validate() != nil || proof.Validate() != nil {
		return zero, invalidBackingChangeDelivery()
	}
	effect := backingchange.Effect{
		Plan:     plan,
		Sequence: 4,
		Step:     backingchange.EnableCandidate,
		Target:   generation,
		After:    fence,
	}
	digest, err := mySQLFinalDataEffectSHA(effect)
	if err != nil || !bytes.Equal(digest[:], wire.GetEffectSha256()) {
		return zero, invalidBackingChangeDelivery()
	}
	return MySQLCandidateStartWireIntent{
		Grant:          effect,
		GrantRevision:  wire.GetGrantRevision(),
		FinalDataProof: fence,
		Candidate:      proof,
	}, nil
}

func MySQLCandidateStartRequestRoute(wire *agentpb.BackingChangeMySQLCandidateStartRequest) (string, error) {
	if _, err := DecodeMySQLCandidateStartRequest(wire); err != nil {
		return "", err
	}
	digest, err := mySQLFenceMessageDigest(wire)
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(digest[:]), nil
}

func EncodeMySQLCandidateStartAck(
	request *agentpb.BackingChangeMySQLCandidateStartRequest,
	proof *MySQLCandidateStartWireProof,
) (
	*agentpb.BackingChangeMySQLCandidateStartAck, error,
) {
	digest, err := mySQLFenceMessageDigest(request)
	if err != nil {
		return nil, err
	}
	ack := &agentpb.BackingChangeMySQLCandidateStartAck{
		Attempt:       proto.CloneOf(request.GetAttempt()),
		Action:        request.GetAction(),
		RequestSha256: digest[:],
	}
	if proof == nil {
		ack.Result = &agentpb.BackingChangeMySQLCandidateStartAck_Absent{Absent: true}
	} else {
		ack.Result = &agentpb.BackingChangeMySQLCandidateStartAck_Recorded{Recorded: &agentpb.BackingChangeMySQLCandidateStartRecorded{
			Revision: proof.Revision, AdmittedAt: timestamppb.New(proof.AdmittedAt), MayDispatch: proof.MayDispatch,
		}}
	}
	if _, err := DecodeMySQLCandidateStartAck(ack, request); err != nil {
		return nil, err
	}
	return ack, nil
}

func MySQLCandidateStartAckRoute(ack *agentpb.BackingChangeMySQLCandidateStartAck) (kind, route string, err error) {
	kind, err = MySQLCandidateStartExchangeKind(ack.GetAction())
	if err != nil || ack.GetAttempt() == nil || RejectUnknown(ack) != nil ||
		!nonzeroMySQLDigest(ack.GetRequestSha256()) {
		return "", "", invalidBackingChangeDelivery()
	}
	switch result := ack.GetResult().(type) {
	case *agentpb.BackingChangeMySQLCandidateStartAck_Absent:
		if !result.Absent || ack.GetAction() != MySQLCandidateStartLookup {
			return "", "", invalidBackingChangeDelivery()
		}
	case *agentpb.BackingChangeMySQLCandidateStartAck_Recorded:
		record := result.Recorded
		if record.GetRevision() <= 0 || record.GetAdmittedAt().CheckValid() != nil || record.GetAdmittedAt().AsTime().IsZero() ||
			record.GetMayDispatch() && ack.GetAction() != MySQLCandidateStartAdmit {
			return "", "", invalidBackingChangeDelivery()
		}
	default:
		return "", "", invalidBackingChangeDelivery()
	}
	return kind, hex.EncodeToString(ack.GetRequestSha256()), nil
}

// DecodeMySQLCandidateStartAck returns nil only for explicit absent lookup.
// A replay never carries first-dispatch authority.
func DecodeMySQLCandidateStartAck(
	ack *agentpb.BackingChangeMySQLCandidateStartAck,
	request *agentpb.BackingChangeMySQLCandidateStartRequest,
) (
	*MySQLCandidateStartWireProof, error,
) {
	_, seen, err := MySQLCandidateStartAckRoute(ack)
	expected, requestErr := MySQLCandidateStartRequestRoute(request)
	if err != nil || requestErr != nil || seen != expected || ack.GetAction() != request.GetAction() ||
		!proto.Equal(ack.GetAttempt(), request.GetAttempt()) {
		return nil, invalidBackingChangeDelivery()
	}
	record := ack.GetRecorded()
	if record == nil {
		return nil, nil
	}
	identity := request.GetAttempt()
	admittedAt := record.GetAdmittedAt().AsTime().UTC()
	if record.GetRevision() <= request.GetGrantRevision() || identity.GetAssignedAt().CheckValid() != nil ||
		identity.GetDeadline().CheckValid() != nil || admittedAt.Before(identity.GetAssignedAt().AsTime()) ||
		!admittedAt.Before(identity.GetDeadline().AsTime()) {
		return nil, invalidBackingChangeDelivery()
	}
	return &MySQLCandidateStartWireProof{
		Revision:    record.GetRevision(),
		AdmittedAt:  admittedAt,
		MayDispatch: record.GetMayDispatch(),
	}, nil
}
