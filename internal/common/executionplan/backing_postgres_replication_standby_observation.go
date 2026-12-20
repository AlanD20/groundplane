package executionplan

import (
	"encoding/json"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const PostgresReplicationStandbyObservationExchangeKind = "backing_change_postgres_replication_standby_observation"

type PostgresReplicationStandbyObservationRequest struct {
	VerifyCandidateRevision int64
	LaunchRevision          int64
	Observation             *backingchange.PostgresReplicationStandbyObservation
}

type PostgresReplicationStandbyObservationReceipt struct {
	Observation backingchange.PostgresReplicationStandbyObservation
	Revision    int64
	RecordedAt  time.Time
	Evidence    workexecution.Input
}

func EncodePostgresReplicationStandbyObservationRequest(
	attempt workexecution.Attempt,
	request PostgresReplicationStandbyObservationRequest,
) (*agentpb.BackingChangePostgresReplicationStandbyObservationRequest, error) {
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil || !validPostgresReplicationStandbyObservationRequest(attempt, request) {
		return nil, invalidBackingChangeDelivery()
	}
	wire := &agentpb.BackingChangePostgresReplicationStandbyObservationRequest{Attempt: identity,
		VerifyCandidateRevision: request.VerifyCandidateRevision, LaunchRevision: request.LaunchRevision,
		StartedAtUnixNano: attempt.StartedAt.UnixNano()}
	if request.Observation == nil {
		wire.Mode = &agentpb.BackingChangePostgresReplicationStandbyObservationRequest_ReceiptLookup{
			ReceiptLookup: true,
		}
		return wire, nil
	}
	raw, err := json.Marshal(request.Observation)
	if err != nil {
		return nil, err
	}
	wire.Mode = &agentpb.BackingChangePostgresReplicationStandbyObservationRequest_Observation{Observation: raw}
	return wire, nil
}

func OpenPostgresReplicationStandbyObservationRequest(
	wire *agentpb.BackingChangePostgresReplicationStandbyObservationRequest,
	authenticated workexecution.Identity,
) (workexecution.Attempt, PostgresReplicationStandbyObservationRequest, error) {
	var zero PostgresReplicationStandbyObservationRequest
	attempt, err := workexecution.DecodeAgentAttempt(wire.GetAttempt(), authenticated)
	if err != nil || RejectUnknown(wire) != nil {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	if !openPostgresReplicationStandbyStartedAt(&attempt, wire.GetStartedAtUnixNano()) {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	request := PostgresReplicationStandbyObservationRequest{
		VerifyCandidateRevision: wire.GetVerifyCandidateRevision(),
		LaunchRevision:          wire.GetLaunchRevision(),
	}
	switch mode := wire.GetMode().(type) {
	case *agentpb.BackingChangePostgresReplicationStandbyObservationRequest_ReceiptLookup:
		if mode == nil || !mode.ReceiptLookup {
			return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
		}
	case *agentpb.BackingChangePostgresReplicationStandbyObservationRequest_Observation:
		if mode == nil {
			return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
		}
		request.Observation = new(backingchange.PostgresReplicationStandbyObservation)
		if err := decodePostgresBridgeCanonical(mode.Observation, request.Observation); err != nil {
			return workexecution.Attempt{}, zero, err
		}
	default:
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	if !validPostgresReplicationStandbyObservationRequest(attempt, request) {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	return attempt, request, nil
}

func PostgresReplicationStandbyObservationRequestRoute(
	wire *agentpb.BackingChangePostgresReplicationStandbyObservationRequest,
) (string, error) {
	if wire.GetAttempt() == nil || wire.GetVerifyCandidateRevision() <= 0 ||
		wire.GetLaunchRevision() <= wire.GetVerifyCandidateRevision() || RejectUnknown(wire) != nil {
		return "", invalidBackingChangeDelivery()
	}
	return postgresReplicationStandbyWireDigest(wire)
}

func EncodePostgresReplicationStandbyObservationReply(
	request *agentpb.BackingChangePostgresReplicationStandbyObservationRequest,
	authenticated workexecution.Identity,
	receipt PostgresReplicationStandbyObservationReceipt,
) (*agentpb.BackingChangePostgresReplicationStandbyObservationReply, error) {
	raw, err := json.Marshal(receipt.Observation)
	if err != nil {
		return nil, err
	}
	wire := &agentpb.BackingChangePostgresReplicationStandbyObservationReply{
		Accepted:           proto.CloneOf(request),
		Observation:        raw,
		ReceiptRevision:    receipt.Revision,
		RecordedAtUnixNano: receipt.RecordedAt.UnixNano(),
		Evidence:           managedEndpointWireReference(receipt.Evidence),
	}
	if _, err := OpenPostgresReplicationStandbyObservationReply(wire, request, authenticated); err != nil {
		return nil, err
	}
	return wire, nil
}

func OpenPostgresReplicationStandbyObservationReply(
	wire *agentpb.BackingChangePostgresReplicationStandbyObservationReply,
	expected *agentpb.BackingChangePostgresReplicationStandbyObservationRequest,
	authenticated workexecution.Identity,
) (PostgresReplicationStandbyObservationReceipt, error) {
	var zero PostgresReplicationStandbyObservationReceipt
	if expected == nil || RejectUnknown(wire) != nil || !proto.Equal(expected, wire.GetAccepted()) {
		return zero, invalidBackingChangeDelivery()
	}
	attempt, request, err := OpenPostgresReplicationStandbyObservationRequest(expected, authenticated)
	if err != nil {
		return zero, err
	}
	var observed backingchange.PostgresReplicationStandbyObservation
	if err := decodePostgresBridgeCanonical(wire.GetObservation(), &observed); err != nil {
		return zero, err
	}
	recorded := time.Unix(0, wire.GetRecordedAtUnixNano()).UTC()
	evidence := managedEndpointInput(wire.GetEvidence())
	if !validPostgresReplicationStandbyObservation(attempt, request.LaunchRevision, observed) ||
		!validPostgresBridgeWireInstant(recorded, observed.ObservedAt, attempt.Deadline) ||
		wire.GetReceiptRevision() <= request.LaunchRevision || evidence.Validate() != nil || evidence.ID != attempt.Input.ID ||
		request.Observation != nil && *request.Observation != observed {
		return zero, invalidBackingChangeDelivery()
	}
	return PostgresReplicationStandbyObservationReceipt{
		Observation: observed,
		Revision:    wire.GetReceiptRevision(),
		RecordedAt:  recorded,
		Evidence:    evidence,
	}, nil
}

func validPostgresReplicationStandbyObservationRequest(
	attempt workexecution.Attempt,
	request PostgresReplicationStandbyObservationRequest,
) bool {
	return attempt.Direction == workexecution.Forward && attempt.StartedAt != nil && attempt.FinishedAt == nil &&
		validPostgresBridgeWireInstant(*attempt.StartedAt, attempt.AssignedAt, attempt.Deadline) &&
		request.VerifyCandidateRevision > 0 && request.LaunchRevision > request.VerifyCandidateRevision && (request.Observation == nil ||
		validPostgresReplicationStandbyObservation(attempt, request.LaunchRevision, *request.Observation))
}

func validPostgresReplicationStandbyObservation(
	attempt workexecution.Attempt,
	launchRevision int64,
	observation backingchange.PostgresReplicationStandbyObservation,
) bool {
	return observation.LaunchRevision == launchRevision && observation.Validate() == nil &&
		validPostgresBridgeWireInstant(observation.StartedAt, *attempt.StartedAt, attempt.Deadline) &&
		validPostgresBridgeWireInstant(observation.ObservedAt, observation.StartedAt, attempt.Deadline)
}
