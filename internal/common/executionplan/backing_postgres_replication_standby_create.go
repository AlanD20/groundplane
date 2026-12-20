package executionplan

import (
	"encoding/json"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const PostgresReplicationStandbyCreateExchangeKind = "backing_change_postgres_replication_standby_create"

type PostgresReplicationStandbyCreateAction string

const (
	PostgresReplicationStandbyCreateAdmissionLookup PostgresReplicationStandbyCreateAction = "admission_lookup"
	PostgresReplicationStandbyCreateAdmit           PostgresReplicationStandbyCreateAction = "admit"
	PostgresReplicationStandbyCreateReceiptLookup   PostgresReplicationStandbyCreateAction = "receipt_lookup"
	PostgresReplicationStandbyCreateReceipt         PostgresReplicationStandbyCreateAction = "receipt"
)

type PostgresReplicationStandbyCreateRequest struct {
	VerifyCandidateRevision int64
	Action                  PostgresReplicationStandbyCreateAction
	Preflight               *backingchange.PostgresReplicationStandbyCreatePreflight
	Observation             *backingchange.PostgresReplicationStandbyCreatedObservation
}

type PostgresReplicationStandbyCreateReply struct {
	Revision    int64
	RecordedAt  time.Time
	Evidence    workexecution.Input
	Replay      bool
	Grant       *backingchange.PostgresReplicationStandbyCreateGrant
	Observation *backingchange.PostgresReplicationStandbyCreatedObservation
}

func EncodePostgresReplicationStandbyCreateRequest(
	attempt workexecution.Attempt,
	request PostgresReplicationStandbyCreateRequest,
) (*agentpb.BackingChangePostgresReplicationStandbyCreateRequest, error) {
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil || !validStandbyCreateRequest(attempt, request) {
		return nil, invalidBackingChangeDelivery()
	}
	wire := &agentpb.BackingChangePostgresReplicationStandbyCreateRequest{Attempt: identity,
		VerifyCandidateRevision: request.VerifyCandidateRevision, StartedAtUnixNano: attempt.StartedAt.UnixNano()}
	switch request.Action {
	case PostgresReplicationStandbyCreateAdmissionLookup:
		wire.Action = &agentpb.BackingChangePostgresReplicationStandbyCreateRequest_AdmissionLookup{
			AdmissionLookup: true,
		}
	case PostgresReplicationStandbyCreateReceiptLookup:
		wire.Action = &agentpb.BackingChangePostgresReplicationStandbyCreateRequest_ReceiptLookup{ReceiptLookup: true}
	case PostgresReplicationStandbyCreateAdmit:
		raw, err := json.Marshal(request.Preflight)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationStandbyCreateRequest_Preflight{Preflight: raw}
	case PostgresReplicationStandbyCreateReceipt:
		raw, err := json.Marshal(request.Observation)
		if err != nil {
			return nil, err
		}
		wire.Action = &agentpb.BackingChangePostgresReplicationStandbyCreateRequest_Observation{Observation: raw}
	}
	return wire, nil
}

func OpenPostgresReplicationStandbyCreateRequest(
	wire *agentpb.BackingChangePostgresReplicationStandbyCreateRequest,
	authenticated workexecution.Identity,
) (workexecution.Attempt, PostgresReplicationStandbyCreateRequest, error) {
	var zero PostgresReplicationStandbyCreateRequest
	attempt, err := workexecution.DecodeAgentAttempt(wire.GetAttempt(), authenticated)
	if err != nil || RejectUnknown(wire) != nil ||
		!openPostgresReplicationStandbyStartedAt(&attempt, wire.GetStartedAtUnixNano()) {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	request := PostgresReplicationStandbyCreateRequest{VerifyCandidateRevision: wire.GetVerifyCandidateRevision()}
	switch action := wire.GetAction().(type) {
	case *agentpb.BackingChangePostgresReplicationStandbyCreateRequest_AdmissionLookup:
		if action != nil && action.AdmissionLookup {
			request.Action = PostgresReplicationStandbyCreateAdmissionLookup
		}
	case *agentpb.BackingChangePostgresReplicationStandbyCreateRequest_ReceiptLookup:
		if action != nil && action.ReceiptLookup {
			request.Action = PostgresReplicationStandbyCreateReceiptLookup
		}
	case *agentpb.BackingChangePostgresReplicationStandbyCreateRequest_Preflight:
		request.Preflight = new(backingchange.PostgresReplicationStandbyCreatePreflight)
		if action != nil && decodePostgresBridgeCanonical(action.Preflight, request.Preflight) == nil {
			request.Action = PostgresReplicationStandbyCreateAdmit
		}
	case *agentpb.BackingChangePostgresReplicationStandbyCreateRequest_Observation:
		request.Observation = new(backingchange.PostgresReplicationStandbyCreatedObservation)
		if action != nil && decodePostgresBridgeCanonical(action.Observation, request.Observation) == nil {
			request.Action = PostgresReplicationStandbyCreateReceipt
		}
	}
	if !validStandbyCreateRequest(attempt, request) {
		return workexecution.Attempt{}, zero, invalidBackingChangeDelivery()
	}
	return attempt, request, nil
}

func PostgresReplicationStandbyCreateRequestRoute(
	wire *agentpb.BackingChangePostgresReplicationStandbyCreateRequest,
) (string, error) {
	if wire.GetAttempt() == nil || wire.GetVerifyCandidateRevision() <= 0 || RejectUnknown(wire) != nil {
		return "", invalidBackingChangeDelivery()
	}
	return postgresReplicationStandbyWireDigest(wire)
}

func EncodePostgresReplicationStandbyCreateReply(request *agentpb.BackingChangePostgresReplicationStandbyCreateRequest,
	authenticated workexecution.Identity, reply PostgresReplicationStandbyCreateReply,
) (*agentpb.BackingChangePostgresReplicationStandbyCreateReply, error) {
	attempt, opened, err := OpenPostgresReplicationStandbyCreateRequest(request, authenticated)
	if err != nil || !validStandbyCreateReply(attempt, opened, reply) {
		return nil, invalidBackingChangeDelivery()
	}
	wire := &agentpb.BackingChangePostgresReplicationStandbyCreateReply{
		Accepted:           proto.CloneOf(request),
		Revision:           reply.Revision,
		RecordedAtUnixNano: reply.RecordedAt.UnixNano(),
		Replay:             reply.Replay,
	}
	if reply.Grant != nil {
		raw, err := json.Marshal(reply.Grant)
		if err != nil {
			return nil, err
		}
		wire.Result = &agentpb.BackingChangePostgresReplicationStandbyCreateReply_Grant{Grant: raw}
		return wire, nil
	}
	raw, err := json.Marshal(reply.Observation)
	if err != nil {
		return nil, err
	}
	wire.Evidence = managedEndpointWireReference(reply.Evidence)
	wire.Result = &agentpb.BackingChangePostgresReplicationStandbyCreateReply_Observation{Observation: raw}
	return wire, nil
}

func OpenPostgresReplicationStandbyCreateReply(wire *agentpb.BackingChangePostgresReplicationStandbyCreateReply,
	expected *agentpb.BackingChangePostgresReplicationStandbyCreateRequest, authenticated workexecution.Identity,
) (PostgresReplicationStandbyCreateReply, error) {
	var zero PostgresReplicationStandbyCreateReply
	if expected == nil || RejectUnknown(wire) != nil || !proto.Equal(expected, wire.GetAccepted()) {
		return zero, invalidBackingChangeDelivery()
	}
	attempt, request, err := OpenPostgresReplicationStandbyCreateRequest(expected, authenticated)
	if err != nil {
		return zero, err
	}
	reply := PostgresReplicationStandbyCreateReply{
		Revision:   wire.GetRevision(),
		RecordedAt: time.Unix(0, wire.GetRecordedAtUnixNano()).UTC(),
		Replay:     wire.GetReplay(),
		Evidence:   managedEndpointInput(wire.GetEvidence()),
	}
	switch result := wire.GetResult().(type) {
	case *agentpb.BackingChangePostgresReplicationStandbyCreateReply_Grant:
		reply.Grant = new(backingchange.PostgresReplicationStandbyCreateGrant)
		if result == nil || wire.GetEvidence() != nil || decodePostgresBridgeCanonical(result.Grant, reply.Grant) != nil {
			return zero, invalidBackingChangeDelivery()
		}
	case *agentpb.BackingChangePostgresReplicationStandbyCreateReply_Observation:
		reply.Observation = new(backingchange.PostgresReplicationStandbyCreatedObservation)
		if result == nil || decodePostgresBridgeCanonical(result.Observation, reply.Observation) != nil {
			return zero, invalidBackingChangeDelivery()
		}
	default:
		return zero, invalidBackingChangeDelivery()
	}
	if !validStandbyCreateReply(attempt, request, reply) {
		return zero, invalidBackingChangeDelivery()
	}
	return reply, nil
}

func validStandbyCreateRequest(attempt workexecution.Attempt, request PostgresReplicationStandbyCreateRequest) bool {
	if attempt.Direction != workexecution.Forward || attempt.StartedAt == nil || attempt.FinishedAt != nil ||
		!validPostgresBridgeWireInstant(
			*attempt.StartedAt,
			attempt.AssignedAt,
			attempt.Deadline,
		) || request.VerifyCandidateRevision <= 0 {
		return false
	}
	switch request.Action {
	case PostgresReplicationStandbyCreateAdmissionLookup, PostgresReplicationStandbyCreateReceiptLookup:
		return request.Preflight == nil && request.Observation == nil
	case PostgresReplicationStandbyCreateAdmit:
		return request.Preflight != nil && request.Observation == nil &&
			validStandbyCreatePreflight(attempt, request.VerifyCandidateRevision, *request.Preflight)
	case PostgresReplicationStandbyCreateReceipt:
		return request.Preflight == nil && request.Observation != nil &&
			validStandbyCreatedObservation(attempt, request.VerifyCandidateRevision, *request.Observation)
	}
	return false
}

func validStandbyCreatePreflight(
	attempt workexecution.Attempt,
	verifyRevision int64,
	preflight backingchange.PostgresReplicationStandbyCreatePreflight,
) bool {
	return preflight.MaterialRevision > verifyRevision &&
		preflight.SourceReceiptRevision > preflight.MaterialRevision &&
		validManagedEndpointReference(attempt, preflight.MaterialEvidence) &&
		validManagedEndpointReference(attempt, preflight.SourceReceiptEvidence) &&
		preflight.MaterialEvidence != preflight.SourceReceiptEvidence &&
		preflight.NameVacant &&
		preflight.AccessVolumeVacant &&
		preflight.Placement.Validate(attempt.ID) == nil &&
		validPostgresBridgeWireInstant(preflight.ObservedAt, *attempt.StartedAt, attempt.Deadline)
}

func validStandbyCreatedObservation(
	attempt workexecution.Attempt,
	verifyRevision int64,
	observed backingchange.PostgresReplicationStandbyCreatedObservation,
) bool {
	return observed.GrantRevision > verifyRevision && observed.CreatedOnly &&
		validPostgresRollbackDigest(observed.ContainerID) &&
		observed.Placement.Validate(attempt.ID) == nil &&
		validPostgresBridgeWireInstant(observed.CreatedAt, *attempt.StartedAt, attempt.Deadline) &&
		validPostgresBridgeWireInstant(observed.ObservedAt, observed.CreatedAt, attempt.Deadline)
}

func validStandbyCreateReply(
	attempt workexecution.Attempt,
	request PostgresReplicationStandbyCreateRequest,
	reply PostgresReplicationStandbyCreateReply,
) bool {
	if reply.Revision <= request.VerifyCandidateRevision ||
		!validPostgresBridgeWireInstant(reply.RecordedAt, *attempt.StartedAt, attempt.Deadline) {
		return false
	}
	grant, observed := reply.Grant, reply.Observation
	switch request.Action {
	case PostgresReplicationStandbyCreateAdmissionLookup, PostgresReplicationStandbyCreateAdmit:
		return grant != nil && observed == nil && reply.Evidence == (workexecution.Input{}) &&
			validStandbyCreatePreflight(
				attempt,
				request.VerifyCandidateRevision,
				grant.Preflight,
			) && grant.Revision == reply.Revision &&
			grant.Revision > grant.Preflight.SourceReceiptRevision && grant.Replay == reply.Replay &&
			grant.AdmittedAt.Equal(reply.RecordedAt) && !grant.AdmittedAt.Before(grant.Preflight.ObservedAt) &&
			postgresRollbackWireInstant(grant.ExpiresAt) && grant.ExpiresAt.Location() == time.UTC &&
			grant.ExpiresAt.After(
				grant.AdmittedAt,
			) && !grant.ExpiresAt.After(attempt.Deadline.UTC().Truncate(time.Second)) &&
			grant.ExpiresAt.Sub(grant.AdmittedAt) <= backingchange.PostgresReplicationStandbyCreateWindow &&
			(request.Preflight != nil && *request.Preflight == grant.Preflight || request.Preflight == nil && reply.Replay)
	case PostgresReplicationStandbyCreateReceiptLookup, PostgresReplicationStandbyCreateReceipt:
		return grant == nil && observed != nil && validManagedEndpointReference(attempt, reply.Evidence) &&
			observed.GrantRevision < reply.Revision &&
			validStandbyCreatedObservation(attempt, request.VerifyCandidateRevision, *observed) &&
			!reply.RecordedAt.Before(observed.ObservedAt) &&
			(request.Observation != nil && *request.Observation == *observed || request.Observation == nil && reply.Replay)
	}
	return false
}
