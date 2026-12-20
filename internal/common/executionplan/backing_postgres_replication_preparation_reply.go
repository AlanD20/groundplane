package executionplan

import (
	"encoding/json"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type PostgresReplicationPreparationReply struct {
	Revision     int64
	RecordedAt   time.Time
	Replay       bool
	SlotGrant    *backingchange.PostgresReplicationSlotGrant
	SlotReceipt  *backingchange.PostgresReplicationSlotReceipt
	SeedLaunch   *backingchange.PostgresReplicationSeedLaunch
	WALGrant     *backingchange.PostgresReplicationWALInstallGrant
	WALInstalled *backingchange.PostgresReplicationWALInstalled
	Evidence     workexecution.Input
}

func EncodePostgresReplicationPreparationReply(request *agentpb.BackingChangePostgresReplicationPreparationRequest,
	identity workexecution.Identity, reply PostgresReplicationPreparationReply,
) (*agentpb.BackingChangePostgresReplicationPreparationReply, error) {
	attempt, expected, err := DecodePostgresReplicationPreparationRequest(request, identity)
	if err != nil || !reply.valid(attempt, expected) {
		return nil, invalidBackingChangeDelivery()
	}
	wire := &agentpb.BackingChangePostgresReplicationPreparationReply{
		Request: proto.CloneOf(
			request,
		), Revision: reply.Revision, RecordedAt: timestamppb.New(reply.RecordedAt), Replay: reply.Replay,
	}
	switch {
	case reply.SlotGrant != nil:
		raw, err := json.Marshal(reply.SlotGrant)
		if err != nil {
			return nil, err
		}
		wire.Result = &agentpb.BackingChangePostgresReplicationPreparationReply_SlotGrant{SlotGrant: raw}
	case reply.SlotReceipt != nil:
		raw, err := json.Marshal(reply.SlotReceipt)
		if err != nil {
			return nil, err
		}
		wire.Evidence = managedEndpointWireReference(reply.Evidence)
		wire.Result = &agentpb.BackingChangePostgresReplicationPreparationReply_SlotReceipt{SlotReceipt: raw}
	case reply.SeedLaunch != nil:
		raw, err := json.Marshal(reply.SeedLaunch)
		if err != nil {
			return nil, err
		}
		wire.Result = &agentpb.BackingChangePostgresReplicationPreparationReply_SeedLaunch{SeedLaunch: raw}
	case reply.WALGrant != nil:
		raw, err := json.Marshal(reply.WALGrant)
		if err != nil {
			return nil, err
		}
		wire.Evidence = managedEndpointWireReference(reply.Evidence)
		wire.Result = &agentpb.BackingChangePostgresReplicationPreparationReply_WalPolicyGrant{WalPolicyGrant: raw}
	case reply.WALInstalled != nil:
		raw, err := json.Marshal(reply.WALInstalled)
		if err != nil {
			return nil, err
		}
		wire.Evidence = managedEndpointWireReference(reply.Evidence)
		wire.Result = &agentpb.BackingChangePostgresReplicationPreparationReply_WalPolicyInstalled{
			WalPolicyInstalled: raw,
		}
	}
	return wire, nil
}

func OpenPostgresReplicationPreparationReply(wire *agentpb.BackingChangePostgresReplicationPreparationReply,
	expected *agentpb.BackingChangePostgresReplicationPreparationRequest, identity workexecution.Identity,
) (PostgresReplicationPreparationReply, error) {
	var zero PostgresReplicationPreparationReply
	attempt, request, err := DecodePostgresReplicationPreparationRequest(expected, identity)
	if err != nil || RejectUnknown(wire) != nil || !proto.Equal(wire.GetRequest(), expected) ||
		wire.GetRecordedAt() == nil || wire.GetRecordedAt().CheckValid() != nil {
		return zero, invalidBackingChangeDelivery()
	}
	reply := PostgresReplicationPreparationReply{
		Revision:   wire.GetRevision(),
		RecordedAt: wire.GetRecordedAt().AsTime().UTC(),
		Replay:     wire.GetReplay(),
		Evidence:   managedEndpointInput(wire.GetEvidence()),
	}
	if wire.GetEvidence() != nil && reply.Evidence.Validate() != nil {
		return zero, invalidBackingChangeDelivery()
	}
	switch result := wire.GetResult().(type) {
	case *agentpb.BackingChangePostgresReplicationPreparationReply_SlotGrant:
		if result == nil {
			return zero, invalidBackingChangeDelivery()
		}
		reply.SlotGrant = new(backingchange.PostgresReplicationSlotGrant)
		err = decodePostgresBridgeCanonical(result.SlotGrant, reply.SlotGrant)
	case *agentpb.BackingChangePostgresReplicationPreparationReply_SlotReceipt:
		if result == nil {
			return zero, invalidBackingChangeDelivery()
		}
		reply.SlotReceipt = new(backingchange.PostgresReplicationSlotReceipt)
		err = decodePostgresBridgeCanonical(result.SlotReceipt, reply.SlotReceipt)
	case *agentpb.BackingChangePostgresReplicationPreparationReply_SeedLaunch:
		if result == nil {
			return zero, invalidBackingChangeDelivery()
		}
		reply.SeedLaunch = new(backingchange.PostgresReplicationSeedLaunch)
		err = decodePostgresBridgeCanonical(result.SeedLaunch, reply.SeedLaunch)
	case *agentpb.BackingChangePostgresReplicationPreparationReply_WalPolicyGrant:
		if result == nil {
			return zero, invalidBackingChangeDelivery()
		}
		reply.WALGrant = new(backingchange.PostgresReplicationWALInstallGrant)
		err = decodePostgresBridgeCanonical(result.WalPolicyGrant, reply.WALGrant)
	case *agentpb.BackingChangePostgresReplicationPreparationReply_WalPolicyInstalled:
		if result == nil {
			return zero, invalidBackingChangeDelivery()
		}
		reply.WALInstalled = new(backingchange.PostgresReplicationWALInstalled)
		err = decodePostgresBridgeCanonical(result.WalPolicyInstalled, reply.WALInstalled)
	default:
		return zero, invalidBackingChangeDelivery()
	}
	if err != nil || !reply.valid(attempt, request) {
		return zero, invalidBackingChangeDelivery()
	}
	return reply, nil
}

func PostgresReplicationPreparationReplyRoute(
	wire *agentpb.BackingChangePostgresReplicationPreparationReply,
) (string, error) {
	request := wire.GetRequest()
	if _, err := OpenPostgresReplicationPreparationReply(wire, request, rollbackEchoIdentity(request.GetAttempt())); err != nil {
		return "", err
	}
	return PostgresReplicationPreparationRequestRoute(request)
}

func (reply PostgresReplicationPreparationReply) valid(
	attempt workexecution.Attempt,
	request PostgresReplicationPreparationRequest,
) bool {
	if reply.Revision <= request.VerifyCandidateRevision || !validPostgresPreparationTime(attempt, reply.RecordedAt) {
		return false
	}
	switch request.Action {
	case AdmitPostgresReplicationWALPolicy, LookupPostgresReplicationWALGrant, RecordPostgresReplicationWALPolicy:
		return reply.SlotGrant == nil && reply.SlotReceipt == nil && reply.SeedLaunch == nil &&
			reply.Evidence.Validate() == nil && reply.Evidence.ID == attempt.Input.ID && reply.Evidence != attempt.Input &&
			reply.validWALReply(attempt, request)
	}
	if reply.WALGrant != nil || reply.WALInstalled != nil {
		return false
	}
	switch request.Action {
	case AdmitPostgresReplicationSlot, LookupPostgresReplicationSlotGrant:
		grant := reply.SlotGrant
		return grant != nil && reply.SlotReceipt == nil && reply.SeedLaunch == nil &&
			reply.Evidence == (workexecution.Input{}) &&
			grant.Revision == reply.Revision &&
			grant.Replay == reply.Replay &&
			grant.AdmittedAt.Equal(reply.RecordedAt) &&
			validPostgresPreparationTime(attempt, grant.AdmittedAt) &&
			!reply.RecordedAt.Before(grant.Preflight.ObservedAt) &&
			request.validPreflight(attempt, grant.Preflight) &&
			(request.Action == LookupPostgresReplicationSlotGrant && reply.Replay || request.SlotPreflight != nil && grant.Preflight == *request.SlotPreflight)
	case RecordPostgresReplicationSlot, LookupPostgresReplicationSlotReceipt:
		receipt := reply.SlotReceipt
		return receipt != nil && reply.SlotGrant == nil && reply.SeedLaunch == nil &&
			reply.Evidence.Validate() == nil &&
			reply.Evidence.ID == attempt.Input.ID &&
			reply.Revision > request.SlotGrantRevision &&
			request.validSlotReceipt(attempt, *receipt) &&
			!reply.RecordedAt.Before(receipt.ObservedAt) &&
			(request.Action == LookupPostgresReplicationSlotReceipt && reply.Replay || request.SlotReceipt != nil && *receipt == *request.SlotReceipt)
	case AdmitPostgresReplicationSeedLaunch, LookupPostgresReplicationSeedLaunch:
		launch := reply.SeedLaunch
		return launch != nil && reply.SlotGrant == nil && reply.SlotReceipt == nil &&
			reply.Evidence == (workexecution.Input{}) &&
			reply.Revision > request.SlotReceiptRevision &&
			request.validSeedLaunch(attempt, *launch) &&
			!reply.RecordedAt.Before(launch.ObservedAt) &&
			(request.Action == LookupPostgresReplicationSeedLaunch && reply.Replay || request.SeedLaunch != nil && *launch == *request.SeedLaunch)
	default:
		return false
	}
}

func (reply PostgresReplicationPreparationReply) validWALReply(
	attempt workexecution.Attempt,
	request PostgresReplicationPreparationRequest,
) bool {
	if request.Action == RecordPostgresReplicationWALPolicy {
		return reply.WALGrant == nil && reply.WALInstalled != nil && request.WALInstalled != nil &&
			*reply.WALInstalled == *request.WALInstalled && reply.Revision > request.WALInstalled.GrantRevision &&
			!reply.RecordedAt.Before(request.WALInstalled.ObservedAt)
	}
	grant := reply.WALGrant
	return reply.WALInstalled == nil && grant != nil && grant.Revision == reply.Revision &&
		grant.Replay == reply.Replay &&
		grant.AdmittedAt.Equal(reply.RecordedAt) &&
		grant.Validate(attempt, request.Intent, request.VerifyCandidateRevision) == nil &&
		(request.Action == LookupPostgresReplicationWALGrant && grant.Replay || request.WALPolicy != nil && grant.Policy == *request.WALPolicy)
}
