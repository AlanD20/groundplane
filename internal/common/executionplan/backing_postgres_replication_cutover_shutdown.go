package executionplan

import (
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type postgresPrivateShutdownReceipt struct {
	Grant       backingchange.PostgresReplicationPrivateShutdownGrant       `json:"grant"`
	Observation backingchange.PostgresReplicationPrivateShutdownObservation `json:"observation"`
}

func isPostgresPrivateShutdownAction(action PostgresReplicationCutoverAction) bool {
	switch action {
	case AdmitPostgresPrivateShutdown,
		LookupPostgresPrivateShutdownGrant,
		RecordPostgresPrivateShutdown,
		LookupPostgresPrivateShutdown:
		return true
	default:
		return false
	}
}

func validWirePostgresPrivateShutdownRequest(
	attempt workexecution.Attempt,
	request PostgresReplicationCutoverRequest,
) bool {
	if request.EnableRevision <= request.FenceRevision || request.PromotionRevision <= request.EnableRevision {
		return false
	}
	observation := request.ShutdownObservation
	return observation == nil || observation.GrantRevision > request.PromotionRevision &&
		observation.PromotionEvidence.ID == attempt.Input.ID && observation.PromotionEvidence.Validate() == nil &&
		validPostgresBridgeWireInstant(observation.ObservedAt, *attempt.StartedAt, attempt.Deadline)
}

func encodePostgresPrivateShutdownResult(wire *agentpb.BackingChangePostgresReplicationCutoverReply,
	reply PostgresReplicationCutoverReply,
) error {
	if reply.ShutdownGrant == nil || reply.Preparation != nil || reply.Grant != nil || reply.Observation != nil ||
		reply.DrainGrant != nil || reply.Drain != nil || reply.PromotionPreparation != nil || reply.PromotionGrant != nil ||
		reply.Promotion != nil || reply.Cutoff != nil {
		return invalidBackingChangeDelivery()
	}
	if reply.Shutdown == nil {
		raw, err := json.Marshal(reply.ShutdownGrant)
		if err != nil {
			return err
		}
		wire.Result = &agentpb.BackingChangePostgresReplicationCutoverReply_PrivateShutdownGrant{
			PrivateShutdownGrant: raw,
		}
		return nil
	}
	raw, err := json.Marshal(postgresPrivateShutdownReceipt{Grant: *reply.ShutdownGrant, Observation: *reply.Shutdown})
	if err != nil {
		return err
	}
	wire.Result = &agentpb.BackingChangePostgresReplicationCutoverReply_PrivateShutdownReceipt{
		PrivateShutdownReceipt: raw,
	}
	return nil
}

func decodePostgresPrivateShutdownResult(
	wire *agentpb.BackingChangePostgresReplicationCutoverReply,
	attempt workexecution.Attempt,
	request PostgresReplicationCutoverRequest,
	reply *PostgresReplicationCutoverReply,
) error {
	if request.Action == AdmitPostgresPrivateShutdown || request.Action == LookupPostgresPrivateShutdownGrant {
		grant := new(backingchange.PostgresReplicationPrivateShutdownGrant)
		if decodePostgresBridgeCanonical(wire.GetPrivateShutdownGrant(), grant) != nil || wire.GetEvidence() != nil ||
			reply.Revision != grant.Revision || !validWirePostgresPrivateShutdownGrant(*grant, attempt, request) {
			return invalidBackingChangeDelivery()
		}
		reply.ShutdownGrant = grant
		return nil
	}
	var receipt postgresPrivateShutdownReceipt
	if decodePostgresBridgeCanonical(wire.GetPrivateShutdownReceipt(), &receipt) != nil ||
		!validWirePostgresPrivateShutdownGrant(
			receipt.Grant,
			attempt,
			request,
		) || reply.Revision <= receipt.Grant.Revision ||
		!validPostgresBridgeWireInstant(receipt.Observation.ObservedAt, *attempt.StartedAt, attempt.Deadline) ||
		request.ShutdownObservation != nil && receipt.Observation != *request.ShutdownObservation {
		return invalidBackingChangeDelivery()
	}
	proof, err := receipt.Observation.Reference(receipt.Grant)
	if err != nil || proof != reply.Evidence {
		return invalidBackingChangeDelivery()
	}
	reply.ShutdownGrant, reply.Shutdown = &receipt.Grant, &receipt.Observation
	return nil
}

func validWirePostgresPrivateShutdownGrant(grant backingchange.PostgresReplicationPrivateShutdownGrant,
	attempt workexecution.Attempt, request PostgresReplicationCutoverRequest,
) bool {
	return grant.Validate() == nil && grant.PromotionRevision == request.PromotionRevision &&
		validWirePostgresPrivatePromotionIntent(grant.Promotion.Intent, attempt, request) &&
		validPostgresBridgeWireInstant(grant.Promotion.ObservedAt, *attempt.StartedAt, attempt.Deadline) &&
		validPostgresBridgeWireInstant(grant.AdmittedAt, grant.Promotion.ObservedAt, attempt.Deadline) &&
		!grant.ExpiresAt.After(attempt.Deadline) && (request.Action == AdmitPostgresPrivateShutdown || grant.Replay)
}
