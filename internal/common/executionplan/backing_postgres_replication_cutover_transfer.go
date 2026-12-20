package executionplan

import (
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type postgresStorageTransferReceipt struct {
	Grant       backingchange.PostgresReplicationStorageTransferGrant       `json:"grant"`
	Observation backingchange.PostgresReplicationStorageTransferObservation `json:"observation"`
}

func isPostgresStorageTransferAction(action PostgresReplicationCutoverAction) bool {
	switch action {
	case AdmitPostgresStorageTransfer,
		LookupPostgresStorageTransferGrant,
		RecordPostgresStorageTransfer,
		LookupPostgresStorageTransfer:
		return true
	default:
		return false
	}
}

func validWirePostgresStorageTransferRequest(
	attempt workexecution.Attempt,
	request PostgresReplicationCutoverRequest,
) bool {
	if !validWirePostgresPrivateShutdownRequest(attempt, request) ||
		request.ShutdownRevision <= request.PromotionRevision {
		return false
	}
	observation := request.StorageTransferObservation
	return observation == nil || observation.GrantRevision > request.ShutdownRevision &&
		observation.ShutdownEvidence.ID == attempt.Input.ID && observation.ShutdownEvidence.Validate() == nil &&
		ids.Validate(ids.KindVolume, observation.VolumeID) == nil && observation.Data.Valid() &&
		validPostgresBridgeWireInstant(observation.ObservedAt, *attempt.StartedAt, attempt.Deadline)
}

func encodePostgresStorageTransferResult(wire *agentpb.BackingChangePostgresReplicationCutoverReply,
	reply PostgresReplicationCutoverReply,
) error {
	if reply.StorageTransferGrant == nil || reply.Preparation != nil || reply.Grant != nil ||
		reply.Observation != nil ||
		reply.DrainGrant != nil ||
		reply.Drain != nil ||
		reply.PromotionPreparation != nil ||
		reply.PromotionGrant != nil ||
		reply.Promotion != nil ||
		reply.ShutdownGrant != nil ||
		reply.Shutdown != nil ||
		reply.Cutoff != nil {
		return invalidBackingChangeDelivery()
	}
	if reply.StorageTransfer == nil {
		raw, err := json.Marshal(reply.StorageTransferGrant)
		if err != nil {
			return err
		}
		wire.Result = &agentpb.BackingChangePostgresReplicationCutoverReply_StorageTransferGrant{
			StorageTransferGrant: raw,
		}
		return nil
	}
	raw, err := json.Marshal(
		postgresStorageTransferReceipt{Grant: *reply.StorageTransferGrant, Observation: *reply.StorageTransfer},
	)
	if err != nil {
		return err
	}
	wire.Result = &agentpb.BackingChangePostgresReplicationCutoverReply_StorageTransferReceipt{
		StorageTransferReceipt: raw,
	}
	return nil
}

func decodePostgresStorageTransferResult(
	wire *agentpb.BackingChangePostgresReplicationCutoverReply,
	attempt workexecution.Attempt,
	request PostgresReplicationCutoverRequest,
	reply *PostgresReplicationCutoverReply,
) error {
	if request.Action == AdmitPostgresStorageTransfer || request.Action == LookupPostgresStorageTransferGrant {
		grant := new(backingchange.PostgresReplicationStorageTransferGrant)
		if decodePostgresBridgeCanonical(wire.GetStorageTransferGrant(), grant) != nil || wire.GetEvidence() != nil ||
			reply.Revision != grant.Revision || !validWirePostgresStorageTransferGrant(*grant, attempt, request) {
			return invalidBackingChangeDelivery()
		}
		reply.StorageTransferGrant = grant
		return nil
	}
	var receipt postgresStorageTransferReceipt
	if decodePostgresBridgeCanonical(wire.GetStorageTransferReceipt(), &receipt) != nil ||
		!validWirePostgresStorageTransferGrant(
			receipt.Grant,
			attempt,
			request,
		) || reply.Revision <= receipt.Grant.Revision ||
		!validPostgresBridgeWireInstant(receipt.Observation.ObservedAt, *attempt.StartedAt, attempt.Deadline) ||
		request.StorageTransferObservation != nil && receipt.Observation != *request.StorageTransferObservation {
		return invalidBackingChangeDelivery()
	}
	proof, err := receipt.Observation.Reference(receipt.Grant)
	if err != nil || proof != reply.Evidence {
		return invalidBackingChangeDelivery()
	}
	reply.StorageTransferGrant, reply.StorageTransfer = &receipt.Grant, &receipt.Observation
	return nil
}

func validWirePostgresStorageTransferGrant(grant backingchange.PostgresReplicationStorageTransferGrant,
	attempt workexecution.Attempt, request PostgresReplicationCutoverRequest,
) bool {
	return grant.Validate() == nil && grant.ShutdownRevision == request.ShutdownRevision &&
		validWirePostgresPrivateShutdownGrant(grant.ShutdownGrant, attempt, request) &&
		validPostgresBridgeWireInstant(grant.Shutdown.ObservedAt, *attempt.StartedAt, attempt.Deadline) &&
		validPostgresBridgeWireInstant(grant.AdmittedAt, grant.Shutdown.ObservedAt, attempt.Deadline) &&
		!grant.ExpiresAt.After(attempt.Deadline) && (request.Action == AdmitPostgresStorageTransfer || grant.Replay)
}
