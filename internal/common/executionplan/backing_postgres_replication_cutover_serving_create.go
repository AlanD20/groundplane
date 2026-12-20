package executionplan

import (
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const maximumPostgresServingCreateReplyBytes = 16 * 1024

type postgresServingCreateResult struct {
	Grant        PostgresReplicationServingCreateGrant                       `json:"grant"`
	StorageGrant backingchange.PostgresReplicationStorageTransferGrant       `json:"storage_grant"`
	Storage      backingchange.PostgresReplicationStorageTransferObservation `json:"storage"`
	Created      *PostgresReplicationServingCreated                          `json:"created,omitempty"`
}

func isPostgresServingCreateAction(action PostgresReplicationCutoverAction) bool {
	switch action {
	case AdmitPostgresServingCreate,
		LookupPostgresServingCreateGrant,
		RecordPostgresServingCreated,
		LookupPostgresServingCreated:
		return true
	default:
		return false
	}
}

func validWirePostgresServingCreateRequest(
	attempt workexecution.Attempt,
	request PostgresReplicationCutoverRequest,
) bool {
	if !validWirePostgresStorageTransferRequest(attempt, request) ||
		request.StorageRevision <= request.ShutdownRevision {
		return false
	}
	created := request.ServingCreated
	if created == nil {
		return true
	}
	_, err := created.Candidate.Generation()
	return err == nil && created.GrantRevision > request.StorageRevision &&
		created.StorageEvidence.ID == attempt.Input.ID && created.StorageEvidence.Validate() == nil &&
		validPostgresBridgeWireInstant(created.CreatedAt, *attempt.StartedAt, attempt.Deadline) &&
		validPostgresBridgeWireInstant(created.ObservedAt, created.CreatedAt, attempt.Deadline)
}

func encodePostgresServingCreateResult(wire *agentpb.BackingChangePostgresReplicationCutoverReply,
	reply PostgresReplicationCutoverReply,
) error {
	if reply.ServingCreateGrant == nil || reply.ServingCreateStorageGrant == nil || reply.ServingCreateStorage == nil ||
		reply.Preparation != nil || reply.Grant != nil || reply.Observation != nil || reply.DrainGrant != nil || reply.Drain != nil ||
		reply.PromotionPreparation != nil || reply.PromotionGrant != nil || reply.Promotion != nil ||
		reply.ShutdownGrant != nil || reply.Shutdown != nil || reply.StorageTransferGrant != nil || reply.StorageTransfer != nil || reply.Cutoff != nil {
		return invalidBackingChangeDelivery()
	}
	raw, err := json.Marshal(postgresServingCreateResult{
		Grant: *reply.ServingCreateGrant, StorageGrant: *reply.ServingCreateStorageGrant,
		Storage: *reply.ServingCreateStorage, Created: reply.ServingCreated,
	})
	if err != nil {
		return err
	}
	if reply.ServingCreated == nil {
		wire.Result = &agentpb.BackingChangePostgresReplicationCutoverReply_ServingCreateGrant{ServingCreateGrant: raw}
	} else {
		wire.Result = &agentpb.BackingChangePostgresReplicationCutoverReply_ServingCreatedReceipt{ServingCreatedReceipt: raw}
	}
	return nil
}

func decodePostgresServingCreateResult(
	wire *agentpb.BackingChangePostgresReplicationCutoverReply,
	attempt workexecution.Attempt,
	request PostgresReplicationCutoverRequest,
	reply *PostgresReplicationCutoverReply,
) error {
	receipt := request.Action == RecordPostgresServingCreated || request.Action == LookupPostgresServingCreated
	raw := wire.GetServingCreateGrant()
	if receipt {
		raw = wire.GetServingCreatedReceipt()
	}
	var result postgresServingCreateResult
	if decodeBoundedPostgresCanonical(raw, &result, maximumPostgresServingCreateReplyBytes) != nil ||
		(result.Created != nil) != receipt || !validWirePostgresServingCreateResult(result, attempt, request) {
		return invalidBackingChangeDelivery()
	}
	if receipt {
		private := result.StorageGrant.ShutdownGrant.Promotion.Intent.Standby
		proof, err := result.Created.Reference(result.Grant, result.Storage, private)
		if err != nil || proof != reply.Evidence || reply.Revision <= result.Grant.Revision ||
			!validPostgresBridgeWireInstant(result.Created.ObservedAt, result.Created.CreatedAt, attempt.Deadline) ||
			request.ServingCreated != nil && *request.ServingCreated != *result.Created {
			return invalidBackingChangeDelivery()
		}
	} else if wire.GetEvidence() != nil || reply.Revision != result.Grant.Revision {
		return invalidBackingChangeDelivery()
	}
	reply.ServingCreateGrant, reply.ServingCreated = &result.Grant, result.Created
	reply.ServingCreateStorageGrant, reply.ServingCreateStorage = &result.StorageGrant, &result.Storage
	return nil
}

func validWirePostgresServingCreateResult(result postgresServingCreateResult, attempt workexecution.Attempt,
	request PostgresReplicationCutoverRequest,
) bool {
	grant, storage := result.Grant, result.StorageGrant
	reference, err := result.Storage.Reference(storage)
	return err == nil && validWirePostgresStorageTransferGrant(storage, attempt, request) &&
		grant.Validate() == nil && grant.Effect == storage.ShutdownGrant.Promotion.Intent.Effect &&
		grant.StorageRevision == request.StorageRevision && grant.StorageRevision > storage.Revision &&
		grant.StorageEvidence == reference && validPostgresBridgeWireInstant(result.Storage.ObservedAt, storage.AdmittedAt, attempt.Deadline) &&
		validPostgresBridgeWireInstant(grant.AdmittedAt, result.Storage.ObservedAt, attempt.Deadline) &&
		!grant.ExpiresAt.After(attempt.Deadline) && (request.Action == AdmitPostgresServingCreate || grant.Replay)
}
