package executionplan

import (
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const maximumPostgresServingStartReplyBytes = 16 * 1024

type postgresServingStartResult struct {
	Grant   PostgresReplicationServingStartGrant `json:"grant"`
	Create  postgresServingCreateResult          `json:"create"`
	Started *PostgresReplicationServingStarted   `json:"started,omitempty"`
}

func isPostgresServingStartAction(action PostgresReplicationCutoverAction) bool {
	switch action {
	case AdmitPostgresServingStart,
		LookupPostgresServingStartGrant,
		RecordPostgresServingStarted,
		LookupPostgresServingStarted:
		return true
	default:
		return false
	}
}

func validWirePostgresServingStartRequest(
	attempt workexecution.Attempt,
	request PostgresReplicationCutoverRequest,
) bool {
	if !validWirePostgresServingCreateRequest(attempt, request) || request.CreatedRevision <= request.StorageRevision {
		return false
	}
	started := request.ServingStarted
	return started == nil || started.GrantRevision > request.CreatedRevision &&
		started.CreatedEvidence.ID == attempt.Input.ID && started.CreatedEvidence.Validate() == nil &&
		validPostgresBridgeWireInstant(started.StartedAt, *attempt.StartedAt, attempt.Deadline) &&
		validPostgresBridgeWireInstant(started.ObservedAt, started.StartedAt, attempt.Deadline)
}

func encodePostgresServingStartResult(wire *agentpb.BackingChangePostgresReplicationCutoverReply,
	reply PostgresReplicationCutoverReply,
) error {
	if reply.ServingStartGrant == nil || reply.ServingCreateGrant == nil || reply.ServingCreated == nil ||
		reply.ServingCreateStorageGrant == nil || reply.ServingCreateStorage == nil ||
		reply.Preparation != nil || reply.Grant != nil || reply.Observation != nil || reply.DrainGrant != nil || reply.Drain != nil ||
		reply.PromotionPreparation != nil || reply.PromotionGrant != nil || reply.Promotion != nil ||
		reply.ShutdownGrant != nil || reply.Shutdown != nil || reply.StorageTransferGrant != nil || reply.StorageTransfer != nil || reply.Cutoff != nil {
		return invalidBackingChangeDelivery()
	}
	raw, err := json.Marshal(postgresServingStartResult{Grant: *reply.ServingStartGrant, Started: reply.ServingStarted,
		Create: postgresServingCreateResult{Grant: *reply.ServingCreateGrant, Created: reply.ServingCreated,
			StorageGrant: *reply.ServingCreateStorageGrant, Storage: *reply.ServingCreateStorage},
	})
	if err != nil {
		return err
	}
	if reply.ServingStarted == nil {
		wire.Result = &agentpb.BackingChangePostgresReplicationCutoverReply_ServingStartGrant{ServingStartGrant: raw}
	} else {
		wire.Result = &agentpb.BackingChangePostgresReplicationCutoverReply_ServingStartedReceipt{ServingStartedReceipt: raw}
	}
	return nil
}

func decodePostgresServingStartResult(
	wire *agentpb.BackingChangePostgresReplicationCutoverReply,
	attempt workexecution.Attempt,
	request PostgresReplicationCutoverRequest,
	reply *PostgresReplicationCutoverReply,
) error {
	receipt := request.Action == RecordPostgresServingStarted || request.Action == LookupPostgresServingStarted
	raw := wire.GetServingStartGrant()
	if receipt {
		raw = wire.GetServingStartedReceipt()
	}
	var result postgresServingStartResult
	if decodeBoundedPostgresCanonical(raw, &result, maximumPostgresServingStartReplyBytes) != nil ||
		(result.Started != nil) != receipt || !validWirePostgresServingStartResult(result, attempt, request) {
		return invalidBackingChangeDelivery()
	}
	if receipt {
		proof, err := result.Started.Reference(result.Grant, result.Create.StorageGrant.Shutdown)
		if err != nil || proof != reply.Evidence || reply.Revision <= result.Grant.Revision ||
			!validPostgresBridgeWireInstant(result.Started.ObservedAt, result.Started.StartedAt, attempt.Deadline) ||
			request.ServingStarted != nil && *request.ServingStarted != *result.Started {
			return invalidBackingChangeDelivery()
		}
	} else if wire.GetEvidence() != nil || reply.Revision != result.Grant.Revision {
		return invalidBackingChangeDelivery()
	}
	reply.ServingStartGrant, reply.ServingStarted = &result.Grant, result.Started
	reply.ServingCreateGrant, reply.ServingCreated = &result.Create.Grant, result.Create.Created
	reply.ServingCreateStorageGrant, reply.ServingCreateStorage = &result.Create.StorageGrant, &result.Create.Storage
	return nil
}

func validWirePostgresServingStartResult(result postgresServingStartResult, attempt workexecution.Attempt,
	request PostgresReplicationCutoverRequest,
) bool {
	grant, create := result.Grant, result.Create
	if create.Created == nil || !validWirePostgresServingCreateResult(create, attempt, request) {
		return false
	}
	private := create.StorageGrant.ShutdownGrant.Promotion.Intent.Standby
	proof, err := create.Created.Reference(create.Grant, create.Storage, private)
	return err == nil && grant.Validate() == nil && grant.Effect == create.Grant.Effect &&
		grant.Created == *create.Created && grant.CreatedEvidence == proof &&
		grant.CreatedRevision == request.CreatedRevision && grant.CreatedRevision > create.Grant.Revision &&
		validPostgresBridgeWireInstant(create.Created.ObservedAt, create.Created.CreatedAt, attempt.Deadline) &&
		validPostgresBridgeWireInstant(grant.AdmittedAt, create.Created.ObservedAt, attempt.Deadline) &&
		!grant.ExpiresAt.After(attempt.Deadline) && (request.Action == AdmitPostgresServingStart || grant.Replay)
}
