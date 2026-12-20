package executionplan

import (
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type postgresDirectEndpointResult struct {
	Observation PostgresReplicationDirectEndpointObservation `json:"observation"`
	Receipt     backingchange.Receipt                        `json:"receipt"`
}

func validWirePostgresDirectEndpointObservation(
	observed PostgresReplicationDirectEndpointObservation,
	attempt workexecution.Attempt,
) bool {
	serving := observed.Serving
	return observed.valid(attempt.Input.ID) &&
		validPostgresBridgeWireInstant(serving.StartedAt, *attempt.StartedAt, attempt.Deadline) &&
		validPostgresBridgeWireInstant(serving.ObservedAt, serving.StartedAt, attempt.Deadline)
}

func encodePostgresDirectEndpointResult(wire *agentpb.BackingChangePostgresReplicationCutoverReply,
	reply PostgresReplicationCutoverReply,
) error {
	if reply.DirectEndpoint == nil || reply.DirectEndpointReceipt == nil ||
		reply.Preparation != nil || reply.Grant != nil || reply.Observation != nil || reply.DrainGrant != nil || reply.Drain != nil ||
		reply.PromotionPreparation != nil || reply.PromotionGrant != nil || reply.Promotion != nil ||
		reply.ShutdownGrant != nil || reply.Shutdown != nil || reply.StorageTransferGrant != nil || reply.StorageTransfer != nil ||
		reply.ServingCreateGrant != nil || reply.ServingCreated != nil || reply.ServingCreateStorageGrant != nil ||
		reply.ServingCreateStorage != nil || reply.ServingStartGrant != nil || reply.ServingStarted != nil ||
		reply.ServingEnabled != nil || reply.Cutoff != nil {
		return invalidBackingChangeDelivery()
	}
	raw, err := json.Marshal(
		postgresDirectEndpointResult{Observation: *reply.DirectEndpoint, Receipt: *reply.DirectEndpointReceipt},
	)
	if err != nil {
		return err
	}
	wire.Result = &agentpb.BackingChangePostgresReplicationCutoverReply_DirectEndpointReceipt{
		DirectEndpointReceipt: raw,
	}
	return nil
}

func decodePostgresDirectEndpointResult(
	wire *agentpb.BackingChangePostgresReplicationCutoverReply,
	attempt workexecution.Attempt,
	request PostgresReplicationCutoverRequest,
	reply *PostgresReplicationCutoverReply,
) error {
	var result postgresDirectEndpointResult
	if decodePostgresBridgeCanonical(wire.GetDirectEndpointReceipt(), &result) != nil ||
		!validWirePostgresDirectEndpointObservation(result.Observation, attempt) ||
		request.DirectEndpoint != nil && *request.DirectEndpoint != result.Observation {
		return invalidBackingChangeDelivery()
	}
	receipt, observed := result.Receipt, result.Observation
	effect := receipt.Effect
	proof, err := observed.Reference(effect)
	if err != nil || reply.Revision <= request.SwitchRevision ||
		observed.Serving.GrantRevision >= request.SwitchRevision ||
		effect.Plan != attempt.Input ||
		effect.After == proof ||
		receipt.Observed != effect.Target ||
		receipt.ObservedEndpointEpoch != 0 ||
		receipt.FinalCommit != (workexecution.Input{}) ||
		receipt.Proof != proof ||
		reply.Evidence != proof {
		return invalidBackingChangeDelivery()
	}
	reply.DirectEndpoint, reply.DirectEndpointReceipt = &result.Observation, &result.Receipt
	return nil
}
