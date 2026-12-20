package executionplan

import (
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func encodePostgresServingEnabledResult(wire *agentpb.BackingChangePostgresReplicationCutoverReply,
	reply PostgresReplicationCutoverReply,
) error {
	if reply.Preparation != nil || reply.Grant != nil || reply.Observation != nil || reply.DrainGrant != nil ||
		reply.Drain != nil ||
		reply.PromotionPreparation != nil ||
		reply.PromotionGrant != nil ||
		reply.Promotion != nil ||
		reply.ShutdownGrant != nil ||
		reply.Shutdown != nil ||
		reply.StorageTransferGrant != nil ||
		reply.StorageTransfer != nil ||
		reply.ServingCreateGrant != nil ||
		reply.ServingCreated != nil ||
		reply.ServingCreateStorageGrant != nil ||
		reply.ServingCreateStorage != nil ||
		reply.ServingStartGrant != nil ||
		reply.ServingStarted != nil ||
		reply.Cutoff != nil {
		return invalidBackingChangeDelivery()
	}
	raw, err := json.Marshal(reply.ServingEnabled)
	if err != nil {
		return err
	}
	wire.Result = &agentpb.BackingChangePostgresReplicationCutoverReply_ServingEnabled{ServingEnabled: raw}
	return nil
}

func decodePostgresServingEnabledResult(
	wire *agentpb.BackingChangePostgresReplicationCutoverReply,
	attempt workexecution.Attempt,
	request PostgresReplicationCutoverRequest,
	reply *PostgresReplicationCutoverReply,
) error {
	var receipt backingchange.Receipt
	if decodePostgresBridgeCanonical(wire.GetServingEnabled(), &receipt) != nil ||
		!validWirePostgresServingEnabled(receipt, attempt, request, reply.Revision, reply.Evidence) {
		return invalidBackingChangeDelivery()
	}
	reply.ServingEnabled = &receipt
	return nil
}

func validWirePostgresServingEnabled(receipt backingchange.Receipt, attempt workexecution.Attempt,
	request PostgresReplicationCutoverRequest, revision int64, evidence workexecution.Input,
) bool {
	effect, observed := receipt.Effect, receipt.Observed
	return revision > request.StartedRevision && effect.Plan == attempt.Input &&
		effect.Step == backingchange.EnableCandidate && effect.Sequence == 4 &&
		effect.After.Validate() == nil && effect.After.ID == effect.Plan.ID && effect.After != receipt.Proof &&
		effect.CandidateInput == (workexecution.Input{}) && effect.FinalCommit == (workexecution.Input{}) &&
		effect.EndpointEpoch == 0 && receipt.ObservedEndpointEpoch == 0 && receipt.FinalCommit == (workexecution.Input{}) &&
		effect.Target.Runtime.Validate() == nil && observed.Runtime.Validate() == nil && effect.Target.Runtime != observed.Runtime &&
		ids.Validate(ids.KindVolume, effect.Target.VolumeID) == nil && effect.Target.VolumeID == observed.VolumeID &&
		receipt.Proof.Validate() == nil && receipt.Proof.ID == effect.Plan.ID && receipt.Proof == evidence
}
