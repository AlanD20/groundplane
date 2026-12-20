package executionplan

import (
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func encodePostgresReplicationWriterRecoveryDrainReply(
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	result PostgresReplicationBridgeRetirementResult,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{Accepted: proto.CloneOf(request),
		Revision: result.Revision, Evidence: managedEndpointWireReference(result.Evidence)}
	if result.WriterRecoveryDrainGrant != nil {
		raw, err := json.Marshal(result.WriterRecoveryDrainGrant)
		if err != nil {
			return nil, err
		}
		wire.WriterRecoveryDrainGrant = raw
	}
	opened, err := openPostgresReplicationWriterRecoveryDrainReply(
		wire,
		postgresReplicationBridgeRetirementActor(request.GetScope()),
	)
	if err != nil {
		return nil, err
	}
	if opened.WriterRecoveryDrainGrant != nil {
		opened.WriterRecoveryDrainGrant = result.WriterRecoveryDrainGrant
	}
	if opened.WriterRecoveryDrained != nil {
		if result.WriterRecoveryDrained == nil || !opened.WriterRecoveryDrained.Equal(*result.WriterRecoveryDrained) {
			return nil, invalidBackingChangeDelivery()
		}
		opened.WriterRecoveryDrained = result.WriterRecoveryDrained
	}
	if opened != result {
		return nil, invalidBackingChangeDelivery()
	}
	return wire, nil
}

func openPostgresReplicationWriterRecoveryDrainReply(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementReply,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementResult, error) {
	var zero PostgresReplicationBridgeRetirementResult
	scope, preflight, receipt, err := DecodePostgresReplicationWriterRecoveryDrainRequest(wire.GetAccepted(), actor)
	if err != nil {
		return zero, err
	}
	drain := scope.WriterFenceRecovery.DrainRecovery
	raw, proof := wire.GetWriterRecoveryDrainGrant(), managedEndpointInput(wire.GetEvidence())
	revision := wire.GetRevision()
	if !validSeedRecoveryEvidence(proof, scope.Forward.Input) || proof == drain.Baseline.Evidence ||
		proof == drain.GrantEvidence ||
		!proto.Equal(wire, &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{
			Accepted: wire.GetAccepted(), Revision: revision, Evidence: managedEndpointWireReference(proof), WriterRecoveryDrainGrant: raw,
		}) {
		return zero, invalidBackingChangeDelivery()
	}
	result := PostgresReplicationBridgeRetirementResult{Revision: revision, Evidence: proof}
	if receipt != nil {
		if len(raw) != 0 || revision <= receipt.GrantRevision {
			return zero, invalidBackingChangeDelivery()
		}
		result.WriterRecoveryDrained = receipt
		return result, nil
	}
	var priorRevision int64
	if drain.Grant != nil {
		priorRevision = drain.Grant.Revision
	}
	var grant backingchange.PostgresReplicationWriterRecoveryDrainGrant
	if decodeBoundedPostgresCanonical(raw, &grant, maximumPostgresReplicationWriterFenceObservationPayload) != nil ||
		preflight == nil || !grant.Preflight.Equal(*preflight) || grant.PriorRevision != priorRevision ||
		grant.Revision != revision || grant.Actor != actor ||
		grant.ObservationRevision != drain.Baseline.Revision || grant.ObservationEvidence != drain.Baseline.Evidence ||
		grant.Validate(scope.Forward.Executor, actor, drain.Baseline.Observation) != nil {
		return zero, invalidBackingChangeDelivery()
	}
	result.WriterRecoveryDrainGrant = &grant
	return result, nil
}
