package executionplan

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type PostgresReplicationWriterFenceCutoffScope struct {
	Observation backingchange.PostgresReplicationWriterFenceRecoveryObservation `json:"observation"`
	Revision    int64                                                           `json:"revision"`
	Evidence    workexecution.Input                                             `json:"evidence"`
}

func validWriterFenceCutoffScope(scope PostgresReplicationBridgeRetirementScope) bool {
	recovery := scope.WriterFenceRecovery
	cutoff := recovery.Cutoff
	if cutoff == nil {
		return true
	}
	isolation, err := recovery.Isolation.Reference()
	intent := recovery.FenceIntent()
	return err == nil && isolation == recovery.IsolationEvidence && cutoff.Observation.Drained() &&
		recovery.IsolationRevision > recovery.Grant.Revision && recovery.Grant.Revision > intent.FenceRevision &&
		cutoff.Revision > max(
			recovery.IsolationRevision,
			cutoff.Observation.DrainGrantRevision,
			recovery.DrainRevision,
		) &&
		validSeedRecoveryEvidence(cutoff.Evidence, scope.Forward.Input) &&
		cutoff.Evidence != recovery.FenceEvidence && cutoff.Evidence != recovery.GrantEvidence &&
		cutoff.Evidence != recovery.IsolationEvidence && cutoff.Evidence != recovery.DrainEvidence &&
		cutoff.Evidence != recovery.DrainedEvidence &&
		cutoff.Observation.Validate(scope.Forward, recovery.Verified, intent, recovery.Grant, recovery.Isolation,
			recovery.IsolationRevision, recovery.DrainGrant, recovery.Drain, recovery.DrainRevision) == nil
}

func IsPostgresReplicationWriterFenceCutoffRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) bool {
	_, ok := wire.GetAction().(*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_WriterFenceRecoveryCutoff)
	return ok
}

func EncodePostgresReplicationWriterFenceCutoffRequest(
	scope *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	cutoff backingchange.PostgresReplicationWriterFenceRecoveryCutoff,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, error) {
	digest, err := postgresReplicationWriterFenceScopeSHA256(scope)
	if err != nil {
		return nil, err
	}
	cutoff.ScopeSHA256 = digest
	raw, err := json.Marshal(cutoff)
	if err != nil {
		return nil, err
	}
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest{
		Scope: proto.CloneOf(scope),
		Action: &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_WriterFenceRecoveryCutoff{
			WriterFenceRecoveryCutoff: raw,
		},
	}
	if _, _, err := DecodePostgresReplicationWriterFenceCutoffRequest(wire, postgresReplicationBridgeRetirementActor(scope)); err != nil {
		return nil, err
	}
	return wire, nil
}

func DecodePostgresReplicationWriterFenceCutoffRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementScope, backingchange.PostgresReplicationWriterFenceRecoveryCutoff, error) {
	var zero PostgresReplicationBridgeRetirementScope
	var cutoff backingchange.PostgresReplicationWriterFenceRecoveryCutoff
	if RejectUnknown(wire) != nil {
		return zero, cutoff, invalidBackingChangeDelivery()
	}
	scope, err := openPostgresReplicationBridgeRetirementScope(wire.GetScope(), actor)
	action, ok := wire.GetAction().(*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_WriterFenceRecoveryCutoff)
	history := scope.WriterFenceRecovery
	if err != nil || history == nil || history.Cutoff == nil || !ok || action == nil ||
		decodeBoundedPostgresCanonical(
			action.WriterFenceRecoveryCutoff,
			&cutoff,
			maximumPostgresReplicationWriterFenceObservationPayload,
		) != nil {
		return zero, backingchange.PostgresReplicationWriterFenceRecoveryCutoff{}, invalidBackingChangeDelivery()
	}
	digest, err := postgresReplicationWriterFenceScopeSHA256(wire.GetScope())
	prior := history.Cutoff
	if err != nil || cutoff.ScopeSHA256 != digest ||
		history.DrainRecovery != nil && cutoff.ObservedAt.Before(history.DrainRecovery.Grant.ExpiresAt) ||
		cutoff.Validate(
			scope.Plan,
			history.FenceIntent().Effect,
			history.IsolationEvidence,
			prior.Observation,
			prior.Revision,
			prior.Evidence,
		) != nil {
		return zero, backingchange.PostgresReplicationWriterFenceRecoveryCutoff{}, invalidBackingChangeDelivery()
	}
	return scope, cutoff, nil
}

func postgresReplicationWriterFenceScopeSHA256(
	scope *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
) (string, error) {
	if scope == nil {
		return "", invalidBackingChangeDelivery()
	}
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(scope)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

func encodePostgresReplicationWriterFenceCutoffReply(
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	result PostgresReplicationBridgeRetirementResult,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{Accepted: proto.CloneOf(request),
		Revision: result.Revision, Evidence: managedEndpointWireReference(result.Evidence)}
	opened, err := openPostgresReplicationWriterFenceCutoffReply(
		wire,
		postgresReplicationBridgeRetirementActor(request.GetScope()),
	)
	if err != nil || result.WriterFenceRecoveryCutoff == nil ||
		!opened.WriterFenceRecoveryCutoff.Equal(*result.WriterFenceRecoveryCutoff) {
		return nil, invalidBackingChangeDelivery()
	}
	opened.WriterFenceRecoveryCutoff = result.WriterFenceRecoveryCutoff
	if opened != result {
		return nil, invalidBackingChangeDelivery()
	}
	return wire, nil
}

func openPostgresReplicationWriterFenceCutoffReply(wire *agentpb.BackingChangePostgresReplicationBridgeRetirementReply,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementResult, error) {
	var zero PostgresReplicationBridgeRetirementResult
	scope, cutoff, err := DecodePostgresReplicationWriterFenceCutoffRequest(wire.GetAccepted(), actor)
	evidence := managedEndpointInput(wire.GetEvidence())
	if err != nil || wire.GetRevision() <= cutoff.PriorRevision ||
		!validSeedRecoveryEvidence(evidence, scope.Forward.Input) ||
		evidence == cutoff.PriorEvidence ||
		evidence == cutoff.Reference ||
		!proto.Equal(wire, &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{Accepted: wire.GetAccepted(),
			Revision: wire.GetRevision(), Evidence: managedEndpointWireReference(evidence)}) {
		return zero, invalidBackingChangeDelivery()
	}
	return PostgresReplicationBridgeRetirementResult{
		WriterFenceRecoveryCutoff: &cutoff,
		Revision:                  wire.GetRevision(),
		Evidence:                  evidence,
	}, nil
}
