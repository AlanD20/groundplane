package executionplan

import (
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type PostgresReplicationWALRecovery struct {
	UndoObservationRevision int64                                            `json:"undo_observation_revision,omitempty"`
	Grant                   backingchange.PostgresReplicationWALInstallGrant `json:"grant"`
	GrantEvidence           workexecution.Input                              `json:"grant_evidence"`
	Installed               backingchange.PostgresReplicationWALInstalled    `json:"installed,omitzero"`
	InstalledRevision       int64                                            `json:"installed_revision,omitempty"`
	InstalledEvidence       workexecution.Input                              `json:"installed_evidence,omitzero"`
	BridgeRetiredRevision   int64                                            `json:"bridge_retired_revision,omitempty"`
	BridgeRetiredEvidence   workexecution.Input                              `json:"bridge_retired_evidence,omitzero"`
}

func (wal PostgresReplicationWALRecovery) ObservationParentRevision() int64 {
	return max(wal.Grant.Revision, wal.InstalledRevision, wal.BridgeRetiredRevision)
}

func validPostgresReplicationWALRecoveryScope(scope PostgresReplicationBridgeRetirementScope,
	intent backingchange.PostgresReplicationSlotIntent,
) bool {
	wal := scope.WALRecovery
	if scope.ProtectedSourceRecovery != nil ||
		scope.Create != (backingchange.PostgresReplicationPrivateBridgeGrant{}) ||
		scope.Created != (backingchange.PostgresReplicationCreatedPrivateBridge{}) ||
		scope.CreatedRevision != 0 ||
		scope.AttachRecovery != nil ||
		scope.DetachRecovery != nil ||
		scope.SlotRecovery != nil ||
		scope.SlotRetirement != nil ||
		scope.SeedRecovery != nil ||
		scope.SeedStageSlotAbsenceRevision != 0 ||
		scope.SeedHelperRetiredRevision != 0 ||
		scope.SeedHelperSlotReceiptEvidence != (workexecution.Input{}) ||
		!wal.Grant.Replay ||
		wal.Grant.Validate(scope.Forward, intent, scope.VerifyCandidateRevision) != nil ||
		!validSeedRecoveryEvidence(wal.GrantEvidence, scope.Forward.Input) {
		return false
	}
	if wal.UndoObservationRevision != 0 && wal.UndoObservationRevision <= wal.ObservationParentRevision() {
		return false
	}
	if wal.BridgeRetiredRevision == 0 {
		if wal.BridgeRetiredEvidence != (workexecution.Input{}) {
			return false
		}
	} else if wal.InstalledRevision <= wal.Grant.Revision || wal.BridgeRetiredRevision <= wal.InstalledRevision ||
		!validSeedRecoveryEvidence(wal.BridgeRetiredEvidence, scope.Forward.Input) || wal.BridgeRetiredEvidence == wal.GrantEvidence ||
		wal.BridgeRetiredEvidence == wal.InstalledEvidence {
		return false
	}
	if wal.InstalledRevision == 0 {
		return wal.Installed == (backingchange.PostgresReplicationWALInstalled{}) &&
			wal.InstalledEvidence == (workexecution.Input{})
	}
	return wal.InstalledRevision > wal.Grant.Revision && wal.Installed.Validate(wal.Grant) == nil &&
		validPostgresPreparationTime(scope.Forward, wal.Installed.ObservedAt) &&
		validSeedRecoveryEvidence(
			wal.InstalledEvidence,
			scope.Forward.Input,
		) && wal.InstalledEvidence != wal.GrantEvidence
}

func IsPostgresReplicationWALRecoveryRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) bool {
	_, ok := wire.GetAction().(*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_WalObserved)
	return ok
}

func EncodePostgresReplicationWALRecoveryRequest(scope *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	observed backingchange.PostgresReplicationWALRecoveryObservation,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, error) {
	raw, err := json.Marshal(observed)
	if err != nil {
		return nil, err
	}
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest{Scope: proto.CloneOf(scope),
		Action: &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_WalObserved{WalObserved: raw}}
	if _, _, err := DecodePostgresReplicationWALRecoveryRequest(wire, postgresReplicationBridgeRetirementActor(scope)); err != nil {
		return nil, err
	}
	return wire, nil
}

func DecodePostgresReplicationWALRecoveryRequest(wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementScope, backingchange.PostgresReplicationWALRecoveryObservation, error) {
	var zero PostgresReplicationBridgeRetirementScope
	var observed backingchange.PostgresReplicationWALRecoveryObservation
	if RejectUnknown(wire) != nil {
		return zero, observed, invalidBackingChangeDelivery()
	}
	scope, err := openPostgresReplicationBridgeRetirementScope(wire.GetScope(), actor)
	action, ok := wire.GetAction().(*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_WalObserved)
	if err != nil || scope.WALRecovery == nil || scope.WALRecovery.UndoObservationRevision != 0 || !ok ||
		action == nil ||
		decodePostgresBridgeCanonical(action.WalObserved, &observed) != nil ||
		observed.Validate(scope.Forward, scope.WALRecovery.Grant) != nil {
		return zero, backingchange.PostgresReplicationWALRecoveryObservation{}, invalidBackingChangeDelivery()
	}
	return scope, observed, nil
}

func encodePostgresReplicationWALRecoveryReply(request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	result PostgresReplicationBridgeRetirementResult,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{Accepted: proto.CloneOf(request),
		Revision: result.Revision, Evidence: managedEndpointWireReference(result.Evidence)}
	opened, err := openPostgresReplicationWALRecoveryReply(
		wire,
		postgresReplicationBridgeRetirementActor(request.GetScope()),
	)
	if err != nil || result.WALObservation == nil || *result.WALObservation != *opened.WALObservation {
		return nil, invalidBackingChangeDelivery()
	}
	opened.WALObservation = result.WALObservation
	if opened != result {
		return nil, invalidBackingChangeDelivery()
	}
	return wire, nil
}

func openPostgresReplicationWALRecoveryReply(wire *agentpb.BackingChangePostgresReplicationBridgeRetirementReply,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementResult, error) {
	var zero PostgresReplicationBridgeRetirementResult
	scope, observed, err := DecodePostgresReplicationWALRecoveryRequest(wire.GetAccepted(), actor)
	if err != nil {
		return zero, err
	}
	wal, evidence := scope.WALRecovery, managedEndpointInput(wire.GetEvidence())
	if wire.GetRevision() <= wal.ObservationParentRevision() ||
		!validSeedRecoveryEvidence(evidence, scope.Forward.Input) ||
		evidence == wal.GrantEvidence ||
		evidence == wal.InstalledEvidence || evidence == wal.BridgeRetiredEvidence ||
		!proto.Equal(wire, &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{
			Accepted: wire.GetAccepted(), Revision: wire.GetRevision(), Evidence: managedEndpointWireReference(evidence),
		}) {
		return zero, invalidBackingChangeDelivery()
	}
	return PostgresReplicationBridgeRetirementResult{
		WALObservation: &observed,
		Revision:       wire.GetRevision(),
		Evidence:       evidence,
	}, nil
}
