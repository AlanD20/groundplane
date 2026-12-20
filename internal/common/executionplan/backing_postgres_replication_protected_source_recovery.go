package executionplan

import (
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type PostgresReplicationProtectedSourceFileUndo struct {
	Continuation *PostgresReplicationProtectedSourceUndoContinuation                 `json:"continuation,omitempty"`
	Observation  backingchange.PostgresReplicationProtectedSourceRecoveryObservation `json:"observation"`
	Revision     int64                                                               `json:"revision"`
	Evidence     workexecution.Input                                                 `json:"evidence"`
}

type PostgresReplicationProtectedSourceRecovery struct {
	Standby               *PostgresReplicationStandbyRecovery                          `json:"standby,omitempty"`
	SQLRecovery           *PostgresReplicationProtectedSourceSQLRecovery               `json:"sql_recovery,omitempty"`
	FileUndo              *PostgresReplicationProtectedSourceFileUndo                  `json:"file_undo,omitempty"`
	SeedReceipt           backingchange.PostgresReplicationSeedReceipt                 `json:"seed_receipt"`
	Materials             backingchange.PostgresReplicationProtectedMaterials          `json:"materials"`
	Install               backingchange.PostgresReplicationProtectedSourceInstallGrant `json:"install"`
	InstallEvidence       workexecution.Input                                          `json:"install_evidence"`
	SourceReceipt         backingchange.PostgresReplicationProtectedSourceObservation  `json:"source_receipt,omitzero"`
	SourceReceiptRevision int64                                                        `json:"source_receipt_revision,omitempty"`
	SourceReceiptEvidence workexecution.Input                                          `json:"source_receipt_evidence,omitzero"`
}

func validPostgresReplicationProtectedSourceRecoveryScope(scope PostgresReplicationBridgeRetirementScope,
	receiptRevision int64,
) bool {
	seed, protected := scope.SeedRecovery, scope.ProtectedSourceRecovery
	if seed == nil || !validPostgresReplicationSeedRecoveryScope(scope, receiptRevision) ||
		seed.StopObservationRevision != 0 || seed.RemovalCustodyRevision != 0 ||
		seed.StageSlotAbsenceRevision != 0 || seed.SeedReceiptRevision <= 0 ||
		protected.SeedReceipt.Launch != seed.Launch || protected.SeedReceipt.LaunchRevision != seed.LaunchRevision ||
		protected.SeedReceipt.Validate(scope.Forward.ID, scope.Review.Source.Storage) != nil ||
		!protected.SeedReceipt.StartedAt.After(seed.LaunchRecordedAt) ||
		!validPostgresPreparationTime(scope.Forward, protected.SeedReceipt.ObservedAt) {
		return false
	}
	install, material, plan := protected.Install, protected.Materials, scope.Forward.Input
	if !install.Replay || install.MaterialRevision <= seed.SeedReceiptRevision ||
		install.Revision <= install.MaterialRevision ||
		install.SourceConfig != material.SourceConfig ||
		!validPostgresReplicationProtectedMaterials(scope.Forward, material) ||
		!validSeedRecoveryEvidence(install.MaterialEvidence, plan) ||
		!validSeedRecoveryEvidence(protected.InstallEvidence, plan) ||
		protected.InstallEvidence == install.MaterialEvidence ||
		!validPostgresReplicationProtectedInstallExpiry(&install, scope.Forward.Deadline) ||
		!validPostgresBridgeWireInstant(install.AdmittedAt, material.ObservedAt, scope.Forward.Deadline) {
		return false
	}
	if undo := protected.FileUndo; undo != nil &&
		(undo.Revision <= max(install.Revision, protected.SourceReceiptRevision) ||
			!validSeedRecoveryEvidence(undo.Evidence, plan) ||
			undo.Evidence == protected.InstallEvidence || undo.Evidence == install.MaterialEvidence ||
			undo.Evidence == protected.SourceReceiptEvidence ||
			!protected.validObservation(scope.Forward, undo.Observation) ||
			!validPostgresReplicationProtectedSourceUndoContinuation(scope, *undo)) {
		return false
	}
	if !validPostgresReplicationProtectedSourceSQLRecoveryScope(scope) ||
		!validPostgresReplicationStandbyRecoveryScope(scope) {
		return false
	}
	receipt := protected.SourceReceipt
	if protected.SourceReceiptRevision == 0 {
		return receipt == (backingchange.PostgresReplicationProtectedSourceObservation{}) &&
			protected.SourceReceiptEvidence == (workexecution.Input{})
	}
	slot := scope.SlotRecovery.Receipt
	minimum, minimumErr := postgres16protocol.ParseWALLSN(slot.Source.FlushLSN)
	observed, observedErr := postgres16protocol.ParseWALLSN(receipt.Source.FlushLSN)
	return minimumErr == nil && observedErr == nil && observed >= minimum &&
		protected.SourceReceiptRevision > install.Revision &&
		validSeedRecoveryEvidence(protected.SourceReceiptEvidence, plan) &&
		protected.SourceReceiptEvidence != protected.InstallEvidence &&
		protected.SourceReceiptEvidence != install.MaterialEvidence &&
		receipt.AdmissionRevision == install.Revision && receipt.SourceConfig == install.SourceConfig &&
		receipt.MaterialEvidence == install.MaterialEvidence &&
		receipt.Role == slot.Intent.Slot && receipt.Source.SystemID == slot.Source.SystemID &&
		receipt.Source.Timeline == slot.Source.Timeline &&
		!receipt.InstalledAt.Before(install.AdmittedAt) && receipt.ConfigLoadedAt.Before(install.ExpiresAt) &&
		validPostgresReplicationProtectedSourceObservation(scope.Forward, scope.VerifyCandidateRevision, receipt)
}

func IsPostgresReplicationProtectedSourceRecoveryRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) bool {
	_, ok := wire.GetAction().(*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceObserved)
	return ok
}

func EncodePostgresReplicationProtectedSourceRecoveryRequest(
	scope *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	observed backingchange.PostgresReplicationProtectedSourceRecoveryObservation,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, error) {
	raw, err := json.Marshal(observed)
	if err != nil {
		return nil, err
	}
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest{Scope: proto.CloneOf(scope),
		Action: &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceObserved{
			ProtectedSourceObserved: raw,
		}}
	if _, _, err := DecodePostgresReplicationProtectedSourceRecoveryRequest(wire, postgresReplicationBridgeRetirementActor(scope)); err != nil {
		return nil, err
	}
	return wire, nil
}

func DecodePostgresReplicationProtectedSourceRecoveryRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementScope, backingchange.PostgresReplicationProtectedSourceRecoveryObservation, error) {
	var zero PostgresReplicationBridgeRetirementScope
	var observed backingchange.PostgresReplicationProtectedSourceRecoveryObservation
	if RejectUnknown(wire) != nil {
		return zero, observed, invalidBackingChangeDelivery()
	}
	scope, err := openPostgresReplicationBridgeRetirementScope(wire.GetScope(), actor)
	action, ok := wire.GetAction().(*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ProtectedSourceObserved)
	if err != nil || scope.ProtectedSourceRecovery == nil || scope.ProtectedSourceRecovery.FileUndo != nil ||
		scope.ProtectedSourceRecovery.Standby != nil ||
		!ok ||
		action == nil ||
		decodePostgresBridgeCanonical(action.ProtectedSourceObserved, &observed) != nil ||
		!scope.ProtectedSourceRecovery.validObservation(scope.Forward, observed) {
		return zero, backingchange.PostgresReplicationProtectedSourceRecoveryObservation{}, invalidBackingChangeDelivery()
	}
	return scope, observed, nil
}

func encodePostgresReplicationProtectedSourceRecoveryReply(
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	result PostgresReplicationBridgeRetirementResult,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{Accepted: proto.CloneOf(request),
		Revision: result.Revision, Evidence: managedEndpointWireReference(result.Evidence)}
	opened, err := openPostgresReplicationProtectedSourceRecoveryReply(
		wire,
		postgresReplicationBridgeRetirementActor(request.GetScope()),
	)
	if err != nil || result.ProtectedSourceObservation == nil ||
		*result.ProtectedSourceObservation != *opened.ProtectedSourceObservation {
		return nil, invalidBackingChangeDelivery()
	}
	opened.ProtectedSourceObservation = result.ProtectedSourceObservation
	if opened != result {
		return nil, invalidBackingChangeDelivery()
	}
	return wire, nil
}

func openPostgresReplicationProtectedSourceRecoveryReply(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementReply,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementResult, error) {
	var zero PostgresReplicationBridgeRetirementResult
	scope, observed, err := DecodePostgresReplicationProtectedSourceRecoveryRequest(wire.GetAccepted(), actor)
	if err != nil {
		return zero, err
	}
	protected, evidence := scope.ProtectedSourceRecovery, managedEndpointInput(wire.GetEvidence())
	if wire.GetRevision() <= max(protected.Install.Revision, protected.SourceReceiptRevision) ||
		!validSeedRecoveryEvidence(evidence, scope.Forward.Input) ||
		evidence == protected.InstallEvidence ||
		evidence == protected.Install.MaterialEvidence || evidence == protected.SourceReceiptEvidence ||
		!proto.Equal(wire, &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{
			Accepted: wire.GetAccepted(), Revision: wire.GetRevision(), Evidence: managedEndpointWireReference(evidence),
		}) {
		return zero, invalidBackingChangeDelivery()
	}
	return PostgresReplicationBridgeRetirementResult{
		ProtectedSourceObservation: &observed,
		Revision:                   wire.GetRevision(),
		Evidence:                   evidence,
	}, nil
}

func (protected PostgresReplicationProtectedSourceRecovery) validObservation(forward workexecution.Attempt,
	observed backingchange.PostgresReplicationProtectedSourceRecoveryObservation,
) bool {
	return observed.Validate(forward, protected.Install) == nil &&
		(protected.SourceReceiptRevision == 0 || observed.Files.State == backingchange.PostgresReplicationSourcePublished &&
			observed.Files.InstalledAt.Equal(protected.SourceReceipt.InstalledAt))
}
