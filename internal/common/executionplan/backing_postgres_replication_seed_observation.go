package executionplan

import (
	"encoding/json"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type PostgresReplicationSeedRecovery struct {
	Launch                     backingchange.PostgresReplicationSeedLaunch `json:"launch"`
	LaunchRevision             int64                                       `json:"launch_revision"`
	LaunchRecordedAt           time.Time                                   `json:"launch_recorded_at"`
	LaunchEvidence             workexecution.Input                         `json:"launch_evidence"`
	SeedReceiptRevision        int64                                       `json:"seed_receipt_revision,omitempty"`
	SeedReceiptEvidence        workexecution.Input                         `json:"seed_receipt_evidence,omitzero"`
	StopObservationRevision    int64                                       `json:"stop_observation_revision,omitempty"`
	RemovalCustodyRevision     int64                                       `json:"removal_custody_revision,omitempty"`
	StageHelperRemovedRevision int64                                       `json:"stage_helper_removed_revision,omitempty"`
	StageSlotAbsenceRevision   int64                                       `json:"stage_slot_absence_revision,omitempty"`
}

func validPostgresReplicationSeedRecoveryScope(
	scope PostgresReplicationBridgeRetirementScope,
	receiptRevision int64,
) bool {
	seed := scope.SeedRecovery
	if receiptRevision <= 0 || scope.SlotRecovery == nil || scope.SlotRetirement != nil ||
		scope.SeedStageSlotAbsenceRevision != 0 || scope.SeedHelperRetiredRevision != 0 ||
		scope.SeedHelperSlotReceiptEvidence != (workexecution.Input{}) {
		return false
	}
	launch, receipt, tools := seed.Launch, scope.SlotRecovery.Receipt, scope.Review.SeedTools
	effect, plan := receipt.Intent.Effect, scope.Forward.Input
	if seed.LaunchRevision <= receiptRevision || !validSeedRecoveryEvidence(seed.LaunchEvidence, plan) ||
		launch.Validate(scope.Forward.ID) != nil || launch.SlotReceiptRevision != receiptRevision ||
		!validSeedRecoveryEvidence(
			launch.SlotReceiptEvidence,
			plan,
		) || launch.SlotReceiptEvidence == seed.LaunchEvidence ||
		launch.CandidateInput != effect.CandidateInput || launch.CandidateVolume != effect.Target.VolumeID ||
		launch.HelperContainerID == scope.Review.Source.Target.ContainerID || launch.StageStorage == scope.Review.Source.Storage ||
		launch.ToolRepository != tools.RepositoryDigest || launch.ToolImageID != tools.ImageID && launch.ToolImageID != tools.ManifestDigest() ||
		!validPostgresBridgeWireInstant(launch.ObservedAt, receipt.ObservedAt, scope.Forward.Deadline) ||
		!validPostgresBridgeWireInstant(seed.LaunchRecordedAt, launch.ObservedAt, scope.Forward.Deadline) {
		return false
	}
	if seed.RemovalCustodyRevision != 0 && (seed.StopObservationRevision != 0 ||
		seed.RemovalCustodyRevision <= max(seed.LaunchRevision, seed.SeedReceiptRevision)) {
		return false
	}
	if seed.StageHelperRemovedRevision != 0 || seed.StageSlotAbsenceRevision != 0 {
		if seed.StopObservationRevision != 0 || seed.RemovalCustodyRevision != 0 ||
			seed.StageHelperRemovedRevision <= max(seed.LaunchRevision, seed.SeedReceiptRevision) ||
			seed.StageSlotAbsenceRevision <= seed.StageHelperRemovedRevision {
			return false
		}
	}
	if seed.SeedReceiptRevision == 0 {
		return seed.SeedReceiptEvidence == (workexecution.Input{}) &&
			(seed.StopObservationRevision == 0 || seed.StopObservationRevision > seed.LaunchRevision)
	}
	return seed.StopObservationRevision == 0 && seed.SeedReceiptRevision > seed.LaunchRevision &&
		validSeedRecoveryEvidence(seed.SeedReceiptEvidence, plan) &&
		seed.SeedReceiptEvidence != seed.LaunchEvidence &&
		seed.SeedReceiptEvidence != launch.SlotReceiptEvidence
}

func validSeedRecoveryEvidence(evidence, plan workexecution.Input) bool {
	return evidence.Validate() == nil && evidence.ID == plan.ID && evidence != plan
}

func IsPostgresReplicationSeedObservationRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) bool {
	_, ok := wire.GetAction().(*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SeedObserved)
	return ok
}

func EncodePostgresReplicationSeedObservationRequest(
	scope *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	observed backingchange.PostgresReplicationSeedObservation,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, error) {
	raw, err := json.Marshal(observed)
	if err != nil {
		return nil, err
	}
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest{Scope: proto.CloneOf(scope),
		Action: &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_SeedObserved{SeedObserved: raw}}
	if _, _, err := DecodePostgresReplicationSeedObservationRequest(wire, postgresReplicationBridgeRetirementActor(scope)); err != nil {
		return nil, err
	}
	return wire, nil
}

func DecodePostgresReplicationSeedObservationRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementScope, backingchange.PostgresReplicationSeedObservation, error) {
	var zero PostgresReplicationBridgeRetirementScope
	var observed backingchange.PostgresReplicationSeedObservation
	if RejectUnknown(wire) != nil {
		return zero, observed, invalidBackingChangeDelivery()
	}
	scope, err := openPostgresReplicationBridgeRetirementScope(wire.GetScope(), actor)
	seed := scope.SeedRecovery
	if err != nil || scope.ProtectedSourceRecovery != nil || seed == nil || seed.StopObservationRevision != 0 ||
		seed.RemovalCustodyRevision != 0 ||
		seed.StageSlotAbsenceRevision != 0 ||
		decodePostgresBridgeCanonical(wire.GetSeedObserved(), &observed) != nil ||
		observed.Validate(scope.Forward, seed.Launch, seed.LaunchRevision) != nil ||
		!observed.StartedAt.IsZero() && !observed.StartedAt.After(seed.LaunchRecordedAt) {
		return zero, backingchange.PostgresReplicationSeedObservation{}, invalidBackingChangeDelivery()
	}
	return scope, observed, nil
}

func openPostgresReplicationSeedObservationReply(wire *agentpb.BackingChangePostgresReplicationBridgeRetirementReply,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementResult, error) {
	var zero PostgresReplicationBridgeRetirementResult
	scope, observed, err := DecodePostgresReplicationSeedObservationRequest(wire.GetAccepted(), actor)
	if err != nil ||
		wire.GetRevision() <= max(scope.SeedRecovery.LaunchRevision, scope.SeedRecovery.SeedReceiptRevision) {
		return zero, invalidBackingChangeDelivery()
	}
	evidence := managedEndpointInput(wire.GetEvidence())
	if !validSeedRecoveryEvidence(evidence, scope.Forward.Input) || evidence == scope.SeedRecovery.LaunchEvidence ||
		evidence == scope.SeedRecovery.SeedReceiptEvidence || evidence == scope.SeedRecovery.Launch.SlotReceiptEvidence ||
		!proto.Equal(wire, &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{
			Accepted: wire.GetAccepted(), Revision: wire.GetRevision(), Evidence: managedEndpointWireReference(evidence),
		}) {
		return zero, invalidBackingChangeDelivery()
	}
	return PostgresReplicationBridgeRetirementResult{
		SeedObservation: &observed,
		Revision:        wire.GetRevision(),
		Evidence:        evidence,
	}, nil
}

func encodePostgresReplicationSeedObservationReply(
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	result PostgresReplicationBridgeRetirementResult,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{Accepted: proto.CloneOf(request),
		Revision: result.Revision, Evidence: managedEndpointWireReference(result.Evidence)}
	decoded, err := openPostgresReplicationSeedObservationReply(
		wire,
		postgresReplicationBridgeRetirementActor(request.GetScope()),
	)
	if err != nil || result.SeedObservation == nil || !result.SeedObservation.Equal(*decoded.SeedObservation) {
		return nil, invalidBackingChangeDelivery()
	}
	decoded.SeedObservation = result.SeedObservation
	if decoded != result {
		return nil, invalidBackingChangeDelivery()
	}
	return wire, nil
}
