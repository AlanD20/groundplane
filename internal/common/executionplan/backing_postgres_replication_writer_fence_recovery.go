package executionplan

import (
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const maximumPostgresReplicationWriterFenceObservationPayload = 16 * 1024

type PostgresReplicationWriterFenceRecovery struct {
	Verified          backingchange.PostgresReplicationVerifiedStandby        `json:"verified"`
	SlotReceipt       backingchange.PostgresReplicationSlotReceipt            `json:"slot_receipt"`
	SlotRevision      int64                                                   `json:"slot_revision"`
	SlotEvidence      workexecution.Input                                     `json:"slot_evidence"`
	Seed              backingchange.PostgresReplicationSeedReceipt            `json:"seed"`
	StandbyCreate     backingchange.PostgresReplicationStandbyCreateGrant     `json:"standby_create"`
	TLS               backingchange.PostgresReplicationTLSProof               `json:"tls"`
	FenceEvidence     workexecution.Input                                     `json:"fence_evidence"`
	Intent            backingchange.PostgresReplicationWriterFenceIntent      `json:"intent,omitzero"`
	Grant             backingchange.PostgresReplicationWriterFenceGrant       `json:"grant,omitzero"`
	GrantEvidence     workexecution.Input                                     `json:"grant_evidence,omitzero"`
	Isolation         backingchange.PostgresReplicationWriterFenceObservation `json:"isolation,omitzero"`
	IsolationRevision int64                                                   `json:"isolation_revision,omitempty"`
	IsolationEvidence workexecution.Input                                     `json:"isolation_evidence,omitzero"`
	DrainGrant        *backingchange.PostgresReplicationWriterDrainGrant      `json:"drain_grant,omitempty"`
	DrainEvidence     workexecution.Input                                     `json:"drain_grant_evidence,omitzero"`
	Drain             backingchange.PostgresReplicationWriterDrainObservation `json:"drain,omitzero"`
	DrainRevision     int64                                                   `json:"drain_revision,omitempty"`
	DrainedEvidence   workexecution.Input                                     `json:"drain_evidence,omitzero"`
	Cutoff            *PostgresReplicationWriterFenceCutoffScope              `json:"cutoff,omitempty"`
	DrainRecovery     *PostgresReplicationWriterRecoveryDrainScope            `json:"drain_recovery,omitempty"`
	VerifyFinalData   *PostgresReplicationVerifyFinalDataRecoveryScope        `json:"verify_final_data,omitempty"`
	Attached          *PostgresReplicationWriterFenceAttachedScope            `json:"attached,omitempty"`
	DisconnectRetry   *PostgresReplicationWriterDisconnectRetryScope          `json:"disconnect_retry,omitempty"`
}

func (recovery PostgresReplicationWriterFenceRecovery) FenceIntent() backingchange.PostgresReplicationWriterFenceIntent {
	if recovery.Grant.Revision != 0 {
		return recovery.Grant.Preflight.Intent
	}
	return recovery.Intent
}

func validPostgresReplicationWriterFenceRecoveryScope(scope PostgresReplicationBridgeRetirementScope) bool {
	recovery, original := scope.WriterFenceRecovery, scope.Forward
	intent := recovery.FenceIntent()
	if scope.Create.Revision != 0 || scope.CreatedRevision != 0 || scope.AttachRecovery != nil ||
		scope.DetachRecovery != nil ||
		scope.SlotRecovery != nil ||
		scope.SlotRetirement != nil ||
		scope.SeedRecovery != nil ||
		scope.WALRecovery != nil ||
		scope.ProtectedSourceRecovery != nil ||
		scope.StandbyAccessRetiredRevision != 0 ||
		scope.ProtectedSourceTLSRetiredRevision != 0 ||
		scope.SeedStageSlotAbsenceRevision != 0 ||
		!validPostgresReplicationSeedHelperScope(scope, 0) ||
		!validWriterFenceRecoveryPhase(scope, intent) ||
		intent.Binding.Mode != scope.Plan.Mode ||
		recovery.Verified.AttemptID != original.ID ||
		intent.Validate(recovery.Verified) != nil ||
		scope.VerifyCandidateRevision != recovery.Verified.VerifyCandidateRevision ||
		scope.Cutover.Receipts[0].Proof != recovery.Verified.ObservationEvidence ||
		intent.Original != scope.Review.Source ||
		!validWriterFenceHistoricalGrant(original, recovery) {
		return false
	}
	isolation := recovery.Isolation.Recovery
	if isolation != (backingchange.PostgresReplicationWriterIsolationRecovery{}) &&
		(!recovery.Isolation.ValidRecoveredIsolation(original, recovery.Grant, recovery.IsolationRevision) ||
			isolation.Actor.Generation > scope.Replacement.Generation ||
			isolation.Actor.Generation == scope.Replacement.Generation && isolation.Actor != scope.Replacement) {
		return false
	}
	grantRecovery := recovery.Grant.Recovery
	if grantRecovery != (backingchange.PostgresReplicationWriterFenceGrantRecovery{}) &&
		(grantRecovery.Actor.Generation > scope.Replacement.Generation ||
			grantRecovery.Actor.Generation == scope.Replacement.Generation && grantRecovery.Actor != scope.Replacement) {
		return false
	}
	return validWriterFenceRecoveryStandby(scope) && validWriterFenceRecoveryEvidence(original.Input, recovery) &&
		validAttachedPostgresWriterFenceScope(scope) &&
		validPostgresWriterDisconnectRetryScope(scope) &&
		validWriterRecoveryDrainScope(scope) && validWriterFenceCutoffScope(scope)
}

func validWriterFenceRecoveryPhase(scope PostgresReplicationBridgeRetirementScope,
	intent backingchange.PostgresReplicationWriterFenceIntent,
) bool {
	history, stage := scope.WriterFenceRecovery, scope.Cutover
	if history.VerifyFinalData == nil {
		return len(stage.Receipts) == 1 && intent.Effect == *stage.Pending
	}
	return len(stage.Receipts) == 2 && stage.Pending.Step == backingchange.VerifyFinalData &&
		stage.Receipts[1].Effect == intent.Effect && history.Cutoff == nil && history.DrainRecovery == nil &&
		validVerifyFinalDataRecoveryScope(scope)
}

func validWriterFenceHistoricalGrant(
	original workexecution.Attempt,
	recovery *PostgresReplicationWriterFenceRecovery,
) bool {
	grant := recovery.Grant
	if grant.Revision == 0 {
		return grant == (backingchange.PostgresReplicationWriterFenceGrant{}) &&
			recovery.IsolationRevision == 0 && recovery.Isolation == (backingchange.PostgresReplicationWriterFenceObservation{}) &&
			recovery.DrainGrant == nil && recovery.DrainRevision == 0 &&
			recovery.Drain == (backingchange.PostgresReplicationWriterDrainObservation{})
	}
	if grant.Recovery != (backingchange.PostgresReplicationWriterFenceGrantRecovery{}) {
		return recovery.Intent == (backingchange.PostgresReplicationWriterFenceIntent{}) &&
			grant.Replay && grant.ValidRecovery(original)
	}
	return recovery.Intent == (backingchange.PostgresReplicationWriterFenceIntent{}) &&
		grant.Replay && grant.Revision > grant.Preflight.Intent.FenceRevision &&
		grant.Preflight.ExactlyReviewedEndpoints &&
		validPostgresBridgeWireInstant(grant.Preflight.ObservedAt, *original.StartedAt, original.Deadline) &&
		validPostgresBridgeWireInstant(grant.AdmittedAt, grant.Preflight.ObservedAt, original.Deadline) &&
		validBridgeRetirementInstant(grant.ExpiresAt) && !grant.ExpiresAt.After(original.Deadline) &&
		grant.ExpiresAt.After(grant.AdmittedAt) &&
		grant.ExpiresAt.Sub(grant.AdmittedAt) <= backingchange.PostgresReplicationWriterFenceWindow
}

func validWriterFenceRecoveryStandby(scope PostgresReplicationBridgeRetirementScope) bool {
	recovery, review := scope.WriterFenceRecovery, scope.Review
	verified, create := recovery.Verified, recovery.StandbyCreate
	prepared, placement := verified.Preparation, verified.Created.Placement
	source, err := review.Source.Reference(scope.Plan.PriorRuntime.ID)
	if err != nil {
		return false
	}
	intent, err := backingchange.NewPostgresReplicationSlotIntent(scope.Forward, scope.Cutover.Receipts[0].Effect,
		source, review.SlotNonce, review.MaximumRetainedWALBytes)
	slot, seed := recovery.SlotReceipt, recovery.Seed
	return err == nil && slot.Intent == intent && slot.Intent.Slot == verified.Slot &&
		slot.Source == verified.SourceFloor &&
		recovery.SlotRevision > slot.GrantRevision &&
		validSeedRecoveryEvidence(recovery.SlotEvidence, scope.Forward.Input) &&
		seed.Validate(scope.Forward.ID, review.Source.Storage) == nil &&
		seed.Launch.SlotReceiptRevision == recovery.SlotRevision &&
		seed.Launch.SlotReceiptEvidence == recovery.SlotEvidence &&
		seed.LaunchRevision < prepared.SeedReceiptRevision &&
		seed.Launch.CandidateInput == verified.CandidateInput &&
		seed.Launch.CandidateVolume == verified.CandidateVolume &&
		seed.Data == placement.DataStorage &&
		seed.Launch.StageStorage == placement.StageStorage &&
		seed.Launch.StageVolume == placement.StageVolume &&
		seed.ManifestSHA256 == placement.ManifestSHA256 &&
		recovery.TLS.Validate() == nil &&
		create.Replay &&
		create.Revision == verified.Created.GrantRevision &&
		create.Preflight.Placement == placement &&
		create.Preflight.SourceReceiptRevision > prepared.SeedReceiptRevision &&
		validSeedRecoveryEvidence(create.Preflight.SourceReceiptEvidence, scope.Forward.Input) &&
		create.Preflight.NameVacant &&
		create.Preflight.AccessVolumeVacant &&
		review.Bridge.Network == prepared.Network &&
		review.Bridge.SourceAddress == prepared.SourceAddress &&
		review.Bridge.StandbyAddress == prepared.StandbyAddress
}

func validWriterFenceRecoveryEvidence(plan workexecution.Input, recovery *PostgresReplicationWriterFenceRecovery) bool {
	history := []struct {
		positive bool
		evidence workexecution.Input
	}{
		{true, recovery.FenceEvidence},
		{recovery.Grant.Revision > 0, recovery.GrantEvidence},
		{recovery.IsolationRevision > 0, recovery.IsolationEvidence},
		{recovery.DrainGrant != nil, recovery.DrainEvidence},
		{recovery.DrainRevision > 0, recovery.DrainedEvidence},
	}
	seen := make(map[workexecution.Input]struct{}, len(history))
	for _, row := range history {
		if !row.positive {
			if row.evidence != (workexecution.Input{}) {
				return false
			}
			continue
		}
		if _, repeated := seen[row.evidence]; repeated || !validSeedRecoveryEvidence(row.evidence, plan) {
			return false
		}
		seen[row.evidence] = struct{}{}
	}
	return true
}

func IsPostgresReplicationWriterFenceRecoveryObservationRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) bool {
	_, ok := wire.GetAction().(*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_WriterFenceRecoveryObserved)
	return ok && !isAttachedPostgresWriterFenceRequest(wire) && !isPostgresWriterDisconnectRetryRequest(wire)
}

func EncodePostgresReplicationWriterFenceRecoveryObservationRequest(
	scope *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	observed backingchange.PostgresReplicationWriterFenceRecoveryObservation,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, error) {
	raw, err := json.Marshal(observed)
	if err != nil {
		return nil, err
	}
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest{Scope: proto.CloneOf(scope),
		Action: &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_WriterFenceRecoveryObserved{
			WriterFenceRecoveryObserved: raw,
		}}
	if _, _, err := DecodePostgresReplicationWriterFenceRecoveryObservationRequest(wire, postgresReplicationBridgeRetirementActor(scope)); err != nil {
		return nil, err
	}
	return wire, nil
}

func DecodePostgresReplicationWriterFenceRecoveryObservationRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementScope, backingchange.PostgresReplicationWriterFenceRecoveryObservation, error) {
	var zero PostgresReplicationBridgeRetirementScope
	var observed backingchange.PostgresReplicationWriterFenceRecoveryObservation
	if RejectUnknown(wire) != nil {
		return zero, observed, invalidBackingChangeDelivery()
	}
	scope, err := openPostgresReplicationBridgeRetirementScope(wire.GetScope(), actor)
	action, ok := wire.GetAction().(*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_WriterFenceRecoveryObserved)
	recovery := scope.WriterFenceRecovery
	if err != nil || recovery == nil || recovery.Attached != nil || recovery.DisconnectRetry != nil ||
		recovery.Cutoff != nil ||
		recovery.DrainRecovery != nil ||
		recovery.VerifyFinalData != nil ||
		!ok ||
		action == nil ||
		decodeBoundedPostgresCanonical(
			action.WriterFenceRecoveryObserved,
			&observed,
			maximumPostgresReplicationWriterFenceObservationPayload,
		) != nil ||
		observed.DisconnectRetryRevision != 0 ||
		recovery.IsolationRevision == 0 &&
			recovery.Grant.Recovery != (backingchange.PostgresReplicationWriterFenceGrantRecovery{}) &&
			observed.ObservedAt.Before(recovery.Grant.ExpiresAt) ||
		observed.Validate(
			scope.Forward,
			recovery.Verified,
			recovery.FenceIntent(),
			recovery.Grant,
			recovery.Isolation,
			recovery.IsolationRevision,
			recovery.DrainGrant,
			recovery.Drain,
			recovery.DrainRevision,
		) != nil {
		return zero, backingchange.PostgresReplicationWriterFenceRecoveryObservation{}, invalidBackingChangeDelivery()
	}
	return scope, observed, nil
}

func encodePostgresReplicationWriterFenceRecoveryObservationReply(
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	result PostgresReplicationBridgeRetirementResult,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{Accepted: proto.CloneOf(request),
		Revision: result.Revision, Evidence: managedEndpointWireReference(result.Evidence)}
	opened, err := openPostgresReplicationWriterFenceRecoveryObservationReply(
		wire, postgresReplicationBridgeRetirementActor(request.GetScope()),
	)
	if err != nil || result.WriterFenceRecoveryObservation == nil ||
		!opened.WriterFenceRecoveryObservation.Equal(*result.WriterFenceRecoveryObservation) {
		return nil, invalidBackingChangeDelivery()
	}
	opened.WriterFenceRecoveryObservation = result.WriterFenceRecoveryObservation
	if opened != result {
		return nil, invalidBackingChangeDelivery()
	}
	return wire, nil
}

func openPostgresReplicationWriterFenceRecoveryObservationReply(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementReply,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementResult, error) {
	var zero PostgresReplicationBridgeRetirementResult
	scope, observed, err := DecodePostgresReplicationWriterFenceRecoveryObservationRequest(wire.GetAccepted(), actor)
	evidence := managedEndpointInput(wire.GetEvidence())
	if err != nil ||
		wire.GetRevision() <= max(
			observed.FenceRevision,
			observed.GrantRevision,
			observed.IsolationRevision,
			observed.DrainGrantRevision,
			observed.DrainRevision,
		) ||
		!validSeedRecoveryEvidence(evidence, scope.Forward.Input) ||
		!proto.Equal(wire, &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{Accepted: wire.GetAccepted(),
			Revision: wire.GetRevision(), Evidence: managedEndpointWireReference(evidence)}) {
		return zero, invalidBackingChangeDelivery()
	}
	history := scope.WriterFenceRecovery
	if evidence == history.FenceEvidence || evidence == history.GrantEvidence ||
		evidence == history.IsolationEvidence ||
		evidence == history.DrainEvidence ||
		evidence == history.DrainedEvidence {
		return zero, invalidBackingChangeDelivery()
	}
	return PostgresReplicationBridgeRetirementResult{
		WriterFenceRecoveryObservation: &observed, Revision: wire.GetRevision(), Evidence: evidence,
	}, nil
}
