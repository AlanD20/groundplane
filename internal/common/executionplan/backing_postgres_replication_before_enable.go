package executionplan

import (
	"encoding/json"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type PostgresReplicationBeforeEnableScope struct {
	ReplayReceipt    backingchange.Receipt                         `json:"replay_receipt"`
	Replay           []byte                                        `json:"replay"`
	ReplayRevision   int64                                         `json:"replay_revision"`
	ReplayRecordedAt time.Time                                     `json:"replay_recorded_at"`
	Enable           backingchange.Effect                          `json:"enable"`
	Promotion        *PostgresReplicationInterruptedPromotionScope `json:"promotion,omitempty"`
}

type PostgresReplicationBeforeEnableReport struct {
	Observation backingchange.PostgresReplicationPrePromotionObservation `json:"observation"`
	ScopeSHA256 string                                                   `json:"scope_sha256"`
}

func validPostgresReplicationVerifyBoundary(scope PostgresReplicationBridgeRetirementScope,
	verify *PostgresReplicationVerifyFinalDataRecoveryScope,
) bool {
	before := verify.BeforeEnable
	if before == nil {
		return validBridgeRetirementInstant(verify.GrantRecordedAt)
	}
	if !verify.GrantRecordedAt.IsZero() || before.ReplayRevision <= verify.GrantRevision ||
		!validBridgeRetirementInstant(before.ReplayRecordedAt) ||
		backingchange.OpenPostgresReplicationReplay(scope.Plan, scope.Cutover, before.ReplayReceipt.Proof,
			before.Replay, verify.Cutoff) != nil {
		return false
	}
	completed, err := scope.Cutover.Acknowledge(scope.Plan, before.ReplayReceipt)
	if err != nil {
		return false
	}
	stage, err := completed.Begin(scope.Plan)
	return err == nil && stage.Pending != nil && stage.Pending.Step == backingchange.EnableCandidate &&
		*stage.Pending == before.Enable && validInterruptedPromotionScope(scope, verify, before)
}

func IsPostgresReplicationBeforeEnableRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) bool {
	_, ok := wire.GetAction().(*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_EnableCandidateRecoveryObserved)
	return ok
}

func EncodePostgresReplicationBeforeEnableRequest(scope *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	observation backingchange.PostgresReplicationPrePromotionObservation,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, error) {
	digest, err := postgresReplicationWriterFenceScopeSHA256(scope)
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(PostgresReplicationBeforeEnableReport{Observation: observation, ScopeSHA256: digest})
	if err != nil {
		return nil, err
	}
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest{Scope: proto.CloneOf(scope),
		Action: &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_EnableCandidateRecoveryObserved{
			EnableCandidateRecoveryObserved: raw,
		},
	}
	if _, _, err := DecodePostgresReplicationBeforeEnableRequest(wire, postgresReplicationBridgeRetirementActor(scope)); err != nil {
		return nil, err
	}
	return wire, nil
}

func DecodePostgresReplicationBeforeEnableRequest(wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementScope, PostgresReplicationBeforeEnableReport, error) {
	var zero PostgresReplicationBridgeRetirementScope
	var report PostgresReplicationBeforeEnableReport
	if RejectUnknown(wire) != nil {
		return zero, report, invalidBackingChangeDelivery()
	}
	scope, err := openPostgresReplicationBridgeRetirementScope(wire.GetScope(), actor)
	if err != nil || scope.WriterFenceRecovery == nil || scope.WriterFenceRecovery.VerifyFinalData == nil {
		return zero, report, invalidBackingChangeDelivery()
	}
	verify := scope.WriterFenceRecovery.VerifyFinalData
	before, action := verify.BeforeEnable, wire.GetEnableCandidateRecoveryObserved()
	if before == nil || before.Promotion != nil ||
		decodeBoundedPostgresCanonical(
			action,
			&report,
			maximumPostgresReplicationWriterFenceObservationPayload,
		) != nil {
		return zero, PostgresReplicationBeforeEnableReport{}, invalidBackingChangeDelivery()
	}
	fence := scope.Cutover.Receipts[1]
	cutoff, err := backingchange.OpenPostgresReplicationCutoff(scope.Plan, fence.Effect, fence.Proof,
		verify.CutoffEvidence, verify.Cutoff, scope.WriterFenceRecovery.Verified.SourceFloor)
	if err != nil {
		return zero, PostgresReplicationBeforeEnableReport{}, invalidBackingChangeDelivery()
	}
	digest, err := postgresReplicationWriterFenceScopeSHA256(wire.GetScope())
	if err != nil || report.ScopeSHA256 != digest || report.Observation.ObservedAt.Before(scope.Forward.Deadline) ||
		report.Observation.ObservedAt.Before(before.ReplayRecordedAt) ||
		report.Observation.Validate(before.ReplayRevision, before.ReplayReceipt.Proof, cutoff.Identity) != nil {
		return zero, PostgresReplicationBeforeEnableReport{}, invalidBackingChangeDelivery()
	}
	saved, err := backingchange.OpenPostgresReplicationReplayCandidate(scope.Plan, scope.Cutover,
		before.ReplayReceipt.Proof, before.Replay, verify.Cutoff)
	if err != nil || !report.Observation.ContinuesReplay(saved.Replay) {
		return zero, PostgresReplicationBeforeEnableReport{}, invalidBackingChangeDelivery()
	}
	return scope, report, nil
}

func encodePostgresReplicationBeforeEnableReply(
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	result PostgresReplicationBridgeRetirementResult,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{Accepted: proto.CloneOf(request),
		Revision: result.Revision, Evidence: managedEndpointWireReference(result.Evidence)}
	opened, err := openPostgresReplicationBeforeEnableReply(
		wire,
		postgresReplicationBridgeRetirementActor(request.GetScope()),
	)
	if err != nil || result.BeforeEnable == nil || *opened.BeforeEnable != *result.BeforeEnable {
		return nil, invalidBackingChangeDelivery()
	}
	opened.BeforeEnable = result.BeforeEnable
	if opened != result {
		return nil, invalidBackingChangeDelivery()
	}
	return wire, nil
}

func openPostgresReplicationBeforeEnableReply(wire *agentpb.BackingChangePostgresReplicationBridgeRetirementReply,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementResult, error) {
	var zero PostgresReplicationBridgeRetirementResult
	scope, report, err := DecodePostgresReplicationBeforeEnableRequest(wire.GetAccepted(), actor)
	evidence := managedEndpointInput(wire.GetEvidence())
	if err != nil || wire.GetRevision() <= scope.WriterFenceRecovery.VerifyFinalData.BeforeEnable.ReplayRevision ||
		!validSeedRecoveryEvidence(evidence, scope.Forward.Input) || evidence == report.Observation.PriorEvidence ||
		!proto.Equal(wire, &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{Accepted: wire.GetAccepted(),
			Revision: wire.GetRevision(), Evidence: managedEndpointWireReference(evidence)}) {
		return zero, invalidBackingChangeDelivery()
	}
	return PostgresReplicationBridgeRetirementResult{
		BeforeEnable: &report,
		Revision:     wire.GetRevision(),
		Evidence:     evidence,
	}, nil
}
