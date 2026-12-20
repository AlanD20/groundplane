package executionplan

import (
	"encoding/json"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type PostgresReplicationVerifyFinalDataRecoveryScope struct {
	Cutoff          []byte                                                     `json:"cutoff"`
	CutoffRevision  int64                                                      `json:"cutoff_revision"`
	CutoffEvidence  workexecution.Input                                        `json:"cutoff_evidence"`
	GrantRevision   int64                                                      `json:"grant_revision"`
	GrantEvidence   workexecution.Input                                        `json:"grant_evidence"`
	GrantRecordedAt time.Time                                                  `json:"grant_recorded_at"`
	RecoveryDrain   *backingchange.PostgresReplicationWriterRecoveryDrainGrant `json:"recovery_drain,omitempty"`
	BeforeEnable    *PostgresReplicationBeforeEnableScope                      `json:"before_enable,omitempty"`
}

func validVerifyFinalDataRecoveryScope(scope PostgresReplicationBridgeRetirementScope) bool {
	history, stage := scope.WriterFenceRecovery, scope.Cutover
	verify, fence := history.VerifyFinalData, stage.Receipts[1]
	isolation, err := history.Isolation.Reference()
	ordinary := history.Isolation.Recovery == (backingchange.PostgresReplicationWriterIsolationRecovery{}) &&
		validPostgresBridgeWireInstant(history.Isolation.ObservedAt, history.Grant.AdmittedAt, scope.Forward.Deadline)
	if err != nil || history.Grant.Revision == 0 || !history.Grant.Replay ||
		history.Isolation.Intent != history.FenceIntent() || history.Isolation.GrantRevision != history.Grant.Revision ||
		history.IsolationRevision <= history.Grant.Revision ||
		!ordinary &&
			!history.Isolation.ValidRecoveredIsolation(scope.Forward, history.Grant, history.IsolationRevision) ||
		isolation != history.IsolationEvidence || isolation != fence.Proof ||
		verify.CutoffEvidence != fence.FinalCommit || verify.CutoffEvidence != stage.Pending.FinalCommit ||
		verify.CutoffRevision <= max(history.IsolationRevision, history.DrainRevision) ||
		verify.GrantRevision <= verify.CutoffRevision ||
		!validSeedRecoveryEvidence(verify.GrantEvidence, scope.Forward.Input) ||
		verify.GrantEvidence == history.FenceEvidence || verify.GrantEvidence == verify.CutoffEvidence ||
		!validPostgresReplicationVerifyBoundary(scope, verify) {
		return false
	}
	if _, err := backingchange.OpenPostgresReplicationCutoff(scope.Plan, fence.Effect, fence.Proof,
		verify.CutoffEvidence, verify.Cutoff, history.Verified.SourceFloor); err != nil {
		return false
	}
	if grant := verify.RecoveryDrain; grant != nil {
		return grant.Replay && grant.Revision < verify.CutoffRevision &&
			grant.Validate(scope.Forward.Executor, scope.Replacement, grant.Preflight) == nil &&
			validWriterFenceObservationInScope(scope, grant.Preflight)
	}
	return true
}

func IsPostgresReplicationVerifyFinalDataRecoveryRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) bool {
	_, ok := wire.GetAction().(*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_VerifyFinalDataRecovered)
	return ok
}

func EncodePostgresReplicationVerifyFinalDataRecoveryRequest(
	scope *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	proof backingchange.PostgresReplicationVerifyFinalDataRecoveryProof,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, error) {
	digest, err := postgresReplicationWriterFenceScopeSHA256(scope)
	if err != nil {
		return nil, err
	}
	proof.ScopeSHA256 = digest
	raw, err := json.Marshal(proof)
	if err != nil {
		return nil, err
	}
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest{
		Scope: proto.CloneOf(scope),
		Action: &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_VerifyFinalDataRecovered{
			VerifyFinalDataRecovered: raw,
		},
	}
	if _, _, err := DecodePostgresReplicationVerifyFinalDataRecoveryRequest(wire, postgresReplicationBridgeRetirementActor(scope)); err != nil {
		return nil, err
	}
	return wire, nil
}

func DecodePostgresReplicationVerifyFinalDataRecoveryRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementScope, backingchange.PostgresReplicationVerifyFinalDataRecoveryProof, error) {
	var zero PostgresReplicationBridgeRetirementScope
	var proof backingchange.PostgresReplicationVerifyFinalDataRecoveryProof
	if RejectUnknown(wire) != nil {
		return zero, proof, invalidBackingChangeDelivery()
	}
	scope, err := openPostgresReplicationBridgeRetirementScope(wire.GetScope(), actor)
	history := scope.WriterFenceRecovery
	action, ok := wire.GetAction().(*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_VerifyFinalDataRecovered)
	if err != nil || history == nil || history.VerifyFinalData == nil || history.VerifyFinalData.BeforeEnable != nil ||
		!ok || action == nil ||
		decodeBoundedPostgresCanonical(
			action.VerifyFinalDataRecovered,
			&proof,
			maximumPostgresReplicationWriterFenceObservationPayload,
		) != nil {
		return zero, backingchange.PostgresReplicationVerifyFinalDataRecoveryProof{}, invalidBackingChangeDelivery()
	}
	digest, err := postgresReplicationWriterFenceScopeSHA256(wire.GetScope())
	verify := history.VerifyFinalData
	if err != nil || proof.ScopeSHA256 != digest || proof.ObservedAt.Before(scope.Forward.Deadline) ||
		proof.ObservedAt.Before(verify.GrantRecordedAt) ||
		proof.Validate(scope.Plan, scope.Cutover, verify.Cutoff, verify.CutoffRevision, verify.CutoffEvidence) != nil {
		return zero, backingchange.PostgresReplicationVerifyFinalDataRecoveryProof{}, invalidBackingChangeDelivery()
	}
	return scope, proof, nil
}

func encodePostgresReplicationVerifyFinalDataRecoveryReply(
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	result PostgresReplicationBridgeRetirementResult,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{Accepted: proto.CloneOf(request),
		Revision: result.Revision, Evidence: managedEndpointWireReference(result.Evidence)}
	opened, err := openPostgresReplicationVerifyFinalDataRecoveryReply(
		wire,
		postgresReplicationBridgeRetirementActor(request.GetScope()),
	)
	if err != nil || result.VerifyFinalDataRecoveryProof == nil ||
		!opened.VerifyFinalDataRecoveryProof.Equal(*result.VerifyFinalDataRecoveryProof) {
		return nil, invalidBackingChangeDelivery()
	}
	opened.VerifyFinalDataRecoveryProof = result.VerifyFinalDataRecoveryProof
	if opened != result {
		return nil, invalidBackingChangeDelivery()
	}
	return wire, nil
}

func openPostgresReplicationVerifyFinalDataRecoveryReply(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementReply,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementResult, error) {
	var zero PostgresReplicationBridgeRetirementResult
	scope, proof, err := DecodePostgresReplicationVerifyFinalDataRecoveryRequest(wire.GetAccepted(), actor)
	evidence := managedEndpointInput(wire.GetEvidence())
	if err != nil || wire.GetRevision() <= scope.WriterFenceRecovery.VerifyFinalData.GrantRevision ||
		evidence != proof.Reference ||
		!proto.Equal(wire, &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{Accepted: wire.GetAccepted(),
			Revision: wire.GetRevision(), Evidence: managedEndpointWireReference(evidence)}) {
		return zero, invalidBackingChangeDelivery()
	}
	return PostgresReplicationBridgeRetirementResult{
		VerifyFinalDataRecoveryProof: &proof,
		Revision:                     wire.GetRevision(),
		Evidence:                     evidence,
	}, nil
}
