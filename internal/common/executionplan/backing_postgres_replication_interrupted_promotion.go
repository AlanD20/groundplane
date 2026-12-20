package executionplan

import (
	"encoding/json"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type PostgresReplicationInterruptedPromotionScope struct {
	Intent           backingchange.PostgresReplicationPrivatePromotionIntent   `json:"intent"`
	EnableEvidence   workexecution.Input                                       `json:"enable_evidence"`
	EnableRecordedAt time.Time                                                 `json:"enable_recorded_at"`
	Readback         *backingchange.PostgresReplicationPrePromotionObservation `json:"readback,omitempty"`
	Grant            *backingchange.PostgresReplicationPrivatePromotionGrant   `json:"grant,omitempty"`
	Shutdown         *PostgresReplicationInterruptedShutdownScope              `json:"shutdown,omitempty"`
}

type PostgresReplicationInterruptedPromotionReport struct {
	Preflight   *backingchange.PostgresReplicationPrivatePromotionPreflight   `json:"preflight,omitempty"`
	Grant       *backingchange.PostgresReplicationPrivatePromotionGrant       `json:"grant,omitempty"`
	Observation *backingchange.PostgresReplicationPrivatePromotionObservation `json:"observation,omitempty"`
	ScopeSHA256 string                                                        `json:"scope_sha256"`
}

func validInterruptedPromotionScope(scope PostgresReplicationBridgeRetirementScope,
	verify *PostgresReplicationVerifyFinalDataRecoveryScope, before *PostgresReplicationBeforeEnableScope,
) bool {
	promotion := before.Promotion
	if promotion == nil {
		return true
	}
	intent := promotion.Intent
	fence := scope.Cutover.Receipts[1]
	cutoff, err := backingchange.OpenPostgresReplicationCutoff(scope.Plan, fence.Effect, fence.Proof,
		verify.CutoffEvidence, verify.Cutoff, scope.WriterFenceRecovery.Verified.SourceFloor)
	if err != nil || intent.Validate() != nil || intent.Effect != before.Enable ||
		intent.Standby != scope.WriterFenceRecovery.Verified || intent.Source != cutoff.Identity ||
		intent.CutoffRevision != verify.CutoffRevision || intent.ReplayRevision != before.ReplayRevision ||
		intent.CutoffEvidence != verify.CutoffEvidence || intent.IsolationEvidence != fence.Proof ||
		intent.ReplayEvidence != before.ReplayReceipt.Proof ||
		!validSeedRecoveryEvidence(promotion.EnableEvidence, scope.Forward.Input) ||
		!validBridgeRetirementInstant(
			promotion.EnableRecordedAt,
		) || promotion.EnableRecordedAt.Before(before.ReplayRecordedAt) {
		return false
	}
	if readback := promotion.Readback; readback != nil {
		if readback.Validate(before.ReplayRevision, before.ReplayReceipt.Proof, cutoff.Identity) != nil ||
			readback.ObservedAt.Before(scope.Forward.Deadline) || readback.ObservedAt.Before(before.ReplayRecordedAt) ||
			readback.ObservedAt.After(
				promotion.EnableRecordedAt,
			) || !continuesPromotionReplay(scope, verify, before, *readback) {
			return false
		}
	}
	return (promotion.Grant == nil || promotion.Grant.Replay && validInterruptedPromotionGrant(*promotion.Grant, promotion)) &&
		validInterruptedShutdownScope(scope, promotion)
}

func continuesPromotionReplay(scope PostgresReplicationBridgeRetirementScope,
	verify *PostgresReplicationVerifyFinalDataRecoveryScope, before *PostgresReplicationBeforeEnableScope,
	observed backingchange.PostgresReplicationPrePromotionObservation,
) bool {
	saved, err := backingchange.OpenPostgresReplicationReplayCandidate(scope.Plan, scope.Cutover,
		before.ReplayReceipt.Proof, before.Replay, verify.Cutoff)
	return err == nil && observed.ContinuesReplay(saved.Replay)
}

func validInterruptedPromotionGrant(grant backingchange.PostgresReplicationPrivatePromotionGrant,
	scope *PostgresReplicationInterruptedPromotionScope,
) bool {
	return grant.Revision > scope.Intent.EnableRevision && grant.Preflight.Intent == scope.Intent &&
		grant.Preflight.Validate() == nil && !grant.Preflight.ObservedAt.Before(scope.EnableRecordedAt) &&
		validBridgeRetirementInstant(grant.AdmittedAt) && !grant.AdmittedAt.Before(grant.Preflight.ObservedAt) &&
		validBridgeRetirementInstant(grant.ExpiresAt) && grant.ExpiresAt.After(grant.AdmittedAt) &&
		grant.ExpiresAt.Sub(grant.AdmittedAt) <= backingchange.PostgresReplicationPrivatePromotionWindow
}

func IsPostgresReplicationInterruptedPromotionRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) bool {
	_, ok := wire.GetAction().(*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_PrivatePromotionRecovery)
	return ok
}

func EncodePostgresReplicationInterruptedPromotionRequest(
	scope *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	report PostgresReplicationInterruptedPromotionReport,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, error) {
	var err error
	report.ScopeSHA256, err = postgresReplicationWriterFenceScopeSHA256(scope)
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(report)
	if err != nil {
		return nil, err
	}
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest{Scope: proto.CloneOf(scope),
		Action: &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_PrivatePromotionRecovery{
			PrivatePromotionRecovery: raw,
		}}
	if _, _, err := DecodePostgresReplicationInterruptedPromotionRequest(wire, postgresReplicationBridgeRetirementActor(scope)); err != nil {
		return nil, err
	}
	return wire, nil
}

func DecodePostgresReplicationInterruptedPromotionRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementScope, PostgresReplicationInterruptedPromotionReport, error) {
	var zero PostgresReplicationBridgeRetirementScope
	var report PostgresReplicationInterruptedPromotionReport
	if RejectUnknown(wire) != nil {
		return zero, report, invalidBackingChangeDelivery()
	}
	scope, err := openPostgresReplicationBridgeRetirementScope(wire.GetScope(), actor)
	if err != nil || scope.WriterFenceRecovery == nil || scope.WriterFenceRecovery.VerifyFinalData == nil {
		return zero, report, invalidBackingChangeDelivery()
	}
	verify := scope.WriterFenceRecovery.VerifyFinalData
	before := verify.BeforeEnable
	if before == nil || before.Promotion == nil || before.Promotion.Shutdown != nil ||
		decodeBoundedPostgresCanonical(wire.GetPrivatePromotionRecovery(), &report,
			maximumPostgresReplicationWriterFenceObservationPayload) != nil {
		return zero, PostgresReplicationInterruptedPromotionReport{}, invalidBackingChangeDelivery()
	}
	digest, err := postgresReplicationWriterFenceScopeSHA256(wire.GetScope())
	if err != nil || report.ScopeSHA256 != digest || !validInterruptedPromotionReport(scope, verify, before, report) {
		return zero, PostgresReplicationInterruptedPromotionReport{}, invalidBackingChangeDelivery()
	}
	return scope, report, nil
}

func validInterruptedPromotionReport(scope PostgresReplicationBridgeRetirementScope,
	verify *PostgresReplicationVerifyFinalDataRecoveryScope, before *PostgresReplicationBeforeEnableScope,
	report PostgresReplicationInterruptedPromotionReport,
) bool {
	promotion := before.Promotion
	if preflight := report.Preflight; preflight != nil {
		if promotion.Grant != nil || report.Grant != nil || report.Observation != nil ||
			preflight.Intent != promotion.Intent ||
			preflight.Validate() != nil ||
			preflight.ObservedAt.Before(scope.Forward.Deadline) ||
			preflight.ObservedAt.Before(promotion.EnableRecordedAt) {
			return false
		}
		replay := backingchange.PostgresReplicationPrePromotionObservation{Replay: preflight.Replay}
		return continuesPromotionReplay(scope, verify, before, replay) &&
			(promotion.Readback == nil || replay.ContinuesReplay(promotion.Readback.Replay))
	}
	grant, observed := report.Grant, report.Observation
	return grant != nil && observed != nil && validInterruptedPromotionGrant(*grant, promotion) &&
		(grant.Replay && promotion.Grant != nil && *grant == *promotion.Grant || !grant.Replay && promotion.Grant == nil) &&
		!observed.ObservedAt.Before(scope.Forward.Deadline) && observed.Validate(*grant) == nil
}

func encodeInterruptedPromotionReply(request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	result PostgresReplicationBridgeRetirementResult,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{Accepted: proto.CloneOf(request),
		Revision: result.Revision, Evidence: managedEndpointWireReference(result.Evidence)}
	if result.PrivatePromotionGrant != nil {
		raw, err := json.Marshal(result.PrivatePromotionGrant)
		if err != nil {
			return nil, err
		}
		wire.PrivatePromotionRecoveryGrant = raw
	}
	opened, err := openInterruptedPromotionReply(wire, postgresReplicationBridgeRetirementActor(request.GetScope()))
	if err != nil {
		return nil, err
	}
	if opened.PrivatePromotionGrant != nil && result.PrivatePromotionGrant != nil &&
		*opened.PrivatePromotionGrant == *result.PrivatePromotionGrant {
		opened.PrivatePromotionGrant = result.PrivatePromotionGrant
	}
	if opened.PrivatePromotionObserved != nil && result.PrivatePromotionObserved != nil &&
		*opened.PrivatePromotionObserved == *result.PrivatePromotionObserved {
		opened.PrivatePromotionObserved = result.PrivatePromotionObserved
	}
	if opened != result {
		return nil, invalidBackingChangeDelivery()
	}
	return wire, nil
}

func openInterruptedPromotionReply(wire *agentpb.BackingChangePostgresReplicationBridgeRetirementReply,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementResult, error) {
	var zero PostgresReplicationBridgeRetirementResult
	scope, report, err := DecodePostgresReplicationInterruptedPromotionRequest(wire.GetAccepted(), actor)
	if err != nil {
		return zero, err
	}
	promotion := scope.WriterFenceRecovery.VerifyFinalData.BeforeEnable.Promotion
	revision, evidence, raw := wire.GetRevision(), managedEndpointInput(
		wire.GetEvidence(),
	), wire.GetPrivatePromotionRecoveryGrant()
	if !validSeedRecoveryEvidence(evidence, scope.Forward.Input) || evidence == promotion.EnableEvidence ||
		!proto.Equal(wire, &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{Accepted: wire.GetAccepted(),
			Revision: revision, Evidence: managedEndpointWireReference(evidence), PrivatePromotionRecoveryGrant: raw}) {
		return zero, invalidBackingChangeDelivery()
	}
	result := PostgresReplicationBridgeRetirementResult{Revision: revision, Evidence: evidence}
	if observed := report.Observation; observed != nil {
		proof, err := observed.Reference()
		if err != nil || len(raw) != 0 || revision <= observed.GrantRevision || evidence != proof {
			return zero, invalidBackingChangeDelivery()
		}
		result.PrivatePromotionObserved = observed
		return result, nil
	}
	var grant backingchange.PostgresReplicationPrivatePromotionGrant
	if decodeBoundedPostgresCanonical(raw, &grant, maximumPostgresReplicationWriterFenceObservationPayload) != nil ||
		grant.Revision != revision || grant.Preflight != *report.Preflight || !validInterruptedPromotionGrant(grant, promotion) {
		return zero, invalidBackingChangeDelivery()
	}
	result.PrivatePromotionGrant = &grant
	return result, nil
}
