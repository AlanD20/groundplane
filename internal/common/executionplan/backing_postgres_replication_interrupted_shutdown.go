package executionplan

import (
	"encoding/json"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type PostgresReplicationInterruptedShutdownScope struct {
	Promotion           backingchange.PostgresReplicationPrivatePromotionObservation `json:"promotion"`
	PromotionRevision   int64                                                        `json:"promotion_revision"`
	PromotionEvidence   workexecution.Input                                          `json:"promotion_evidence"`
	PromotionRecordedAt time.Time                                                    `json:"promotion_recorded_at"`
	Grant               *backingchange.PostgresReplicationPrivateShutdownGrant       `json:"grant,omitempty"`
	Storage             *PostgresReplicationInterruptedStorageScope                  `json:"storage,omitempty"`
}

type PostgresReplicationInterruptedShutdownReport struct {
	Admit       bool                                                         `json:"admit,omitempty"`
	Grant       *backingchange.PostgresReplicationPrivateShutdownGrant       `json:"grant,omitempty"`
	Observation *backingchange.PostgresReplicationPrivateShutdownObservation `json:"observation,omitempty"`
	ScopeSHA256 string                                                       `json:"scope_sha256"`
}

func validInterruptedShutdownScope(scope PostgresReplicationBridgeRetirementScope,
	promotion *PostgresReplicationInterruptedPromotionScope,
) bool {
	shutdown := promotion.Shutdown
	if shutdown == nil {
		return true
	}
	grant := promotion.Grant
	if grant == nil || shutdown.PromotionRevision <= grant.Revision || shutdown.Promotion.Validate(*grant) != nil ||
		!validBridgeRetirementInstant(
			shutdown.PromotionRecordedAt,
		) || shutdown.PromotionRecordedAt.Before(shutdown.Promotion.ObservedAt) {
		return false
	}
	proof, err := shutdown.Promotion.Reference()
	return err == nil && proof == shutdown.PromotionEvidence &&
		(shutdown.Grant == nil || shutdown.Grant.Replay && validInterruptedShutdownGrant(*shutdown.Grant, shutdown)) &&
		validInterruptedStorageScope(scope, shutdown)
}

func validInterruptedShutdownGrant(grant backingchange.PostgresReplicationPrivateShutdownGrant,
	shutdown *PostgresReplicationInterruptedShutdownScope,
) bool {
	return grant.Validate() == nil && grant.PromotionRevision == shutdown.PromotionRevision &&
		grant.Promotion == shutdown.Promotion && !grant.AdmittedAt.Before(shutdown.PromotionRecordedAt)
}

func IsPostgresReplicationInterruptedShutdownRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) bool {
	_, ok := wire.GetAction().(*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_PrivateShutdownRecovery)
	return ok
}

func EncodePostgresReplicationInterruptedShutdownRequest(
	scope *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	report PostgresReplicationInterruptedShutdownReport,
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
		Action: &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_PrivateShutdownRecovery{
			PrivateShutdownRecovery: raw,
		}}
	if _, _, err := DecodePostgresReplicationInterruptedShutdownRequest(wire, postgresReplicationBridgeRetirementActor(scope)); err != nil {
		return nil, err
	}
	return wire, nil
}

func DecodePostgresReplicationInterruptedShutdownRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementScope, PostgresReplicationInterruptedShutdownReport, error) {
	var zero PostgresReplicationBridgeRetirementScope
	var report PostgresReplicationInterruptedShutdownReport
	if RejectUnknown(wire) != nil {
		return zero, report, invalidBackingChangeDelivery()
	}
	scope, err := openPostgresReplicationBridgeRetirementScope(wire.GetScope(), actor)
	if err != nil || scope.WriterFenceRecovery == nil || scope.WriterFenceRecovery.VerifyFinalData == nil {
		return zero, report, invalidBackingChangeDelivery()
	}
	before := scope.WriterFenceRecovery.VerifyFinalData.BeforeEnable
	if before == nil || before.Promotion == nil || before.Promotion.Shutdown == nil ||
		before.Promotion.Shutdown.Storage != nil ||
		decodeBoundedPostgresCanonical(
			wire.GetPrivateShutdownRecovery(),
			&report,
			maximumPostgresReplicationWriterFenceObservationPayload,
		) != nil {
		return zero, PostgresReplicationInterruptedShutdownReport{}, invalidBackingChangeDelivery()
	}
	digest, err := postgresReplicationWriterFenceScopeSHA256(wire.GetScope())
	if err != nil || report.ScopeSHA256 != digest ||
		!validInterruptedShutdownReport(scope, before.Promotion.Shutdown, report) {
		return zero, PostgresReplicationInterruptedShutdownReport{}, invalidBackingChangeDelivery()
	}
	return scope, report, nil
}

func validInterruptedShutdownReport(scope PostgresReplicationBridgeRetirementScope,
	shutdown *PostgresReplicationInterruptedShutdownScope, report PostgresReplicationInterruptedShutdownReport,
) bool {
	if report.Admit {
		return shutdown.Grant == nil && report.Grant == nil && report.Observation == nil
	}
	grant, observed := report.Grant, report.Observation
	return grant != nil && observed != nil && validInterruptedShutdownGrant(*grant, shutdown) &&
		(grant.Replay && shutdown.Grant != nil && *grant == *shutdown.Grant || !grant.Replay && shutdown.Grant == nil) &&
		!observed.ObservedAt.Before(scope.Forward.Deadline) && observed.Validate(*grant) == nil
}

func encodeInterruptedShutdownReply(request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	result PostgresReplicationBridgeRetirementResult,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{Accepted: proto.CloneOf(request),
		Revision: result.Revision, Evidence: managedEndpointWireReference(result.Evidence)}
	if result.PrivateShutdownGrant != nil {
		raw, err := json.Marshal(result.PrivateShutdownGrant)
		if err != nil {
			return nil, err
		}
		wire.PrivateShutdownRecoveryGrant = raw
	}
	opened, err := openInterruptedShutdownReply(wire, postgresReplicationBridgeRetirementActor(request.GetScope()))
	if err != nil {
		return nil, err
	}
	if opened.PrivateShutdownGrant != nil && result.PrivateShutdownGrant != nil &&
		*opened.PrivateShutdownGrant == *result.PrivateShutdownGrant {
		opened.PrivateShutdownGrant = result.PrivateShutdownGrant
	}
	if opened.PrivateShutdownObserved != nil && result.PrivateShutdownObserved != nil &&
		*opened.PrivateShutdownObserved == *result.PrivateShutdownObserved {
		opened.PrivateShutdownObserved = result.PrivateShutdownObserved
	}
	if opened != result {
		return nil, invalidBackingChangeDelivery()
	}
	return wire, nil
}

func openInterruptedShutdownReply(wire *agentpb.BackingChangePostgresReplicationBridgeRetirementReply,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementResult, error) {
	var zero PostgresReplicationBridgeRetirementResult
	scope, report, err := DecodePostgresReplicationInterruptedShutdownRequest(wire.GetAccepted(), actor)
	if err != nil {
		return zero, err
	}
	shutdown := scope.WriterFenceRecovery.VerifyFinalData.BeforeEnable.Promotion.Shutdown
	revision, evidence, raw := wire.GetRevision(), managedEndpointInput(
		wire.GetEvidence(),
	), wire.GetPrivateShutdownRecoveryGrant()
	if !validSeedRecoveryEvidence(evidence, scope.Forward.Input) || evidence == shutdown.PromotionEvidence ||
		!proto.Equal(wire, &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{Accepted: wire.GetAccepted(),
			Revision: revision, Evidence: managedEndpointWireReference(evidence), PrivateShutdownRecoveryGrant: raw}) {
		return zero, invalidBackingChangeDelivery()
	}
	result := PostgresReplicationBridgeRetirementResult{Revision: revision, Evidence: evidence}
	if observed := report.Observation; observed != nil {
		proof, err := observed.Reference(*report.Grant)
		if err != nil || len(raw) != 0 || revision <= observed.GrantRevision || evidence != proof {
			return zero, invalidBackingChangeDelivery()
		}
		result.PrivateShutdownObserved = observed
		return result, nil
	}
	var grant backingchange.PostgresReplicationPrivateShutdownGrant
	if decodeBoundedPostgresCanonical(raw, &grant, maximumPostgresReplicationWriterFenceObservationPayload) != nil ||
		grant.Revision != revision || !validInterruptedShutdownGrant(grant, shutdown) {
		return zero, invalidBackingChangeDelivery()
	}
	result.PrivateShutdownGrant = &grant
	return result, nil
}
