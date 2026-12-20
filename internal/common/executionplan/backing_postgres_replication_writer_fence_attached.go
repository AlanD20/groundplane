package executionplan

import (
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type PostgresReplicationWriterFenceAttachedScope struct {
	Observation backingchange.PostgresReplicationWriterFenceRecoveryObservation `json:"observation"`
	Revision    int64                                                           `json:"revision"`
	Evidence    workexecution.Input                                             `json:"evidence"`
}

type postgresReplicationWriterFenceAttachedAction string

const (
	admitAttachedPostgresWriterFence    postgresReplicationWriterFenceAttachedAction = "admit_attached"
	recordAttachedPostgresWriterFence   postgresReplicationWriterFenceAttachedAction = "record_isolated"
	admitPostgresWriterDisconnectRetry  postgresReplicationWriterFenceAttachedAction = "admit_disconnect_retry"
	recordPostgresWriterDisconnectRetry postgresReplicationWriterFenceAttachedAction = "record_disconnect_retry"
)

type postgresReplicationWriterFenceAttachedReport struct {
	Action      postgresReplicationWriterFenceAttachedAction                     `json:"attached_action"`
	ScopeSHA256 string                                                           `json:"scope_sha256"`
	Grant       *backingchange.PostgresReplicationWriterFenceGrant               `json:"grant,omitempty"`
	RetryGrant  *backingchange.PostgresReplicationWriterDisconnectRetryGrant     `json:"retry_grant,omitempty"`
	Observation *backingchange.PostgresReplicationWriterFenceRecoveryObservation `json:"observation,omitempty"`
}

func validAttachedPostgresWriterFenceScope(scope PostgresReplicationBridgeRetirementScope) bool {
	history := scope.WriterFenceRecovery
	attached := history.Attached
	if attached == nil {
		return true
	}
	return history.Grant == (backingchange.PostgresReplicationWriterFenceGrant{}) &&
		history.Cutoff == nil && history.DrainRecovery == nil && history.VerifyFinalData == nil && history.DisconnectRetry == nil &&
		attached.Revision > history.Intent.FenceRevision && validSeedRecoveryEvidence(attached.Evidence, scope.Forward.Input) &&
		attached.Evidence != history.FenceEvidence && attached.Evidence != history.SlotEvidence &&
		attached.Observation.State == backingchange.PostgresReplicationWriterAttached &&
		attached.Observation.Validate(
			scope.Forward,
			history.Verified,
			history.Intent,
			history.Grant,
			history.Isolation,
			history.IsolationRevision,
			history.DrainGrant,
			history.Drain,
			history.DrainRevision,
		) == nil
}

func IsPostgresReplicationWriterFenceAttachedAdmissionRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) bool {
	report, err := readAttachedPostgresWriterFenceReport(wire)
	return err == nil && report.Action == admitAttachedPostgresWriterFence
}

func IsPostgresReplicationWriterFenceAttachedResultRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) bool {
	report, err := readAttachedPostgresWriterFenceReport(wire)
	return err == nil && report.Action == recordAttachedPostgresWriterFence
}

func isAttachedPostgresWriterFenceRequest(wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest) bool {
	report, err := readAttachedPostgresWriterFenceReport(wire)
	return err == nil &&
		(report.Action == admitAttachedPostgresWriterFence || report.Action == recordAttachedPostgresWriterFence)
}

func EncodePostgresReplicationWriterFenceAttachedAdmissionRequest(
	scope *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
) (
	*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, error,
) {
	return encodeAttachedPostgresWriterFenceReport(scope, postgresReplicationWriterFenceAttachedReport{
		Action: admitAttachedPostgresWriterFence,
	})
}

func DecodePostgresReplicationWriterFenceAttachedAdmissionRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementScope, string, error) {
	scope, report, err := decodeAttachedPostgresWriterFenceRequest(wire, actor)
	if err != nil || report.Action != admitAttachedPostgresWriterFence {
		return PostgresReplicationBridgeRetirementScope{}, "", invalidBackingChangeDelivery()
	}
	return scope, report.ScopeSHA256, nil
}

func EncodePostgresReplicationWriterFenceAttachedResultRequest(
	scope *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	grant backingchange.PostgresReplicationWriterFenceGrant,
	observation backingchange.PostgresReplicationWriterFenceRecoveryObservation,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, error) {
	return encodeAttachedPostgresWriterFenceReport(scope, postgresReplicationWriterFenceAttachedReport{
		Action: recordAttachedPostgresWriterFence, Grant: &grant, Observation: &observation,
	})
}

func DecodePostgresReplicationWriterFenceAttachedResultRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementScope, backingchange.PostgresReplicationWriterFenceGrant,
	backingchange.PostgresReplicationWriterFenceRecoveryObservation, string, error,
) {
	scope, report, err := decodeAttachedPostgresWriterFenceRequest(wire, actor)
	if err != nil || report.Action != recordAttachedPostgresWriterFence {
		return PostgresReplicationBridgeRetirementScope{}, backingchange.PostgresReplicationWriterFenceGrant{},
			backingchange.PostgresReplicationWriterFenceRecoveryObservation{}, "", invalidBackingChangeDelivery()
	}
	return scope, *report.Grant, *report.Observation, report.ScopeSHA256, nil
}

func encodeAttachedPostgresWriterFenceReport(scope *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	report postgresReplicationWriterFenceAttachedReport,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, error) {
	wire, err := encodePostgresWriterFenceRecoveryReport(scope, report)
	if err != nil {
		return nil, err
	}
	if _, _, err := decodeAttachedPostgresWriterFenceRequest(wire, postgresReplicationBridgeRetirementActor(scope)); err != nil {
		return nil, err
	}
	return wire, nil
}

func encodePostgresWriterFenceRecoveryReport(scope *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	report postgresReplicationWriterFenceAttachedReport,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, error) {
	digest, err := postgresReplicationWriterFenceScopeSHA256(scope)
	if err != nil {
		return nil, err
	}
	report.ScopeSHA256 = digest
	raw, err := json.Marshal(report)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest{Scope: proto.CloneOf(scope),
		Action: &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_WriterFenceRecoveryObserved{
			WriterFenceRecoveryObserved: raw,
		}}, nil
}

func readAttachedPostgresWriterFenceReport(wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest) (
	postgresReplicationWriterFenceAttachedReport, error,
) {
	var report postgresReplicationWriterFenceAttachedReport
	err := decodeBoundedPostgresCanonical(
		wire.GetWriterFenceRecoveryObserved(),
		&report,
		maximumPostgresReplicationWriterFenceObservationPayload,
	)
	return report, err
}

func decodeAttachedPostgresWriterFenceRequest(wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementScope, postgresReplicationWriterFenceAttachedReport, error) {
	var zero PostgresReplicationBridgeRetirementScope
	var noReport postgresReplicationWriterFenceAttachedReport
	if RejectUnknown(wire) != nil {
		return zero, noReport, invalidBackingChangeDelivery()
	}
	report, err := readAttachedPostgresWriterFenceReport(wire)
	if err != nil {
		return zero, noReport, invalidBackingChangeDelivery()
	}
	scope, err := openPostgresReplicationBridgeRetirementScope(wire.GetScope(), actor)
	digest, digestErr := postgresReplicationWriterFenceScopeSHA256(wire.GetScope())
	if err != nil || digestErr != nil || digest != report.ScopeSHA256 || report.RetryGrant != nil ||
		scope.WriterFenceRecovery == nil || scope.WriterFenceRecovery.Attached == nil {
		return zero, noReport, invalidBackingChangeDelivery()
	}
	switch report.Action {
	case admitAttachedPostgresWriterFence:
		if report.Grant == nil && report.Observation == nil {
			return scope, report, nil
		}
	case recordAttachedPostgresWriterFence:
		if report.Grant != nil && report.Observation != nil &&
			validAttachedPostgresWriterFenceResult(scope, *report.Grant, *report.Observation, report.ScopeSHA256) {
			return scope, report, nil
		}
	}
	return zero, noReport, invalidBackingChangeDelivery()
}

func validAttachedPostgresWriterFenceGrant(scope PostgresReplicationBridgeRetirementScope,
	grant backingchange.PostgresReplicationWriterFenceGrant, digest string,
) bool {
	history := scope.WriterFenceRecovery
	attached, recovery := history.Attached, grant.Recovery
	return grant.ValidRecovery(scope.Forward) && grant.Preflight.Intent == history.Intent &&
		grant.Preflight.ObservedAt.Equal(attached.Observation.ObservedAt) && recovery.Actor == scope.Replacement &&
		recovery.ObservationRevision == attached.Revision && recovery.ObservationEvidence == attached.Evidence &&
		recovery.ScopeSHA256 == digest
}

func validAttachedPostgresWriterFenceResult(
	scope PostgresReplicationBridgeRetirementScope,
	grant backingchange.PostgresReplicationWriterFenceGrant,
	observed backingchange.PostgresReplicationWriterFenceRecoveryObservation,
	digest string,
) bool {
	history := scope.WriterFenceRecovery
	floor, floorErr := postgres16protocol.ParseWALLSN(history.Attached.Observation.Source.FlushLSN)
	actual, actualErr := postgres16protocol.ParseWALLSN(observed.Source.FlushLSN)
	return !grant.Replay && validAttachedPostgresWriterFenceGrant(scope, grant, digest) &&
		observed.State == backingchange.PostgresReplicationWriterIsolated &&
		floorErr == nil && actualErr == nil && actual >= floor &&
		!observed.ObservedAt.Before(grant.AdmittedAt) && observed.ObservedAt.Before(grant.ExpiresAt) &&
		observed.Validate(
			scope.Forward,
			history.Verified,
			history.Intent,
			grant,
			history.Isolation,
			history.IsolationRevision,
			history.DrainGrant,
			history.Drain,
			history.DrainRevision,
		) == nil
}

func encodeAttachedPostgresWriterFenceReply(request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	result PostgresReplicationBridgeRetirementResult,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{
		Accepted: proto.CloneOf(
			request,
		), Revision: result.Revision, Evidence: managedEndpointWireReference(result.Evidence),
	}
	if result.WriterFenceRecoveryAttachedGrant != nil {
		raw, err := json.Marshal(result.WriterFenceRecoveryAttachedGrant)
		if err != nil {
			return nil, err
		}
		wire.WriterRecoveryDrainGrant = raw
	}
	opened, err := openAttachedPostgresWriterFenceReply(
		wire,
		postgresReplicationBridgeRetirementActor(request.GetScope()),
	)
	if err != nil ||
		!equalNullablePostgresSourceUndoProof(
			opened.WriterFenceRecoveryAttachedGrant,
			result.WriterFenceRecoveryAttachedGrant,
		) {
		return nil, invalidBackingChangeDelivery()
	}
	if opened.WriterFenceRecoveryObservation != nil && result.WriterFenceRecoveryObservation != nil &&
		opened.WriterFenceRecoveryObservation.Equal(*result.WriterFenceRecoveryObservation) {
		opened.WriterFenceRecoveryObservation = result.WriterFenceRecoveryObservation
	}
	opened.WriterFenceRecoveryAttachedGrant = result.WriterFenceRecoveryAttachedGrant
	if opened != result {
		return nil, invalidBackingChangeDelivery()
	}
	return wire, nil
}

func openAttachedPostgresWriterFenceReply(wire *agentpb.BackingChangePostgresReplicationBridgeRetirementReply,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementResult, error) {
	var zero PostgresReplicationBridgeRetirementResult
	scope, report, err := decodeAttachedPostgresWriterFenceRequest(wire.GetAccepted(), actor)
	if err != nil {
		return zero, err
	}
	evidence, revision, raw := managedEndpointInput(
		wire.GetEvidence(),
	), wire.GetRevision(), wire.GetWriterRecoveryDrainGrant()
	if !proto.Equal(wire, &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{
		Accepted: wire.GetAccepted(), Revision: revision, Evidence: managedEndpointWireReference(evidence),
		WriterRecoveryDrainGrant: raw,
	}) {
		return zero, invalidBackingChangeDelivery()
	}
	result := PostgresReplicationBridgeRetirementResult{Revision: revision, Evidence: evidence}
	if report.Action == admitAttachedPostgresWriterFence {
		var grant backingchange.PostgresReplicationWriterFenceGrant
		if evidence != (workexecution.Input{}) ||
			decodeBoundedPostgresCanonical(
				raw,
				&grant,
				maximumPostgresReplicationWriterFenceObservationPayload,
			) != nil ||
			revision != grant.Revision ||
			!validAttachedPostgresWriterFenceGrant(scope, grant, report.ScopeSHA256) {
			return zero, invalidBackingChangeDelivery()
		}
		result.WriterFenceRecoveryAttachedGrant = &grant
		return result, nil
	}
	history := scope.WriterFenceRecovery
	if len(raw) != 0 || !validSeedRecoveryEvidence(evidence, scope.Forward.Input) ||
		evidence == history.FenceEvidence || evidence == history.Attached.Evidence || evidence == history.SlotEvidence ||
		revision <= report.Grant.Revision {
		return zero, invalidBackingChangeDelivery()
	}
	result.WriterFenceRecoveryObservation = report.Observation
	return result, nil
}
