package executionplan

import (
	"encoding/json"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type PostgresReplicationWriterDisconnectRetryScope struct {
	Observation              backingchange.PostgresReplicationWriterFenceRecoveryObservation `json:"observation"`
	Revision                 int64                                                           `json:"revision"`
	Evidence                 workexecution.Input                                             `json:"evidence"`
	RestartExclusion         *backingchange.PostgresReplicationWriterRestartExclusion        `json:"restart_exclusion,omitempty"`
	RestartExclusionRevision int64                                                           `json:"restart_exclusion_revision,omitempty"`
	RestartExclusionEvidence workexecution.Input                                             `json:"restart_exclusion_evidence,omitzero"`
}

func validPostgresWriterDisconnectRetryScope(scope PostgresReplicationBridgeRetirementScope) bool {
	history := scope.WriterFenceRecovery
	retry, prior := history.DisconnectRetry, history.Grant
	if retry == nil {
		return true
	}
	observed := retry.Observation
	if history.Attached != nil || history.Cutoff != nil || history.DrainRecovery != nil ||
		history.VerifyFinalData != nil ||
		history.IsolationRevision != 0 ||
		history.Isolation != (backingchange.PostgresReplicationWriterFenceObservation{}) ||
		history.DrainGrant != nil ||
		history.DrainRevision != 0 ||
		!prior.Replay ||
		prior.Revision == 0 ||
		retry.Revision <= prior.Revision ||
		!validSeedRecoveryEvidence(retry.Evidence, scope.Forward.Input) ||
		retry.Evidence == history.FenceEvidence ||
		retry.Evidence == history.GrantEvidence ||
		retry.Evidence == history.SlotEvidence ||
		observed.DisconnectRetryRevision != 0 ||
		observed.ObservedAt.Before(prior.ExpiresAt) ||
		observed.Validate(
			scope.Forward,
			history.Verified,
			history.FenceIntent(),
			prior,
			history.Isolation,
			history.IsolationRevision,
			history.DrainGrant,
			history.Drain,
			history.DrainRevision,
		) != nil {
		return false
	}
	hasNoRestart := prior.Preflight.Intent.Original.Target.RestartPolicy == (backingchange.RestartPolicy{Name: "no"})
	if hasNoRestart && observed.State != backingchange.PostgresReplicationWriterAttached ||
		!hasNoRestart && observed.State != backingchange.PostgresReplicationWriterRestartDisabled {
		return false
	}
	if hasNoRestart {
		return retry.RestartExclusion == nil && retry.RestartExclusionRevision == 0 &&
			retry.RestartExclusionEvidence == (workexecution.Input{})
	}
	if retry.RestartExclusion == nil {
		return false
	}
	proof, err := retry.RestartExclusion.Reference(prior)
	return err == nil && proof == retry.RestartExclusionEvidence &&
		proof != retry.Evidence && proof != history.FenceEvidence && proof != history.GrantEvidence &&
		retry.RestartExclusionRevision > prior.Revision && retry.RestartExclusionRevision < retry.Revision &&
		!observed.ObservedAt.Before(retry.RestartExclusion.ObservedAt)
}

func IsPostgresReplicationWriterDisconnectRetryAdmissionRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) bool {
	report, err := readAttachedPostgresWriterFenceReport(wire)
	return err == nil && report.Action == admitPostgresWriterDisconnectRetry
}

func IsPostgresReplicationWriterDisconnectRetryResultRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) bool {
	report, err := readAttachedPostgresWriterFenceReport(wire)
	return err == nil && report.Action == recordPostgresWriterDisconnectRetry
}

func isPostgresWriterDisconnectRetryRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) bool {
	report, err := readAttachedPostgresWriterFenceReport(wire)
	return err == nil &&
		(report.Action == admitPostgresWriterDisconnectRetry || report.Action == recordPostgresWriterDisconnectRetry)
}

func EncodePostgresReplicationWriterDisconnectRetryAdmissionRequest(
	scope *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
) (
	*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, error,
) {
	return encodePostgresWriterDisconnectRetryReport(scope, postgresReplicationWriterFenceAttachedReport{
		Action: admitPostgresWriterDisconnectRetry,
	})
}

func DecodePostgresReplicationWriterDisconnectRetryAdmissionRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementScope, string, error) {
	scope, report, err := decodePostgresWriterDisconnectRetryRequest(wire, actor)
	if err != nil || report.Action != admitPostgresWriterDisconnectRetry {
		return PostgresReplicationBridgeRetirementScope{}, "", invalidBackingChangeDelivery()
	}
	return scope, report.ScopeSHA256, nil
}

func EncodePostgresReplicationWriterDisconnectRetryResultRequest(
	scope *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	grant backingchange.PostgresReplicationWriterDisconnectRetryGrant,
	observation backingchange.PostgresReplicationWriterFenceRecoveryObservation,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, error) {
	return encodePostgresWriterDisconnectRetryReport(scope, postgresReplicationWriterFenceAttachedReport{
		Action: recordPostgresWriterDisconnectRetry, RetryGrant: &grant, Observation: &observation,
	})
}

func DecodePostgresReplicationWriterDisconnectRetryResultRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementScope, backingchange.PostgresReplicationWriterDisconnectRetryGrant,
	backingchange.PostgresReplicationWriterFenceRecoveryObservation, string, error,
) {
	scope, report, err := decodePostgresWriterDisconnectRetryRequest(wire, actor)
	if err != nil || report.Action != recordPostgresWriterDisconnectRetry {
		return PostgresReplicationBridgeRetirementScope{}, backingchange.PostgresReplicationWriterDisconnectRetryGrant{},
			backingchange.PostgresReplicationWriterFenceRecoveryObservation{}, "", invalidBackingChangeDelivery()
	}
	return scope, *report.RetryGrant, *report.Observation, report.ScopeSHA256, nil
}

func encodePostgresWriterDisconnectRetryReport(scope *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	report postgresReplicationWriterFenceAttachedReport,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest, error) {
	wire, err := encodePostgresWriterFenceRecoveryReport(scope, report)
	if err != nil {
		return nil, err
	}
	if _, _, err := decodePostgresWriterDisconnectRetryRequest(wire, postgresReplicationBridgeRetirementActor(scope)); err != nil {
		return nil, err
	}
	return wire, nil
}

func decodePostgresWriterDisconnectRetryRequest(wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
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
	if err != nil || digestErr != nil || digest != report.ScopeSHA256 || report.Grant != nil ||
		scope.WriterFenceRecovery == nil || scope.WriterFenceRecovery.DisconnectRetry == nil {
		return zero, noReport, invalidBackingChangeDelivery()
	}
	switch report.Action {
	case admitPostgresWriterDisconnectRetry:
		if report.RetryGrant == nil && report.Observation == nil {
			return scope, report, nil
		}
	case recordPostgresWriterDisconnectRetry:
		if report.RetryGrant != nil && report.Observation != nil &&
			validPostgresWriterDisconnectRetryResult(scope, *report.RetryGrant, *report.Observation, digest) {
			return scope, report, nil
		}
	}
	return zero, noReport, invalidBackingChangeDelivery()
}

func validPostgresWriterDisconnectRetryGrant(scope PostgresReplicationBridgeRetirementScope,
	grant backingchange.PostgresReplicationWriterDisconnectRetryGrant, digest string,
) bool {
	history := scope.WriterFenceRecovery
	retry, recovery := history.DisconnectRetry, grant.Recovery
	var restart backingchange.PostgresReplicationWriterRestartExclusion
	if retry.RestartExclusion != nil {
		restart = *retry.RestartExclusion
	}
	return grant.Valid(scope.Forward) && grant.OriginalGrant == history.Grant &&
		grant.RestartExclusion == restart && grant.RestartExclusionRevision == retry.RestartExclusionRevision &&
		grant.RestartExclusionEvidence == retry.RestartExclusionEvidence &&
		!grant.AdmittedAt.Before(retry.Observation.ObservedAt) && recovery.Actor == scope.Replacement &&
		recovery.ObservationRevision == retry.Revision && recovery.ObservationEvidence == retry.Evidence &&
		recovery.ScopeSHA256 == digest
}

func validPostgresWriterDisconnectRetryResult(scope PostgresReplicationBridgeRetirementScope,
	grant backingchange.PostgresReplicationWriterDisconnectRetryGrant,
	observed backingchange.PostgresReplicationWriterFenceRecoveryObservation, digest string,
) bool {
	history := scope.WriterFenceRecovery
	floor, floorErr := postgres16protocol.ParseWALLSN(history.DisconnectRetry.Observation.Source.FlushLSN)
	actual, actualErr := postgres16protocol.ParseWALLSN(observed.Source.FlushLSN)
	return !grant.Replay && validPostgresWriterDisconnectRetryGrant(scope, grant, digest) &&
		observed.State == backingchange.PostgresReplicationWriterIsolated && observed.DisconnectRetryRevision == grant.Revision &&
		floorErr == nil && actualErr == nil && actual >= floor &&
		!observed.ObservedAt.Before(grant.AdmittedAt) && observed.ObservedAt.Before(grant.ExpiresAt) &&
		observed.Validate(
			scope.Forward,
			history.Verified,
			history.FenceIntent(),
			history.Grant,
			history.Isolation,
			history.IsolationRevision,
			history.DrainGrant,
			history.Drain,
			history.DrainRevision,
		) == nil
}

func encodePostgresWriterDisconnectRetryReply(request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	result PostgresReplicationBridgeRetirementResult,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{
		Accepted: proto.CloneOf(
			request,
		), Revision: result.Revision, Evidence: managedEndpointWireReference(result.Evidence),
	}
	if result.WriterFenceRecoveryDisconnectRetryGrant != nil {
		raw, err := json.Marshal(result.WriterFenceRecoveryDisconnectRetryGrant)
		if err != nil {
			return nil, err
		}
		wire.WriterRecoveryDrainGrant = raw
	}
	opened, err := openPostgresWriterDisconnectRetryReply(
		wire,
		postgresReplicationBridgeRetirementActor(request.GetScope()),
	)
	if err != nil ||
		!equalNullablePostgresSourceUndoProof(
			opened.WriterFenceRecoveryDisconnectRetryGrant,
			result.WriterFenceRecoveryDisconnectRetryGrant,
		) {
		return nil, invalidBackingChangeDelivery()
	}
	if opened.WriterFenceRecoveryObservation != nil && result.WriterFenceRecoveryObservation != nil &&
		opened.WriterFenceRecoveryObservation.Equal(*result.WriterFenceRecoveryObservation) {
		opened.WriterFenceRecoveryObservation = result.WriterFenceRecoveryObservation
	}
	opened.WriterFenceRecoveryDisconnectRetryGrant = result.WriterFenceRecoveryDisconnectRetryGrant
	if opened != result {
		return nil, invalidBackingChangeDelivery()
	}
	return wire, nil
}

func openPostgresWriterDisconnectRetryReply(wire *agentpb.BackingChangePostgresReplicationBridgeRetirementReply,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementResult, error) {
	var zero PostgresReplicationBridgeRetirementResult
	scope, report, err := decodePostgresWriterDisconnectRetryRequest(wire.GetAccepted(), actor)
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
	if report.Action == admitPostgresWriterDisconnectRetry {
		var grant backingchange.PostgresReplicationWriterDisconnectRetryGrant
		if evidence != (workexecution.Input{}) ||
			decodeBoundedPostgresCanonical(
				raw,
				&grant,
				maximumPostgresReplicationWriterFenceObservationPayload,
			) != nil ||
			revision != grant.Revision || !validPostgresWriterDisconnectRetryGrant(scope, grant, report.ScopeSHA256) {
			return zero, invalidBackingChangeDelivery()
		}
		result.WriterFenceRecoveryDisconnectRetryGrant = &grant
		return result, nil
	}
	history, retry := scope.WriterFenceRecovery, scope.WriterFenceRecovery.DisconnectRetry
	if len(raw) != 0 || !validSeedRecoveryEvidence(evidence, scope.Forward.Input) ||
		evidence == history.FenceEvidence || evidence == history.GrantEvidence || evidence == history.SlotEvidence ||
		evidence == retry.Evidence || evidence == retry.RestartExclusionEvidence || revision <= report.RetryGrant.Revision {
		return zero, invalidBackingChangeDelivery()
	}
	result.WriterFenceRecoveryObservation = report.Observation
	return result, nil
}
