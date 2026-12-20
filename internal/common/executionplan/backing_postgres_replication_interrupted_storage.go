package executionplan

import (
	"encoding/json"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type PostgresReplicationInterruptedStorageScope struct {
	Shutdown           backingchange.PostgresReplicationPrivateShutdownObservation `json:"shutdown"`
	ShutdownRevision   int64                                                       `json:"shutdown_revision"`
	ShutdownEvidence   workexecution.Input                                         `json:"shutdown_evidence"`
	ShutdownRecordedAt time.Time                                                   `json:"shutdown_recorded_at"`
	Grant              *PostgresReplicationInterruptedStorageGrant                 `json:"grant,omitempty"`
	Create             *PostgresReplicationInterruptedCreateScope                  `json:"create,omitempty"`
}

// The historical transfer grant shares the shutdown proof already in scope.
type PostgresReplicationInterruptedStorageGrant struct {
	Revision   int64     `json:"revision"`
	AdmittedAt time.Time `json:"admitted_at"`
	ExpiresAt  time.Time `json:"expires_at"`
}

type PostgresReplicationInterruptedStorageReport struct {
	Admit       bool                                                         `json:"admit,omitempty"`
	Grant       *backingchange.PostgresReplicationStorageTransferGrant       `json:"grant,omitempty"`
	Observation *backingchange.PostgresReplicationStorageTransferObservation `json:"observation,omitempty"`
	ScopeSHA256 string                                                       `json:"scope_sha256"`
}

func (shutdown *PostgresReplicationInterruptedShutdownScope) RetainedStorageGrant() *backingchange.PostgresReplicationStorageTransferGrant {
	storage := shutdown.Storage
	if shutdown.Grant == nil || storage == nil || storage.Grant == nil {
		return nil
	}
	return &backingchange.PostgresReplicationStorageTransferGrant{
		ShutdownGrant: *shutdown.Grant, Shutdown: storage.Shutdown, ShutdownRevision: storage.ShutdownRevision,
		Revision: storage.Grant.Revision, AdmittedAt: storage.Grant.AdmittedAt, ExpiresAt: storage.Grant.ExpiresAt, Replay: true,
	}
}

func validInterruptedStorageScope(scope PostgresReplicationBridgeRetirementScope,
	shutdown *PostgresReplicationInterruptedShutdownScope,
) bool {
	storage := shutdown.Storage
	if storage == nil {
		return true
	}
	if shutdown.Grant == nil || storage.ShutdownRevision <= shutdown.Grant.Revision ||
		!validBridgeRetirementInstant(
			storage.ShutdownRecordedAt,
		) || storage.ShutdownRecordedAt.Before(storage.Shutdown.ObservedAt) {
		return false
	}
	proof, err := storage.Shutdown.Reference(*shutdown.Grant)
	grant := shutdown.RetainedStorageGrant()
	return err == nil && proof == storage.ShutdownEvidence &&
		(grant == nil || validInterruptedStorageGrant(*grant, shutdown)) && validInterruptedCreateScope(scope, shutdown)
}

func validInterruptedStorageGrant(grant backingchange.PostgresReplicationStorageTransferGrant,
	shutdown *PostgresReplicationInterruptedShutdownScope,
) bool {
	storage := shutdown.Storage
	return grant.Validate() == nil && grant.ShutdownGrant == *shutdown.Grant && grant.Shutdown == storage.Shutdown &&
		grant.ShutdownRevision == storage.ShutdownRevision && !grant.AdmittedAt.Before(storage.ShutdownRecordedAt)
}

func IsPostgresReplicationInterruptedStorageRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) bool {
	_, ok := wire.GetAction().(*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_StorageTransferRecovery)
	return ok
}

func EncodePostgresReplicationInterruptedStorageRequest(
	scope *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	report PostgresReplicationInterruptedStorageReport,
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
		Action: &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_StorageTransferRecovery{
			StorageTransferRecovery: raw,
		}}
	if _, _, err := DecodePostgresReplicationInterruptedStorageRequest(wire, postgresReplicationBridgeRetirementActor(scope)); err != nil {
		return nil, err
	}
	return wire, nil
}

func DecodePostgresReplicationInterruptedStorageRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementScope, PostgresReplicationInterruptedStorageReport, error) {
	var zero PostgresReplicationBridgeRetirementScope
	var report PostgresReplicationInterruptedStorageReport
	if RejectUnknown(wire) != nil {
		return zero, report, invalidBackingChangeDelivery()
	}
	scope, err := openPostgresReplicationBridgeRetirementScope(wire.GetScope(), actor)
	if err != nil || scope.WriterFenceRecovery == nil || scope.WriterFenceRecovery.VerifyFinalData == nil {
		return zero, report, invalidBackingChangeDelivery()
	}
	before := scope.WriterFenceRecovery.VerifyFinalData.BeforeEnable
	if before == nil || before.Promotion == nil || before.Promotion.Shutdown == nil ||
		before.Promotion.Shutdown.Storage == nil || before.Promotion.Shutdown.Storage.Create != nil ||
		decodeBoundedPostgresCanonical(
			wire.GetStorageTransferRecovery(),
			&report,
			maximumPostgresReplicationWriterFenceObservationPayload,
		) != nil {
		return zero, PostgresReplicationInterruptedStorageReport{}, invalidBackingChangeDelivery()
	}
	digest, err := postgresReplicationWriterFenceScopeSHA256(wire.GetScope())
	if err != nil || report.ScopeSHA256 != digest ||
		!validInterruptedStorageReport(scope, before.Promotion.Shutdown, report) {
		return zero, PostgresReplicationInterruptedStorageReport{}, invalidBackingChangeDelivery()
	}
	return scope, report, nil
}

func validInterruptedStorageReport(scope PostgresReplicationBridgeRetirementScope,
	shutdown *PostgresReplicationInterruptedShutdownScope, report PostgresReplicationInterruptedStorageReport,
) bool {
	prior := shutdown.RetainedStorageGrant()
	if report.Admit {
		return prior == nil && report.Grant == nil && report.Observation == nil
	}
	grant, observed := report.Grant, report.Observation
	return grant != nil && observed != nil && validInterruptedStorageGrant(*grant, shutdown) &&
		(grant.Replay && prior != nil && *grant == *prior || !grant.Replay && prior == nil) &&
		!observed.ObservedAt.Before(scope.Forward.Deadline) && observed.Validate(*grant) == nil
}

func encodeInterruptedStorageReply(request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	result PostgresReplicationBridgeRetirementResult,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{Accepted: proto.CloneOf(request),
		Revision: result.Revision, Evidence: managedEndpointWireReference(result.Evidence)}
	if result.StorageTransferGrant != nil {
		raw, err := json.Marshal(result.StorageTransferGrant)
		if err != nil {
			return nil, err
		}
		wire.StorageTransferRecoveryGrant = raw
	}
	opened, err := openInterruptedStorageReply(wire, postgresReplicationBridgeRetirementActor(request.GetScope()))
	if err != nil {
		return nil, err
	}
	if opened.StorageTransferGrant != nil && result.StorageTransferGrant != nil &&
		*opened.StorageTransferGrant == *result.StorageTransferGrant {
		opened.StorageTransferGrant = result.StorageTransferGrant
	}
	if opened.StorageTransferObserved != nil && result.StorageTransferObserved != nil &&
		*opened.StorageTransferObserved == *result.StorageTransferObserved {
		opened.StorageTransferObserved = result.StorageTransferObserved
	}
	if opened != result {
		return nil, invalidBackingChangeDelivery()
	}
	return wire, nil
}

func openInterruptedStorageReply(wire *agentpb.BackingChangePostgresReplicationBridgeRetirementReply,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementResult, error) {
	var zero PostgresReplicationBridgeRetirementResult
	scope, report, err := DecodePostgresReplicationInterruptedStorageRequest(wire.GetAccepted(), actor)
	if err != nil {
		return zero, err
	}
	shutdown := scope.WriterFenceRecovery.VerifyFinalData.BeforeEnable.Promotion.Shutdown
	revision, evidence, raw := wire.GetRevision(), managedEndpointInput(
		wire.GetEvidence(),
	), wire.GetStorageTransferRecoveryGrant()
	if !validSeedRecoveryEvidence(evidence, scope.Forward.Input) || evidence == shutdown.Storage.ShutdownEvidence ||
		!proto.Equal(wire, &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{Accepted: wire.GetAccepted(),
			Revision: revision, Evidence: managedEndpointWireReference(evidence), StorageTransferRecoveryGrant: raw}) {
		return zero, invalidBackingChangeDelivery()
	}
	result := PostgresReplicationBridgeRetirementResult{Revision: revision, Evidence: evidence}
	if observed := report.Observation; observed != nil {
		proof, err := observed.Reference(*report.Grant)
		if err != nil || len(raw) != 0 || revision <= observed.GrantRevision || evidence != proof {
			return zero, invalidBackingChangeDelivery()
		}
		result.StorageTransferObserved = observed
		return result, nil
	}
	var grant backingchange.PostgresReplicationStorageTransferGrant
	if decodeBoundedPostgresCanonical(raw, &grant, maximumPostgresReplicationWriterFenceObservationPayload) != nil ||
		grant.Revision != revision || !validInterruptedStorageGrant(grant, shutdown) {
		return zero, invalidBackingChangeDelivery()
	}
	result.StorageTransferGrant = &grant
	return result, nil
}
