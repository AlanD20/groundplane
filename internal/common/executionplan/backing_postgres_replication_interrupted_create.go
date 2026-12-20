package executionplan

import (
	"encoding/json"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type PostgresReplicationInterruptedCreateScope struct {
	Storage           backingchange.PostgresReplicationStorageTransferObservation `json:"storage"`
	StorageRevision   int64                                                       `json:"storage_revision"`
	StorageEvidence   workexecution.Input                                         `json:"storage_evidence"`
	StorageRecordedAt time.Time                                                   `json:"storage_recorded_at"`
	CandidateInput    workexecution.Input                                         `json:"candidate_input"`
	ArtifactID        string                                                      `json:"artifact_id"`
	ManagedInput      workexecution.Input                                         `json:"managed_input,omitzero"`
	Grant             *PostgresReplicationServingCreateGrant                      `json:"grant,omitempty"`
	Start             *PostgresReplicationInterruptedStartScope                   `json:"start,omitempty"`
}

type PostgresReplicationInterruptedCreateReport struct {
	ReadInput   bool                                   `json:"read_input,omitempty"`
	Admit       bool                                   `json:"admit,omitempty"`
	Grant       *PostgresReplicationServingCreateGrant `json:"grant,omitempty"`
	Observation *PostgresReplicationServingCreated     `json:"observation,omitempty"`
	ScopeSHA256 string                                 `json:"scope_sha256"`
}

func validInterruptedCreateScope(scope PostgresReplicationBridgeRetirementScope,
	shutdown *PostgresReplicationInterruptedShutdownScope,
) bool {
	create := shutdown.Storage.Create
	if create == nil {
		return true
	}
	grant := shutdown.RetainedStorageGrant()
	if grant == nil || create.StorageRevision <= grant.Revision ||
		ids.Validate(ids.KindConfig, create.ArtifactID) != nil ||
		create.CandidateInput != grant.ShutdownGrant.Promotion.Intent.Standby.CandidateInput ||
		create.CandidateInput != scope.Plan.CandidateInput ||
		scope.Plan.Mode == backingchange.Direct && create.ManagedInput != (workexecution.Input{}) ||
		scope.Plan.Mode == backingchange.Managed &&
			!validSeedRecoveryEvidence(create.ManagedInput, scope.Forward.Input) ||
		!validBridgeRetirementInstant(create.StorageRecordedAt) ||
		create.StorageRecordedAt.Before(create.Storage.ObservedAt) {
		return false
	}
	proof, err := create.Storage.Reference(*grant)
	return err == nil && proof == create.StorageEvidence &&
		(create.Grant == nil || create.Grant.Replay && validInterruptedCreateGrant(*create.Grant, shutdown)) &&
		validInterruptedStartScope(scope, create)
}

func validInterruptedCreateGrant(grant PostgresReplicationServingCreateGrant,
	shutdown *PostgresReplicationInterruptedShutdownScope,
) bool {
	create := shutdown.Storage.Create
	return grant.Validate() == nil && grant.Effect == shutdown.Promotion.Intent.Effect &&
		grant.StorageEvidence == create.StorageEvidence && grant.StorageRevision == create.StorageRevision &&
		!grant.AdmittedAt.Before(create.StorageRecordedAt)
}

func IsPostgresReplicationInterruptedCreateRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) bool {
	_, ok := wire.GetAction().(*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ServingCreateRecovery)
	return ok
}

func EncodePostgresReplicationInterruptedCreateRequest(
	scope *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	report PostgresReplicationInterruptedCreateReport,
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
		Action: &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ServingCreateRecovery{
			ServingCreateRecovery: raw,
		}}
	if _, _, err := DecodePostgresReplicationInterruptedCreateRequest(wire, postgresReplicationBridgeRetirementActor(scope)); err != nil {
		return nil, err
	}
	return wire, nil
}

func DecodePostgresReplicationInterruptedCreateRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementScope, PostgresReplicationInterruptedCreateReport, error) {
	var zero PostgresReplicationBridgeRetirementScope
	var report PostgresReplicationInterruptedCreateReport
	if RejectUnknown(wire) != nil {
		return zero, report, invalidBackingChangeDelivery()
	}
	scope, err := openPostgresReplicationBridgeRetirementScope(wire.GetScope(), actor)
	if err != nil || scope.WriterFenceRecovery == nil || scope.WriterFenceRecovery.VerifyFinalData == nil {
		return zero, report, invalidBackingChangeDelivery()
	}
	before := scope.WriterFenceRecovery.VerifyFinalData.BeforeEnable
	if before == nil || before.Promotion == nil || before.Promotion.Shutdown == nil ||
		before.Promotion.Shutdown.Storage == nil ||
		before.Promotion.Shutdown.Storage.Create == nil || before.Promotion.Shutdown.Storage.Create.Start != nil ||
		decodeBoundedPostgresCanonical(
			wire.GetServingCreateRecovery(),
			&report,
			maximumPostgresReplicationWriterFenceObservationPayload,
		) != nil {
		return zero, PostgresReplicationInterruptedCreateReport{}, invalidBackingChangeDelivery()
	}
	digest, err := postgresReplicationWriterFenceScopeSHA256(wire.GetScope())
	if err != nil || report.ScopeSHA256 != digest ||
		!validInterruptedCreateReport(scope, before.Promotion.Shutdown, report) {
		return zero, PostgresReplicationInterruptedCreateReport{}, invalidBackingChangeDelivery()
	}
	return scope, report, nil
}

func validInterruptedCreateReport(scope PostgresReplicationBridgeRetirementScope,
	shutdown *PostgresReplicationInterruptedShutdownScope, report PostgresReplicationInterruptedCreateReport,
) bool {
	create := shutdown.Storage.Create
	if report.ReadInput || report.Admit {
		return report.ReadInput != report.Admit && (!report.Admit || create.Grant == nil) && report.Grant == nil &&
			report.Observation == nil
	}
	grant, observed := report.Grant, report.Observation
	return grant != nil && observed != nil && validInterruptedCreateGrant(*grant, shutdown) &&
		(grant.Replay && create.Grant != nil && *grant == *create.Grant || !grant.Replay && create.Grant == nil) &&
		observed.Candidate.ArtifactID == create.ArtifactID && !observed.ObservedAt.Before(scope.Forward.Deadline) &&
		observed.Validate(*grant, create.Storage, scope.WriterFenceRecovery.Verified) == nil
}

func encodeInterruptedCreateReply(request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	result PostgresReplicationBridgeRetirementResult,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{Accepted: proto.CloneOf(request),
		Revision: result.Revision, Evidence: managedEndpointWireReference(result.Evidence), ServingRuntimeInput: result.ServingRuntimeInput}
	if result.ServingRecoveryCreateGrant != nil {
		raw, err := json.Marshal(result.ServingRecoveryCreateGrant)
		if err != nil {
			return nil, err
		}
		wire.ServingCreateRecoveryGrant = raw
	}
	opened, err := openInterruptedCreateReply(wire, postgresReplicationBridgeRetirementActor(request.GetScope()))
	if err != nil {
		return nil, err
	}
	if opened.ServingRecoveryCreateGrant != nil && result.ServingRecoveryCreateGrant != nil &&
		*opened.ServingRecoveryCreateGrant == *result.ServingRecoveryCreateGrant {
		opened.ServingRecoveryCreateGrant = result.ServingRecoveryCreateGrant
	}
	if opened.ServingRecoveryCreated != nil && result.ServingRecoveryCreated != nil &&
		*opened.ServingRecoveryCreated == *result.ServingRecoveryCreated {
		opened.ServingRecoveryCreated = result.ServingRecoveryCreated
	}
	if opened != result {
		return nil, invalidBackingChangeDelivery()
	}
	return wire, nil
}

func openInterruptedCreateReply(wire *agentpb.BackingChangePostgresReplicationBridgeRetirementReply,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementResult, error) {
	var zero PostgresReplicationBridgeRetirementResult
	scope, report, err := DecodePostgresReplicationInterruptedCreateRequest(wire.GetAccepted(), actor)
	if err != nil {
		return zero, err
	}
	shutdown := scope.WriterFenceRecovery.VerifyFinalData.BeforeEnable.Promotion.Shutdown
	create := shutdown.Storage.Create
	revision, evidence, raw := wire.GetRevision(), managedEndpointInput(
		wire.GetEvidence(),
	), wire.GetServingCreateRecoveryGrant()
	input := wire.GetServingRuntimeInput()
	if !proto.Equal(wire, &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{Accepted: wire.GetAccepted(),
		Revision: revision, Evidence: managedEndpointWireReference(evidence), ServingCreateRecoveryGrant: raw, ServingRuntimeInput: input}) {
		return zero, invalidBackingChangeDelivery()
	}
	result := PostgresReplicationBridgeRetirementResult{Revision: revision, Evidence: evidence}
	if report.ReadInput {
		if len(raw) != 0 || revision != create.StorageRevision || evidence != create.CandidateInput ||
			!validInterruptedServingInput(scope, create, input) {
			return zero, invalidBackingChangeDelivery()
		}
		result.ServingRuntimeInput = input
		return result, nil
	}
	if input != nil || !validSeedRecoveryEvidence(evidence, scope.Forward.Input) || evidence == create.StorageEvidence {
		return zero, invalidBackingChangeDelivery()
	}
	if observed := report.Observation; observed != nil {
		proof, err := observed.Reference(*report.Grant, create.Storage, scope.WriterFenceRecovery.Verified)
		if err != nil || len(raw) != 0 || revision <= observed.GrantRevision || evidence != proof {
			return zero, invalidBackingChangeDelivery()
		}
		result.ServingRecoveryCreated = observed
		return result, nil
	}
	var grant PostgresReplicationServingCreateGrant
	if decodeBoundedPostgresCanonical(raw, &grant, maximumPostgresReplicationWriterFenceObservationPayload) != nil ||
		grant.Revision != revision || !validInterruptedCreateGrant(grant, shutdown) {
		return zero, invalidBackingChangeDelivery()
	}
	result.ServingRecoveryCreateGrant = &grant
	return result, nil
}

func validInterruptedServingInput(
	scope PostgresReplicationBridgeRetirementScope,
	create *PostgresReplicationInterruptedCreateScope,
	input *agentpb.BackingChangePostgresReplicationServingInput,
) bool {
	runtime := input.GetRuntimeInput()
	if input == nil || RejectUnknown(input) != nil || len(runtime) == 0 || len(runtime) > MaximumPlanBytes ||
		instanceRestoreArtifactReference(create.CandidateInput.ID, runtime) != create.CandidateInput {
		return false
	}
	if scope.Plan.Mode == backingchange.Direct {
		return len(input.GetManagedEndpointAuthority()) == 0 && input.GetManagedEndpointInput() == nil
	}
	_, reference, err := OpenManagedEndpointAuthority(scope.Plan, scope.Forward.Executor.HostID,
		input.GetManagedEndpointAuthority(), input.GetManagedEndpointInput())
	return err == nil && reference == create.ManagedInput
}

func ClearInterruptedPostgresServingInput(reply *agentpb.BackingChangePostgresReplicationBridgeRetirementReply) {
	clear(reply.GetServingRuntimeInput().GetRuntimeInput())
}
