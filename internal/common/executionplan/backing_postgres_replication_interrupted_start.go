package executionplan

import (
	"encoding/json"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

type PostgresReplicationInterruptedStartScope struct {
	Created            PostgresReplicationServingCreated                      `json:"created"`
	CreatedRevision    int64                                                  `json:"created_revision"`
	CreatedEvidence    workexecution.Input                                    `json:"created_evidence"`
	CreatedRecordedAt  time.Time                                              `json:"created_recorded_at"`
	Grant              *PostgresReplicationServingStartGrant                  `json:"grant,omitempty"`
	Started            *PostgresReplicationServingStarted                     `json:"started,omitempty"`
	StartedRevision    int64                                                  `json:"started_revision,omitempty"`
	StartedEvidence    workexecution.Input                                    `json:"started_evidence,omitzero"`
	DirectEndpoint     *PostgresReplicationInterruptedDirectEndpointScope     `json:"direct_endpoint,omitempty"`
	ManagedEndpoint    *PostgresReplicationInterruptedManagedEndpointScope    `json:"managed_endpoint,omitempty"`
	VerifyServing      *PostgresReplicationInterruptedVerifyServingScope      `json:"verify_serving,omitempty"`
	OriginalRetirement *PostgresReplicationInterruptedOriginalRetirementScope `json:"original_retirement,omitempty"`
}

type PostgresReplicationInterruptedDirectEndpointScope struct {
	ActivationRevision int64                             `json:"activation_revision"`
	ServingFloor       PostgresReplicationServingStarted `json:"serving_floor"`
}

type PostgresReplicationInterruptedStartReport struct {
	ReadInput            bool                                          `json:"read_input,omitempty"`
	Admit                bool                                          `json:"admit,omitempty"`
	Activate             bool                                          `json:"activate,omitempty"`
	Grant                *PostgresReplicationServingStartGrant         `json:"grant,omitempty"`
	Observation          *PostgresReplicationServingStarted            `json:"observation,omitempty"`
	DirectEndpoint       *PostgresReplicationDirectEndpointObservation `json:"direct_endpoint,omitempty"`
	ManagedEndpoint      *backingchange.ManagedEndpointSwitchReport    `json:"managed_endpoint,omitempty"`
	VerifyServing        *PostgresServingObservation                   `json:"verify_serving,omitempty"`
	AdmitRetirement      bool                                          `json:"admit_retirement,omitempty"`
	RetirementGrant      *PostgresReplicationOriginalRetirementGrant   `json:"retirement_grant,omitempty"`
	OriginalRetired      *PostgresReplicationOriginalRetired           `json:"original_retired,omitempty"`
	AdmitRestart         bool                                          `json:"admit_restart,omitempty"`
	RestartGrant         *PostgresReplicationReplacementRestartGrant   `json:"restart_grant,omitempty"`
	ReplacementRestarted *PostgresReplicationReplacementRestarted      `json:"replacement_restarted,omitempty"`
	ScopeSHA256          string                                        `json:"scope_sha256"`
}

func validInterruptedStartScope(scope PostgresReplicationBridgeRetirementScope,
	create *PostgresReplicationInterruptedCreateScope,
) bool {
	start := create.Start
	if start == nil {
		return true
	}
	if create.Grant == nil || start.CreatedRevision <= create.Grant.Revision ||
		start.Created.Candidate.ArtifactID != create.ArtifactID ||
		!validBridgeRetirementInstant(start.CreatedRecordedAt) ||
		start.CreatedRecordedAt.Before(start.Created.ObservedAt) {
		return false
	}
	proof, err := start.Created.Reference(*create.Grant, create.Storage, scope.WriterFenceRecovery.Verified)
	if err != nil || proof != start.CreatedEvidence ||
		start.Grant != nil && (!start.Grant.Replay || !validInterruptedStartGrant(*start.Grant, create)) {
		return false
	}
	if start.Started == nil {
		return start.StartedRevision == 0 && start.StartedEvidence == (workexecution.Input{}) &&
			start.DirectEndpoint == nil && start.ManagedEndpoint == nil && start.VerifyServing == nil && start.OriginalRetirement == nil
	}
	shutdown := scope.WriterFenceRecovery.VerifyFinalData.BeforeEnable.Promotion.Shutdown
	if start.Grant == nil || start.StartedRevision <= start.Grant.Revision ||
		!validInterruptedServingStarted(scope, shutdown, *start.Grant, *start.Started) {
		return false
	}
	proof, err = start.Started.Reference(*start.Grant, shutdown.Storage.Shutdown)
	if err != nil || proof != start.StartedEvidence || proof == start.CreatedEvidence {
		return false
	}
	endpoint := start.DirectEndpoint
	if start.OriginalRetirement != nil {
		return endpoint == nil && start.ManagedEndpoint == nil && start.VerifyServing == nil &&
			validInterruptedOriginalRetirementScope(scope, shutdown)
	}
	if start.VerifyServing != nil {
		return endpoint == nil && start.ManagedEndpoint == nil &&
			validInterruptedReplicationVerifyServing(scope, shutdown)
	}
	if start.ManagedEndpoint != nil {
		return endpoint == nil && validInterruptedManagedReplicationEndpoint(scope, shutdown)
	}
	return endpoint == nil || scope.Plan.Mode == backingchange.Direct &&
		endpoint.ActivationRevision > start.StartedRevision &&
		(endpoint.ServingFloor == *start.Started || validInterruptedServingActivation(scope, shutdown, endpoint.ServingFloor))
}

func validInterruptedStartGrant(
	grant PostgresReplicationServingStartGrant,
	create *PostgresReplicationInterruptedCreateScope,
) bool {
	start := create.Start
	return grant.Validate() == nil && grant.Effect == create.Grant.Effect && grant.Created == start.Created &&
		grant.CreatedRevision == start.CreatedRevision && grant.CreatedEvidence == start.CreatedEvidence &&
		!grant.AdmittedAt.Before(start.CreatedRecordedAt)
}

func IsPostgresReplicationInterruptedStartRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) bool {
	_, ok := wire.GetAction().(*agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ServingStartRecovery)
	return ok
}

func EncodePostgresReplicationInterruptedStartRequest(
	scope *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	report PostgresReplicationInterruptedStartReport,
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
		Action: &agentpb.BackingChangePostgresReplicationBridgeRetirementRequest_ServingStartRecovery{
			ServingStartRecovery: raw,
		}}
	if _, _, err := DecodePostgresReplicationInterruptedStartRequest(wire, postgresReplicationBridgeRetirementActor(scope)); err != nil {
		return nil, err
	}
	return wire, nil
}

func DecodePostgresReplicationInterruptedStartRequest(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementScope, PostgresReplicationInterruptedStartReport, error) {
	var zero PostgresReplicationBridgeRetirementScope
	var report PostgresReplicationInterruptedStartReport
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
		before.Promotion.Shutdown.Storage.Create == nil || before.Promotion.Shutdown.Storage.Create.Start == nil ||
		decodeBoundedPostgresCanonical(
			wire.GetServingStartRecovery(),
			&report,
			maximumPostgresReplicationWriterFenceObservationPayload,
		) != nil {
		return zero, PostgresReplicationInterruptedStartReport{}, invalidBackingChangeDelivery()
	}
	digest, err := postgresReplicationWriterFenceScopeSHA256(wire.GetScope())
	if err != nil || report.ScopeSHA256 != digest ||
		!validInterruptedStartReport(scope, before.Promotion.Shutdown, report) {
		return zero, PostgresReplicationInterruptedStartReport{}, invalidBackingChangeDelivery()
	}
	return scope, report, nil
}

func validInterruptedStartReport(scope PostgresReplicationBridgeRetirementScope,
	shutdown *PostgresReplicationInterruptedShutdownScope, report PostgresReplicationInterruptedStartReport,
) bool {
	create := shutdown.Storage.Create
	start := create.Start
	retirementAction := report.AdmitRetirement || report.RetirementGrant != nil || report.OriginalRetired != nil
	restartAction := report.AdmitRestart || report.RestartGrant != nil || report.ReplacementRestarted != nil
	if report.ReadInput {
		return !report.Admit && !report.Activate && report.Grant == nil && report.Observation == nil &&
			report.DirectEndpoint == nil && report.ManagedEndpoint == nil && report.VerifyServing == nil && !retirementAction && !restartAction
	}
	if start.OriginalRetirement != nil {
		if report.Admit || report.Activate || report.Grant != nil || report.Observation != nil ||
			report.DirectEndpoint != nil || report.ManagedEndpoint != nil || report.VerifyServing != nil {
			return false
		}
		if start.OriginalRetirement.Restart != nil {
			return !retirementAction &&
				validInterruptedReplacementRestartReport(scope, start.OriginalRetirement, report)
		}
		return !restartAction && validInterruptedOriginalRetirementReport(scope, start.OriginalRetirement, report)
	}
	if retirementAction || restartAction {
		return false
	}
	if start.VerifyServing != nil {
		return !report.Admit && !report.Activate && report.Grant == nil && report.Observation == nil &&
			report.DirectEndpoint == nil && report.ManagedEndpoint == nil &&
			validInterruptedReplicationServingReport(scope, start, report.VerifyServing)
	}
	if report.VerifyServing != nil {
		return false
	}
	if start.ManagedEndpoint != nil {
		return !report.Admit && !report.Activate && report.Grant == nil && report.Observation == nil &&
			report.DirectEndpoint == nil && validInterruptedManagedReplicationReport(scope, start, report.ManagedEndpoint)
	}
	if report.ManagedEndpoint != nil {
		return false
	}
	if endpoint := start.DirectEndpoint; endpoint != nil {
		observed := report.DirectEndpoint
		return !report.Admit && !report.Activate && report.Grant == nil && report.Observation == nil &&
			observed != nil && !observed.Serving.ObservedAt.Before(scope.Forward.Deadline) &&
			observed.Validate(scope.Plan, endpoint.ServingFloor) == nil
	}
	if report.DirectEndpoint != nil {
		return false
	}
	if report.Activate {
		return start.Started != nil && !report.Admit && report.Grant == nil && report.Observation != nil &&
			validInterruptedServingActivation(scope, shutdown, *report.Observation)
	}
	if start.Started != nil {
		return false
	}
	if report.Admit {
		return start.Grant == nil && report.Grant == nil && report.Observation == nil
	}
	grant, observed := report.Grant, report.Observation
	return grant != nil && observed != nil && validInterruptedStartGrant(*grant, create) &&
		(grant.Replay && start.Grant != nil && *grant == *start.Grant || !grant.Replay && start.Grant == nil) &&
		!observed.ObservedAt.Before(scope.Forward.Deadline) &&
		validInterruptedServingStarted(scope, shutdown, *grant, *observed)
}

func validInterruptedServingStarted(scope PostgresReplicationBridgeRetirementScope,
	shutdown *PostgresReplicationInterruptedShutdownScope, grant PostgresReplicationServingStartGrant,
	observed PostgresReplicationServingStarted,
) bool {
	endpoint := scope.WriterFenceRecovery.FenceIntent().Binding.Serving
	return observed.NetworkID == endpoint.NetworkID && observed.EndpointID != endpoint.EndpointID &&
		observed.Validate(grant, shutdown.Storage.Shutdown) == nil
}

func validInterruptedServingActivation(scope PostgresReplicationBridgeRetirementScope,
	shutdown *PostgresReplicationInterruptedShutdownScope, observed PostgresReplicationServingStarted,
) bool {
	return !observed.ObservedAt.Before(scope.Forward.Deadline) &&
		!observed.ObservedAt.Before(shutdown.Storage.Create.Start.Grant.ExpiresAt) &&
		continuesInterruptedServingStarted(scope, shutdown, observed)
}

func continuesInterruptedServingStarted(scope PostgresReplicationBridgeRetirementScope,
	shutdown *PostgresReplicationInterruptedShutdownScope, observed PostgresReplicationServingStarted,
) bool {
	start := shutdown.Storage.Create.Start
	started := *start.Started
	if !validInterruptedServingStarted(scope, shutdown, *start.Grant, observed) ||
		observed.ObservedAt.Before(started.ObservedAt) {
		return false
	}
	committedLSN, _ := postgres16protocol.ParseWALLSN(started.Identity.FlushLSN)
	actualLSN, _ := postgres16protocol.ParseWALLSN(observed.Identity.FlushLSN)
	observed.ObservedAt, observed.Identity.FlushLSN = started.ObservedAt, started.Identity.FlushLSN
	return actualLSN >= committedLSN && observed == started
}

func InterruptedPostgresReplicationEndpointProgress(
	scope PostgresReplicationBridgeRetirementScope,
) (backingchange.Cutover, error) {
	var zero backingchange.Cutover
	history := scope.WriterFenceRecovery
	if history == nil || history.VerifyFinalData == nil {
		return zero, invalidBackingChangeDelivery()
	}
	before := history.VerifyFinalData.BeforeEnable
	if before == nil || before.Promotion == nil || before.Promotion.Shutdown == nil {
		return zero, invalidBackingChangeDelivery()
	}
	storage := before.Promotion.Shutdown.Storage
	if storage == nil || storage.Create == nil || storage.Create.Start == nil || storage.Create.Start.Grant == nil {
		return zero, invalidBackingChangeDelivery()
	}
	start := storage.Create.Start
	progress, err := scope.Cutover.Acknowledge(scope.Plan, before.ReplayReceipt)
	if err != nil {
		return zero, err
	}
	progress, err = progress.Begin(scope.Plan)
	if err != nil || progress.Pending == nil || *progress.Pending != start.Grant.Effect {
		return zero, invalidBackingChangeDelivery()
	}
	generation, err := start.Created.Candidate.Generation()
	if err != nil {
		return zero, err
	}
	enabled := backingchange.Receipt{Effect: *progress.Pending, Observed: generation, Proof: start.StartedEvidence}
	progress, err = progress.Acknowledge(scope.Plan, enabled)
	if err != nil {
		return zero, err
	}
	progress, err = progress.Begin(scope.Plan)
	if err != nil || progress.Pending == nil || progress.Pending.Step != backingchange.SwitchEndpoint {
		return zero, invalidBackingChangeDelivery()
	}
	return progress, nil
}

func encodeInterruptedStartReply(request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
	result PostgresReplicationBridgeRetirementResult,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	wire := &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{Accepted: proto.CloneOf(request),
		Revision: result.Revision, Evidence: managedEndpointWireReference(result.Evidence), ServingRuntimeInput: result.ServingRuntimeInput}
	if result.ServingRecoveryStartGrant != nil {
		raw, err := json.Marshal(result.ServingRecoveryStartGrant)
		if err != nil {
			return nil, err
		}
		wire.ServingStartRecoveryGrant = raw
	}
	if result.ServingRecoveryOriginalRetirementGrant != nil {
		if wire.ServingStartRecoveryGrant != nil {
			return nil, invalidBackingChangeDelivery()
		}
		raw, err := json.Marshal(result.ServingRecoveryOriginalRetirementGrant)
		if err != nil {
			return nil, err
		}
		wire.ServingStartRecoveryGrant = raw
	}
	if result.ServingRecoveryReplacementRestartGrant != nil {
		if wire.ServingStartRecoveryGrant != nil {
			return nil, invalidBackingChangeDelivery()
		}
		raw, err := json.Marshal(result.ServingRecoveryReplacementRestartGrant)
		if err != nil {
			return nil, err
		}
		wire.ServingStartRecoveryGrant = raw
	}
	opened, err := openInterruptedStartReply(wire, postgresReplicationBridgeRetirementActor(request.GetScope()))
	if err != nil {
		return nil, err
	}
	if opened.ServingRecoveryStartGrant != nil && result.ServingRecoveryStartGrant != nil &&
		*opened.ServingRecoveryStartGrant == *result.ServingRecoveryStartGrant {
		opened.ServingRecoveryStartGrant = result.ServingRecoveryStartGrant
	}
	if opened.ServingRecoveryStarted != nil && result.ServingRecoveryStarted != nil &&
		*opened.ServingRecoveryStarted == *result.ServingRecoveryStarted {
		opened.ServingRecoveryStarted = result.ServingRecoveryStarted
	}
	if equalNullablePostgresSourceUndoProof(
		opened.ServingRecoveryOriginalRetirementGrant,
		result.ServingRecoveryOriginalRetirementGrant,
	) {
		opened.ServingRecoveryOriginalRetirementGrant = result.ServingRecoveryOriginalRetirementGrant
	}
	if equalNullablePostgresSourceUndoProof(
		opened.ServingRecoveryOriginalRetired,
		result.ServingRecoveryOriginalRetired,
	) {
		opened.ServingRecoveryOriginalRetired = result.ServingRecoveryOriginalRetired
	}
	if equalNullablePostgresSourceUndoProof(
		opened.ServingRecoveryReplacementRestartGrant,
		result.ServingRecoveryReplacementRestartGrant,
	) {
		opened.ServingRecoveryReplacementRestartGrant = result.ServingRecoveryReplacementRestartGrant
	}
	if equalNullablePostgresSourceUndoProof(
		opened.ServingRecoveryReplacementRestarted,
		result.ServingRecoveryReplacementRestarted,
	) {
		opened.ServingRecoveryReplacementRestarted = result.ServingRecoveryReplacementRestarted
	}
	if opened != result {
		return nil, invalidBackingChangeDelivery()
	}
	return wire, nil
}

func openInterruptedStartReply(wire *agentpb.BackingChangePostgresReplicationBridgeRetirementReply,
	actor workexecution.Identity,
) (PostgresReplicationBridgeRetirementResult, error) {
	var zero PostgresReplicationBridgeRetirementResult
	scope, report, err := DecodePostgresReplicationInterruptedStartRequest(wire.GetAccepted(), actor)
	if err != nil {
		return zero, err
	}
	shutdown := scope.WriterFenceRecovery.VerifyFinalData.BeforeEnable.Promotion.Shutdown
	create := shutdown.Storage.Create
	start := create.Start
	revision, evidence, raw := wire.GetRevision(), managedEndpointInput(
		wire.GetEvidence(),
	), wire.GetServingStartRecoveryGrant()
	input := wire.GetServingRuntimeInput()
	if !proto.Equal(wire, &agentpb.BackingChangePostgresReplicationBridgeRetirementReply{Accepted: wire.GetAccepted(),
		Revision: revision, Evidence: managedEndpointWireReference(evidence), ServingStartRecoveryGrant: raw, ServingRuntimeInput: input}) {
		return zero, invalidBackingChangeDelivery()
	}
	result := PostgresReplicationBridgeRetirementResult{Revision: revision, Evidence: evidence}
	if report.ReadInput {
		if len(raw) != 0 || revision != start.CreatedRevision || evidence != create.CandidateInput ||
			!validInterruptedServingInput(scope, create, input) {
			return zero, invalidBackingChangeDelivery()
		}
		result.ServingRuntimeInput = input
		return result, nil
	}
	if start.OriginalRetirement != nil {
		if input != nil {
			return zero, invalidBackingChangeDelivery()
		}
		if start.OriginalRetirement.Restart != nil {
			return openInterruptedReplacementRestartReply(
				scope,
				start.OriginalRetirement,
				report,
				raw,
				revision,
				evidence,
			)
		}
		return openInterruptedOriginalRetirementReply(scope, start.OriginalRetirement, report, raw, revision, evidence)
	}
	if input != nil || !validSeedRecoveryEvidence(evidence, scope.Forward.Input) || evidence == start.CreatedEvidence {
		return zero, invalidBackingChangeDelivery()
	}
	if report.VerifyServing != nil {
		stage := start.VerifyServing
		if len(raw) != 0 || revision <= stage.AuthorizationRevision || evidence.ID != start.Grant.Effect.Plan.ID ||
			evidence == stage.Switch.Proof || evidence == start.StartedEvidence {
			return zero, invalidBackingChangeDelivery()
		}
		return result, nil
	}
	if report.DirectEndpoint != nil {
		progress, err := InterruptedPostgresReplicationEndpointProgress(scope)
		if err != nil {
			return zero, err
		}
		proof, err := report.DirectEndpoint.Reference(*progress.Pending)
		if err != nil || len(raw) != 0 || revision <= start.DirectEndpoint.ActivationRevision || evidence != proof {
			return zero, invalidBackingChangeDelivery()
		}
		return result, nil
	}
	if report.ManagedEndpoint != nil {
		if len(raw) != 0 || revision <= start.ManagedEndpoint.ContinuationRevision ||
			evidence.ID != start.Grant.Effect.Plan.ID || evidence == report.ManagedEndpoint.Authority ||
			evidence == start.StartedEvidence {
			return zero, invalidBackingChangeDelivery()
		}
		return result, nil
	}
	if report.Activate {
		if len(raw) != 0 || revision <= start.StartedRevision || evidence != start.StartedEvidence {
			return zero, invalidBackingChangeDelivery()
		}
		return result, nil
	}
	if observed := report.Observation; observed != nil {
		proof, err := observed.Reference(*report.Grant, shutdown.Storage.Shutdown)
		if err != nil || len(raw) != 0 || revision <= observed.GrantRevision || evidence != proof {
			return zero, invalidBackingChangeDelivery()
		}
		result.ServingRecoveryStarted = observed
		return result, nil
	}
	var grant PostgresReplicationServingStartGrant
	if decodeBoundedPostgresCanonical(raw, &grant, maximumPostgresReplicationWriterFenceObservationPayload) != nil ||
		grant.Revision != revision || !validInterruptedStartGrant(grant, create) {
		return zero, invalidBackingChangeDelivery()
	}
	result.ServingRecoveryStartGrant = &grant
	return result, nil
}
