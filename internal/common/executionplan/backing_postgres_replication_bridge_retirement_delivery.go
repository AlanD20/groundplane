package executionplan

import (
	"encoding/json"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const maximumPostgresReplicationBridgeRetirementSnapshot = 24 * 1024
const maximumPostgresReplicationWriterFenceRecoverySnapshot = 64 * 1024
const maximumPostgresReplicationOriginalRetirementRecoverySnapshot = 96 * 1024

// PostgresReplicationRecoveryRequestBytes includes the echoed recovery
// snapshot, one observation and the protobuf identity and framing overhead.
const PostgresReplicationRecoveryRequestBytes = maximumPostgresReplicationOriginalRetirementRecoverySnapshot +
	maximumPostgresReplicationWriterFenceObservationPayload + 4096

// PostgresReplicationBridgeRetirementScope carries the approved identities
// and durable receipts for interrupted PostgreSQL replication recovery. Each
// delivery binds the replacement Agent to one recovery phase.
type PostgresReplicationBridgeRetirementScope struct {
	Forward                           workexecution.Attempt
	Replacement                       workexecution.Identity
	Plan                              backingchange.Plan
	Cutover                           backingchange.Cutover
	VerifyCandidateRevision           int64
	Review                            PostgresRuntimeChangeReview
	Create                            backingchange.PostgresReplicationPrivateBridgeGrant
	Created                           backingchange.PostgresReplicationCreatedPrivateBridge
	CreatedRevision                   int64
	AttachRecovery                    *PostgresReplicationBridgeAttachRecovery
	DetachRecovery                    *PostgresReplicationBridgeDetachRecovery
	SlotRecovery                      *backingchange.PostgresReplicationSlotRecovery
	SlotRetirement                    *PostgresReplicationSlotRetirementRecovery
	SeedStageSlotAbsenceRevision      int64
	SeedHelperSlotReceiptEvidence     workexecution.Input
	SeedHelperRetiredRevision         int64
	StandbyAccessRetiredRevision      int64
	StandbyAccessRetiredEvidence      workexecution.Input
	ProtectedSourceTLSRetiredRevision int64
	ProtectedSourceTLSRetiredEvidence workexecution.Input
	SeedRecovery                      *PostgresReplicationSeedRecovery
	WALRecovery                       *PostgresReplicationWALRecovery
	ProtectedSourceRecovery           *PostgresReplicationProtectedSourceRecovery
	WriterFenceRecovery               *PostgresReplicationWriterFenceRecovery
}

type PostgresReplicationBridgeAttachRecovery = backingchange.PostgresReplicationBridgeAttachRecovery

type PostgresReplicationBridgeDetachRecovery struct {
	Observed backingchange.PostgresReplicationBridgeAttachObservation `json:"observed"`
	Revision int64                                                    `json:"revision"`
}

type PostgresReplicationSlotRetirementRecovery struct {
	Observed backingchange.PostgresReplicationSlotRecoveryObservation `json:"observed"`
	Revision int64                                                    `json:"revision"`
}

type postgresReplicationBridgeRetirementSnapshot struct {
	Plan                              backingchange.Plan                                    `json:"plan"`
	Cutover                           backingchange.Cutover                                 `json:"cutover"`
	VerifyCandidateRevision           int64                                                 `json:"verify_candidate_revision"`
	Review                            PostgresRuntimeChangeReview                           `json:"review"`
	Create                            backingchange.PostgresReplicationPrivateBridgeGrant   `json:"create"`
	Created                           backingchange.PostgresReplicationCreatedPrivateBridge `json:"created"`
	CreatedRevision                   int64                                                 `json:"created_revision"`
	AttachRecovery                    *PostgresReplicationBridgeAttachRecovery              `json:"attach_recovery,omitempty"`
	DetachRecovery                    *PostgresReplicationBridgeDetachRecovery              `json:"detach_recovery,omitempty"`
	SlotRecovery                      *backingchange.PostgresReplicationSlotRecovery        `json:"slot_recovery,omitempty"`
	SlotRetirement                    *PostgresReplicationSlotRetirementRecovery            `json:"slot_retirement,omitempty"`
	SeedStageSlotAbsenceRevision      int64                                                 `json:"seed_stage_slot_absence_revision,omitempty"`
	SeedHelperSlotReceiptEvidence     workexecution.Input                                   `json:"seed_helper_slot_receipt_evidence,omitzero"`
	SeedHelperRetiredRevision         int64                                                 `json:"seed_helper_retired_revision,omitempty"`
	StandbyAccessRetiredRevision      int64                                                 `json:"standby_access_retired_revision,omitempty"`
	StandbyAccessRetiredEvidence      workexecution.Input                                   `json:"standby_access_retired_evidence,omitzero"`
	ProtectedSourceTLSRetiredRevision int64                                                 `json:"protected_source_tls_retired_revision,omitempty"`
	ProtectedSourceTLSRetiredEvidence workexecution.Input                                   `json:"protected_source_tls_retired_evidence,omitzero"`
	SeedRecovery                      *PostgresReplicationSeedRecovery                      `json:"seed_recovery,omitempty"`
	WALRecovery                       *PostgresReplicationWALRecovery                       `json:"wal_recovery,omitempty"`
	ProtectedSourceRecovery           *PostgresReplicationProtectedSourceRecovery           `json:"protected_source_recovery,omitempty"`
	WriterFenceRecovery               *PostgresReplicationWriterFenceRecovery               `json:"writer_fence_recovery,omitempty"`
}

func EncodePostgresReplicationBridgeRetirementDelivery(scope PostgresReplicationBridgeRetirementScope,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	if !validPostgresReplicationBridgeRetirementScope(scope) {
		return nil, invalidBackingChangeDelivery()
	}
	forward, err := workexecution.EncodeAgentAttempt(scope.Forward)
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(postgresReplicationBridgeRetirementSnapshot{
		Plan: scope.Plan, Cutover: scope.Cutover, VerifyCandidateRevision: scope.VerifyCandidateRevision,
		Review: scope.Review, Create: scope.Create, Created: scope.Created, CreatedRevision: scope.CreatedRevision,
		AttachRecovery: scope.AttachRecovery, DetachRecovery: scope.DetachRecovery, SlotRecovery: scope.SlotRecovery,
		SlotRetirement: scope.SlotRetirement, SeedStageSlotAbsenceRevision: scope.SeedStageSlotAbsenceRevision,
		SeedHelperSlotReceiptEvidence: scope.SeedHelperSlotReceiptEvidence, SeedHelperRetiredRevision: scope.SeedHelperRetiredRevision,
		StandbyAccessRetiredRevision:      scope.StandbyAccessRetiredRevision,
		StandbyAccessRetiredEvidence:      scope.StandbyAccessRetiredEvidence,
		ProtectedSourceTLSRetiredRevision: scope.ProtectedSourceTLSRetiredRevision,
		ProtectedSourceTLSRetiredEvidence: scope.ProtectedSourceTLSRetiredEvidence,
		SeedRecovery:                      scope.SeedRecovery, WALRecovery: scope.WALRecovery, ProtectedSourceRecovery: scope.ProtectedSourceRecovery,
		WriterFenceRecovery: scope.WriterFenceRecovery,
	})
	if err != nil || len(raw) > postgresReplicationRetirementSnapshotLimit(scope.WriterFenceRecovery) {
		return nil, invalidBackingChangeDelivery()
	}
	return &agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery{
		Scope: &agentpb.BackingChangePostgresReplicationBridgeRetirementScope{
			Forward: forward, ForwardStartedAtUnixNano: scope.Forward.StartedAt.UnixNano(),
			ReplacementHostId: scope.Replacement.HostID, ReplacementAgentId: scope.Replacement.AgentID,
			ReplacementGeneration: scope.Replacement.Generation, Snapshot: raw,
		},
	}, nil
}

func OpenPostgresReplicationBridgeRetirementDelivery(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery,
	authenticated workexecution.Identity,
) (PostgresReplicationBridgeRetirementScope, error) {
	if RejectUnknown(wire) != nil {
		return PostgresReplicationBridgeRetirementScope{}, invalidBackingChangeDelivery()
	}
	return openPostgresReplicationBridgeRetirementScope(wire.GetScope(), authenticated)
}

func openPostgresReplicationBridgeRetirementScope(wire *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	authenticated workexecution.Identity,
) (PostgresReplicationBridgeRetirementScope, error) {
	var zero PostgresReplicationBridgeRetirementScope
	if wire == nil || authenticated != postgresReplicationBridgeRetirementActor(wire) {
		return zero, invalidBackingChangeDelivery()
	}
	forward, err := workexecution.DecodeAgentAttempt(wire.GetForward(), rollbackEchoIdentity(wire.GetForward()))
	if err != nil || wire.GetForwardStartedAtUnixNano() <= 0 {
		return zero, invalidBackingChangeDelivery()
	}
	started := time.Unix(0, wire.GetForwardStartedAtUnixNano()).UTC()
	forward.StartedAt = &started
	var snapshot postgresReplicationBridgeRetirementSnapshot
	if decodeBoundedPostgresCanonical(
		wire.GetSnapshot(),
		&snapshot,
		maximumPostgresReplicationOriginalRetirementRecoverySnapshot,
	) != nil || len(wire.GetSnapshot()) > postgresReplicationRetirementSnapshotLimit(snapshot.WriterFenceRecovery) {
		return zero, invalidBackingChangeDelivery()
	}
	scope := PostgresReplicationBridgeRetirementScope{Forward: forward, Replacement: authenticated,
		Plan: snapshot.Plan, Cutover: snapshot.Cutover, VerifyCandidateRevision: snapshot.VerifyCandidateRevision,
		Review: snapshot.Review, Create: snapshot.Create, Created: snapshot.Created, CreatedRevision: snapshot.CreatedRevision,
		AttachRecovery: snapshot.AttachRecovery, DetachRecovery: snapshot.DetachRecovery, SlotRecovery: snapshot.SlotRecovery,
		SlotRetirement: snapshot.SlotRetirement, SeedStageSlotAbsenceRevision: snapshot.SeedStageSlotAbsenceRevision,
		SeedHelperSlotReceiptEvidence: snapshot.SeedHelperSlotReceiptEvidence, SeedHelperRetiredRevision: snapshot.SeedHelperRetiredRevision,
		StandbyAccessRetiredRevision:      snapshot.StandbyAccessRetiredRevision,
		StandbyAccessRetiredEvidence:      snapshot.StandbyAccessRetiredEvidence,
		ProtectedSourceTLSRetiredRevision: snapshot.ProtectedSourceTLSRetiredRevision,
		ProtectedSourceTLSRetiredEvidence: snapshot.ProtectedSourceTLSRetiredEvidence,
		SeedRecovery:                      snapshot.SeedRecovery, WALRecovery: snapshot.WALRecovery, ProtectedSourceRecovery: snapshot.ProtectedSourceRecovery,
		WriterFenceRecovery: snapshot.WriterFenceRecovery,
	}
	if !validPostgresReplicationBridgeRetirementScope(scope) {
		return zero, invalidBackingChangeDelivery()
	}
	return scope, nil
}

func postgresReplicationRetirementSnapshotLimit(writer *PostgresReplicationWriterFenceRecovery) int {
	if writer == nil {
		return maximumPostgresReplicationBridgeRetirementSnapshot
	}
	if final := writer.VerifyFinalData; final != nil && final.BeforeEnable != nil &&
		final.BeforeEnable.Promotion != nil {
		if shutdown := final.BeforeEnable.Promotion.Shutdown; shutdown != nil && shutdown.Storage != nil &&
			shutdown.Storage.Create != nil {
			if start := shutdown.Storage.Create.Start; start != nil && start.OriginalRetirement != nil {
				return maximumPostgresReplicationOriginalRetirementRecoverySnapshot
			}
		}
	}
	return maximumPostgresReplicationWriterFenceRecoverySnapshot
}

func validPostgresReplicationBridgeRetirementScope(scope PostgresReplicationBridgeRetirementScope) bool {
	forward, actor := scope.Forward, scope.Replacement
	if forward.Validate() != nil || forward.StartedAt == nil ||
		!validPostgresBridgeWireInstant(*forward.StartedAt, forward.AssignedAt, forward.Deadline) ||
		forward.FinishedAt != nil ||
		forward.Direction != workexecution.Forward ||
		forward.Executor.Executor != workexecution.Agent ||
		actor.Validate() != nil ||
		actor.Executor != workexecution.Agent ||
		actor.HostID != forward.Executor.HostID ||
		actor.Generation <= forward.Executor.Generation ||
		scope.Plan.Operation != backingchange.ChangeRuntime ||
		scope.Cutover.Validate(scope.Plan) != nil ||
		scope.Cutover.Pending == nil ||
		scope.VerifyCandidateRevision <= 0 ||
		!scope.Review.matchesPlan(scope.Plan) {
		return false
	}
	_, plan, err := CaptureBackingChangePlan(scope.Plan)
	if err != nil || plan != forward.Input || !validPostgresReplicationProtectedSourceTLSHandoff(scope) ||
		!validPostgresReplicationStandbyAccessHandoff(scope) {
		return false
	}
	if scope.WriterFenceRecovery != nil {
		return validPostgresReplicationWriterFenceRecoveryScope(scope)
	}
	if len(scope.Cutover.Receipts) != 0 {
		return false
	}
	review := scope.Review
	source, err := review.Source.Reference(scope.Plan.PriorRuntime.ID)
	if err != nil || scope.Plan.Mode == backingchange.Direct && review.Source.Target.ServiceID != scope.Plan.Service ||
		scope.Plan.Mode == backingchange.Managed && review.Source.Target.ServiceID == scope.Plan.Service {
		return false
	}
	intent, err := backingchange.NewPostgresReplicationSlotIntent(
		forward,
		*scope.Cutover.Pending,
		source,
		review.SlotNonce,
		review.MaximumRetainedWALBytes,
	)
	if err != nil {
		return false
	}
	if scope.WALRecovery != nil {
		return validPostgresReplicationWALRecoveryScope(scope, intent)
	}
	bridge, err := review.Bridge.Reference(forward, source)
	create := scope.Create
	return err == nil && create.Preflight.Scope == bridge && create.Preflight.Source == source &&
		create.Revision > scope.VerifyCandidateRevision && create.Preflight.Action == backingchange.PostgresReplicationBridgeCreate &&
		create.Preflight.Validate() == nil &&
		validPostgresBridgeWireInstant(create.Preflight.ObservedAt, *forward.StartedAt, forward.Deadline) &&
		validPostgresBridgeWireInstant(create.AdmittedAt, create.Preflight.ObservedAt, forward.Deadline) &&
		validBridgeRetirementInstant(
			create.ExpiresAt,
		) && create.ExpiresAt.After(create.AdmittedAt) && !create.ExpiresAt.After(forward.Deadline) &&
		validPostgresReplicationBridgeRetirementCreatedScope(
			scope,
		) && validPostgresReplicationBridgeAttachRecoveryScope(scope, source) &&
		validPostgresReplicationSlotRecoveryScope(scope, intent)
}

func validPostgresReplicationSlotRecoveryScope(scope PostgresReplicationBridgeRetirementScope,
	intent backingchange.PostgresReplicationSlotIntent,
) bool {
	slot, attach := scope.SlotRecovery, scope.AttachRecovery
	if slot == nil {
		return scope.SlotRetirement == nil && scope.SeedStageSlotAbsenceRevision == 0 &&
			validPostgresReplicationSeedHelperScope(scope, 0)
	}
	if attach == nil || attach.AttachedRevision == 0 || scope.DetachRecovery != nil || slot.Validate() != nil {
		return false
	}
	grant, deadline := slot.Grant, scope.Forward.Deadline
	retirement := scope.SlotRetirement
	return grant.Revision > attach.AttachedRevision && grant.Preflight.Intent == intent &&
		validPostgresBridgeWireInstant(grant.Preflight.ObservedAt, attach.Attached.ObservedAt, deadline) &&
		validPostgresBridgeWireInstant(grant.AdmittedAt, grant.Preflight.ObservedAt, deadline) &&
		(slot.ReceiptRevision == 0 || validPostgresBridgeWireInstant(slot.Receipt.ObservedAt, grant.AdmittedAt, deadline)) &&
		(retirement == nil || retirement.Revision > grant.Revision && retirement.Revision > slot.ReceiptRevision &&
			!retirement.Observed.Absent && retirement.Observed.Validate(*slot, deadline) == nil) &&
		(scope.SeedStageSlotAbsenceRevision == 0 || retirement == nil && scope.SeedStageSlotAbsenceRevision > grant.Revision &&
			scope.SeedStageSlotAbsenceRevision > slot.ReceiptRevision) && validPostgresReplicationSeedHelperScope(scope, slot.ReceiptRevision)
}

func validPostgresReplicationSeedHelperScope(
	scope PostgresReplicationBridgeRetirementScope,
	receiptRevision int64,
) bool {
	if scope.ProtectedSourceRecovery != nil {
		return validPostgresReplicationProtectedSourceRecoveryScope(scope, receiptRevision)
	}
	if scope.SeedRecovery != nil {
		return validPostgresReplicationSeedRecoveryScope(scope, receiptRevision)
	}
	evidence, retired := scope.SeedHelperSlotReceiptEvidence, scope.SeedHelperRetiredRevision
	if receiptRevision == 0 {
		return retired == 0 && evidence == (workexecution.Input{})
	}
	if retired == 0 {
		return evidence.Validate() == nil && evidence.ID == scope.Forward.Input.ID && evidence != scope.Forward.Input &&
			scope.SlotRetirement == nil && scope.SeedStageSlotAbsenceRevision == 0
	}
	return evidence == (workexecution.Input{}) && retired > receiptRevision &&
		(scope.SlotRetirement == nil || scope.SlotRetirement.Revision > retired) &&
		(scope.SeedStageSlotAbsenceRevision == 0 || scope.SeedStageSlotAbsenceRevision > retired)
}

func validPostgresReplicationBridgeAttachRecoveryScope(scope PostgresReplicationBridgeRetirementScope,
	source backingchange.RuntimeGeneration,
) bool {
	recovery := scope.AttachRecovery
	if recovery == nil {
		return scope.DetachRecovery == nil
	}
	attach, forward := recovery.Attach, scope.Forward
	return scope.Create.Replay && recovery.Validate(scope.Created, scope.CreatedRevision) == nil &&
		attach.Preflight.Source == source &&
		validPostgresBridgeWireInstant(attach.Preflight.ObservedAt, scope.Created.ObservedAt, forward.Deadline) &&
		validPostgresBridgeWireInstant(attach.AdmittedAt, attach.Preflight.ObservedAt, forward.Deadline) &&
		validBridgeRetirementInstant(attach.ExpiresAt) &&
		!attach.ExpiresAt.After(forward.Deadline) &&
		(recovery.AttachedRevision == 0 || validPostgresBridgeWireInstant(recovery.Attached.ObservedAt, attach.AdmittedAt, forward.Deadline)) &&
		validPostgresReplicationBridgeDetachRecoveryScope(scope, *recovery)
}

func validPostgresReplicationBridgeDetachRecoveryScope(scope PostgresReplicationBridgeRetirementScope,
	attach PostgresReplicationBridgeAttachRecovery,
) bool {
	detach := scope.DetachRecovery
	return detach == nil || detach.Revision > attach.Attach.Revision && detach.Revision > attach.AttachedRevision &&
		detach.Observed.SourceEndpointID != "" && validBridgeRetirementInstant(detach.Observed.ObservedAt) &&
		detach.Observed.Validate(attach, scope.Created, scope.CreatedRevision) == nil
}

func validPostgresReplicationBridgeRetirementCreatedScope(scope PostgresReplicationBridgeRetirementScope) bool {
	if scope.CreatedRevision == 0 {
		return scope.Created == (backingchange.PostgresReplicationCreatedPrivateBridge{})
	}
	return scope.CreatedRevision > scope.Create.Revision &&
		validPostgresReplicationBridgeRetirementCreated(scope, scope.Created)
}

func validPostgresReplicationBridgeRetirementCreated(scope PostgresReplicationBridgeRetirementScope,
	created backingchange.PostgresReplicationCreatedPrivateBridge,
) bool {
	return created.Validate(scope.Create) == nil && validBridgeRetirementInstant(created.CreatedAt) &&
		validBridgeRetirementInstant(created.ObservedAt)
}

func postgresReplicationBridgeRetirementActor(
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
) workexecution.Identity {
	return workexecution.Identity{
		Executor:   workexecution.Agent,
		HostID:     wire.GetReplacementHostId(),
		AgentID:    wire.GetReplacementAgentId(),
		Generation: wire.GetReplacementGeneration(),
	}
}

func validPostgresReplicationProtectedSourceTLSHandoff(scope PostgresReplicationBridgeRetirementScope) bool {
	revision, evidence := scope.ProtectedSourceTLSRetiredRevision, scope.ProtectedSourceTLSRetiredEvidence
	if revision == 0 {
		return evidence == (workexecution.Input{})
	}
	if scope.ProtectedSourceRecovery != nil || revision <= scope.VerifyCandidateRevision ||
		!validSeedRecoveryEvidence(evidence, scope.Forward.Input) {
		return false
	}
	if wal := scope.WALRecovery; wal != nil {
		return revision < wal.BridgeRetiredRevision && evidence != wal.BridgeRetiredEvidence
	}
	if scope.SlotRecovery == nil {
		return scope.CreatedRevision > 0 && revision > scope.CreatedRevision &&
			(scope.AttachRecovery == nil || revision > scope.AttachRecovery.AttachedRevision) &&
			(scope.DetachRecovery == nil || scope.DetachRecovery.Revision > revision)
	}
	if scope.AttachRecovery == nil || revision <= scope.SlotRecovery.ReceiptRevision ||
		scope.SlotRecovery.ReceiptRevision <= 0 {
		return false
	}
	if seed := scope.SeedRecovery; seed != nil {
		return seed.SeedReceiptRevision > scope.SlotRecovery.ReceiptRevision && revision > seed.SeedReceiptRevision &&
			evidence != seed.SeedReceiptEvidence && seed.StopObservationRevision == 0 &&
			(seed.RemovalCustodyRevision == 0 || seed.RemovalCustodyRevision > revision) &&
			(seed.StageHelperRemovedRevision == 0 || seed.StageHelperRemovedRevision > revision)
	}
	return scope.SeedHelperRetiredRevision > revision
}

func validPostgresReplicationStandbyAccessHandoff(scope PostgresReplicationBridgeRetirementScope) bool {
	revision, proof := scope.StandbyAccessRetiredRevision, scope.StandbyAccessRetiredEvidence
	if revision == 0 {
		return proof == (workexecution.Input{})
	}
	if revision <= scope.VerifyCandidateRevision || !validSeedRecoveryEvidence(proof, scope.Forward.Input) {
		return false
	}
	if protected := scope.ProtectedSourceRecovery; protected != nil {
		return protected.Standby == nil && protected.SourceReceiptRevision > 0 &&
			revision > protected.SourceReceiptRevision && proof != protected.SourceReceiptEvidence &&
			(protected.FileUndo == nil || protected.FileUndo.Revision > revision && protected.FileUndo.Evidence != proof)
	}
	return scope.ProtectedSourceTLSRetiredRevision > revision && proof != scope.ProtectedSourceTLSRetiredEvidence
}

func validPostgresReplicationBridgeRetirementObservation(scope PostgresReplicationBridgeRetirementScope,
	observed backingchange.PostgresReplicationPrivateBridgeRetirementObservation,
) bool {
	created := scope.Created
	return observed.Removed && observed.GrantRevision > scope.CreatedRevision &&
		observed.CreatedReceiptRevision == scope.CreatedRevision &&
		observed.Scope == created.Scope &&
		observed.NetworkID == created.NetworkID &&
		(backingchange.PostgresReplicationPrivateBridgeRetirementPreflight{
			ServingNetworksSHA256: observed.ServingNetworksSHA256, ServingTopologySHA256: observed.ServingTopologySHA256,
			RestartedAt: observed.RestartedAt, ObservedAt: observed.ObservedAt,
		}).MatchesServingNetworks(created) &&
		validBridgeRetirementInstant(observed.ObservedAt) &&
		!observed.ObservedAt.Before(created.ObservedAt)
}

func validBridgeRetirementInstant(at time.Time) bool {
	return at.Location() == time.UTC && postgresRollbackWireInstant(at)
}
