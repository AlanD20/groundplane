package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

type PostgresReplicationBridgeAttachRecovery struct {
	PostgresReplicationBridgeRetirement
	Replacement           workexecution.Identity
	Attach                change.PostgresReplicationPrivateBridgeGrant
	Attached              change.PostgresReplicationAttachedPrivateBridge
	AttachedRevision      int64
	AttachedEvidence      workexecution.Input
	Observation           change.PostgresReplicationBridgeAttachObservation
	ObservationRevision   int64
	ObservationEvidence   workexecution.Input
	observationActor      workexecution.Identity
	observationStoredAt   time.Time
	seedRetiredActor      workexecution.Identity
	seedRetiredObservedAt time.Time
	seedRetiredRecordedAt time.Time
}

type postgresReplicationBridgeSeedPredecessor struct {
	SlotAbsenceRevision               int64               `json:"slot_absence_revision"`
	SlotAbsenceEvidence               workexecution.Input `json:"slot_absence_evidence"`
	SeedStageRetiredRevision          int64               `json:"seed_stage_retired_revision"`
	SeedStageRetiredEvidence          workexecution.Input `json:"seed_stage_retired_evidence"`
	ProtectedSourceTLSRetiredRevision int64               `json:"protected_source_tls_retired_revision,omitempty"`
	ProtectedSourceTLSRetiredEvidence workexecution.Input `json:"protected_source_tls_retired_evidence,omitzero"`
}

// ReadInterruptedPostgresReplicationBridgeAttach reopens the exact original
// Attach dispatch and any forward receipt after the one-use lease expires.
// The replacement must observe the host separately. This read grants no effects.
func (repository *Repository) ReadInterruptedPostgresReplicationBridgeAttach(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	at time.Time,
) (PostgresReplicationBridgeAttachRecovery, error) {
	var zero PostgresReplicationBridgeAttachRecovery
	interrupted, err := repository.ReadPostgresReplicationInterruption(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	if interrupted.Phase != PostgresReplicationInterruptedVerifyCandidate || interrupted.GrantRevision <= 0 ||
		interrupted.GrantRevision != interrupted.CheckpointRevision {
		return zero, invalidPostgresReplicationBridgeAttachRecovery()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	recovered, err := repository.readPostgresReplicationBridgeAttachHistory(
		ctx,
		ref,
		loaded,
		actor,
		loaded.view.ExecutorRevision,
		at,
		false,
		postgresReplicationProtectedRecoveryBridge,
	)
	if err != nil {
		return zero, err
	}
	recovered.Conditions, err = recovered.joinReplicationCleanupConditions(interrupted.Conditions, recovered.Conditions)
	if err != nil {
		return zero, err
	}
	return recovered, nil
}

func (repository *Repository) readPostgresReplicationBridgeAttachHistory(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	actor workexecution.Identity,
	executorRevision int64,
	at time.Time,
	allowRetirement bool,
	phase postgresReplicationProtectedRecoveryPhase,
) (PostgresReplicationBridgeAttachRecovery, error) {
	var zero PostgresReplicationBridgeAttachRecovery
	action, err := repository.readExact(
		ctx,
		loaded.view.Work.ReadRevision,
		postgresReplicationSlotActionKey(ref.WorkID),
	)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(action)
	if action[0] != nil {
		return repository.readPostgresReplicationBridgeAfterSeedRetirement(
			ctx,
			ref,
			loaded,
			actor,
			executorRevision,
			at,
			allowRetirement,
			phase,
		)
	}
	scope, progress, err := repository.openPostgresReplicationInterruptedBridgeScope(ctx, ref, loaded)
	if err != nil {
		return zero, err
	}
	revision := loaded.view.Work.ReadRevision
	keys := append(progress.Keys[:], postgresReplicationPreparationAfterBridgeKeys(ref.WorkID)...)
	keys = append(keys, postgresReplicationEmptyPreparationKey(ref.WorkID))
	if !allowRetirement {
		keys = append(
			keys,
			postgresReplicationBridgeRetirementKey(ref.WorkID),
			postgresReplicationBridgeRetiredKey(ref.WorkID),
			postgresReplicationBridgeSettlementKey(ref.WorkID),
		)
	}
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	guards := make([]keyvalue.Condition, len(keys))
	previous := scope.VerifyCandidateRevision
	for index, row := range rows {
		guards[index].Key = keys[index]
		if row == nil && index >= 3 {
			continue
		}
		if row == nil || index >= len(progress.Keys) || row.Key != keys[index] || row.Version != 1 ||
			row.ModRevision <= previous || row.ModRevision >= executorRevision {
			return zero, invalidPostgresReplicationBridgeAttachRecovery()
		}
		guards[index].ModRevision = row.ModRevision
		previous = row.ModRevision
	}
	// Only the original Created receipt can precede a forward Attach grant.
	// A Created receipt recovered later for retirement cannot authorize Attach.
	if err := progress.openPostgresReplicationBridgeProgress(rows, revision, at); err != nil {
		return zero, err
	}
	if progress.Attach.Revision <= 0 || !progress.Attach.Replay || at.Before(progress.Attach.ExpiresAt) {
		return zero, invalidPostgresReplicationBridgeAttachRecovery()
	}
	scope.Conditions, err = scope.joinReplicationCleanupConditions(scope.Conditions, guards)
	if err != nil {
		return zero, err
	}
	scope.Create, scope.Created, scope.CreatedRevision = progress.Create, progress.Created, progress.CreatedRevision
	scope.createdRecordedAt, scope.createdEvidence = progress.CreatedRecordedAt, progress.CreatedEvidence
	scope.executorRevision = executorRevision
	recovered := PostgresReplicationBridgeAttachRecovery{
		PostgresReplicationBridgeRetirement: scope, Replacement: actor, Attach: progress.Attach,
		Attached: progress.Attached, AttachedRevision: progress.AttachedRevision, AttachedEvidence: progress.AttachedEvidence,
	}
	if err := repository.readInterruptedPostgresBridgeAttachObservation(ctx, ref, revision, &recovered, at); err != nil {
		return zero, err
	}
	return recovered, nil
}

func (repository *Repository) readPostgresReplicationBridgeAfterSeedRetirement(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	actor workexecution.Identity,
	executorRevision int64,
	at time.Time,
	allowRetirement bool,
	phase postgresReplicationProtectedRecoveryPhase,
) (PostgresReplicationBridgeAttachRecovery, error) {
	var zero PostgresReplicationBridgeAttachRecovery
	// Settlement replay opens the exact saved executor revision rather than
	// attributing the prior cleanup to a newer replacement.
	historical := loaded
	historical.view.ExecutorRevision = executorRevision
	protected, selected, err := repository.readPostgresReplicationSlotAfterProtectedSourceTLS(
		ctx, ref, historical, PostgresReplicationInterruption{Replacement: actor}, at, phase)
	if err != nil {
		return zero, err
	}
	slot := protected.InterruptedPostgresReplicationSlot
	if !selected {
		slot, err = repository.readPostgresReplicationSlotHistory(ctx, ref, loaded, actor, executorRevision, at, true)
		if err != nil {
			return zero, err
		}
	}
	stage := slot.seedStageRetirement
	retiredActor, retiredObservedAt, retiredRecordedAt := stage.Retired.Actor, stage.Retired.Observed.ObservedAt, stage.RecordedAt
	if slot.AdmittedSeed {
		stage.RetiredRevision, stage.RetiredEvidence = slot.SeedStageRetiredRevision, slot.admittedSeedRetiredEvidence
		retiredActor, retiredObservedAt, retiredRecordedAt = slot.admittedSeedRetiredActor, slot.admittedSeedRetiredObservedAt, slot.admittedSeedRetiredRecordedAt
	}
	if slot.SlotAbsenceRevision <= 0 || slot.SlotAbsenceEvidence.Validate() != nil ||
		stage.RetiredRevision <= slot.SlotAbsenceRevision || stage.RetiredEvidence.Validate() != nil {
		return zero, invalidPostgresReplicationBridgeAttachRecovery()
	}
	recovered := PostgresReplicationBridgeAttachRecovery{
		PostgresReplicationBridgeRetirement: slot.PostgresReplicationBridgeRetirement, Replacement: actor,
		Attach: slot.Attach, Attached: slot.Attached, AttachedRevision: slot.AttachedRevision, AttachedEvidence: slot.AttachedEvidence,
		seedRetiredActor: retiredActor, seedRetiredObservedAt: retiredObservedAt, seedRetiredRecordedAt: retiredRecordedAt,
	}
	recovered.seedPredecessor = postgresReplicationBridgeSeedPredecessor{
		SlotAbsenceRevision: slot.SlotAbsenceRevision, SlotAbsenceEvidence: slot.SlotAbsenceEvidence,
		SeedStageRetiredRevision: stage.RetiredRevision, SeedStageRetiredEvidence: stage.RetiredEvidence,
		ProtectedSourceTLSRetiredRevision: slot.ProtectedSourceTLSRetiredRevision,
		ProtectedSourceTLSRetiredEvidence: slot.ProtectedSourceTLSRetiredEvidence,
	}
	revision := loaded.view.Work.ReadRevision
	if !allowRetirement {
		recovered.Conditions, err = repository.requirePostgresReplicationProtectedSetupAbsenceWithin(
			ctx,
			revision,
			recovered.replicationCleanupGuardLimit(),
			recovered.Conditions,
			postgresReplicationBridgeRetirementKey(ref.WorkID),
			postgresReplicationBridgeRetiredKey(ref.WorkID),
			postgresReplicationBridgeSettlementKey(ref.WorkID),
		)
		if err != nil {
			return zero, err
		}
	}
	if err := repository.readInterruptedPostgresBridgeAttachObservation(ctx, ref, revision, &recovered, at); err != nil {
		return zero, err
	}
	return recovered, nil
}

func invalidPostgresReplicationBridgeAttachRecovery() error {
	return conflict(
		"PostgreSQL bridge Attach recovery requires an expired exact Attach grant and no later preparation authority",
	)
}
