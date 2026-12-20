package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

type InterruptedPostgresReplicationProtectedSource struct {
	InterruptedPostgresReplicationSeed
	Materials             change.PostgresReplicationProtectedMaterials
	MaterialRevision      int64
	MaterialEvidence      workexecution.Input
	Install               change.PostgresReplicationProtectedSourceInstallGrant
	InstallEvidence       workexecution.Input
	SourceReceipt         change.PostgresReplicationProtectedSourceObservation
	SourceReceiptRevision int64
	SourceReceiptEvidence workexecution.Input
	Observation           change.PostgresReplicationProtectedSourceRecoveryObservation
	ObservationRevision   int64
	ObservationEvidence   workexecution.Input
	ObservationRecordedAt time.Time
	sourceReceipt         PreparedPostgresReplicationProtectedSourceReceipt
}

type postgresReplicationProtectedRecoveryPhase uint8

const (
	postgresReplicationProtectedRecoverySource postgresReplicationProtectedRecoveryPhase = iota
	postgresReplicationProtectedRecoverySeed
	postgresReplicationProtectedRecoveryAdmittedSeedStage
	postgresReplicationProtectedRecoveryBridge
	postgresReplicationProtectedRecoveryWAL
)

// ReadInterruptedPostgresReplicationProtectedSource opens the exact source
// installation and any accepted forward receipt after the original deadline.
// The returned conditions fence replacement and every competing cleanup.
// This scope grants no host effects.
func (repository *Repository) ReadInterruptedPostgresReplicationProtectedSource(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	at time.Time,
) (InterruptedPostgresReplicationProtectedSource, error) {
	var zero InterruptedPostgresReplicationProtectedSource
	interrupted, err := repository.ReadPostgresReplicationInterruption(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	if interrupted.Phase != PostgresReplicationInterruptedVerifyCandidate || interrupted.GrantRevision <= 0 ||
		interrupted.GrantRevision != interrupted.CheckpointRevision || at.Before(interrupted.Forward.Deadline) {
		return zero, invalidPostgresReplicationProtectedSetup()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	return repository.readHistoricalPostgresReplicationProtectedSource(
		ctx,
		ref,
		loaded,
		interrupted,
		at,
		postgresReplicationProtectedRecoverySource,
	)
}

func (repository *Repository) readHistoricalPostgresReplicationProtectedSource(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	interrupted PostgresReplicationInterruption,
	at time.Time,
	phase postgresReplicationProtectedRecoveryPhase,
) (InterruptedPostgresReplicationProtectedSource, error) {
	var zero InterruptedPostgresReplicationProtectedSource
	revision := loaded.view.Work.ReadRevision
	rows, err := repository.readExact(ctx, revision, postgresReplicationStandbyCreateKey(ref.WorkID))
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	standby := rows[0] != nil
	seed, err := repository.readHistoricalPostgresReplicationProtectedSourceSeed(
		ctx,
		ref,
		loaded,
		interrupted,
		at,
		phase,
		standby,
	)
	if err != nil {
		return zero, err
	}
	if standby {
		source, err := repository.readHistoricalPostgresReplicationProtectedSourceForward(ctx, ref, loaded, seed, at)
		if err != nil {
			return zero, err
		}
		return repository.readProtectedSourceAfterStandbyAccessRetirement(ctx, ref, loaded, source, at)
	}
	return repository.readHistoricalPostgresReplicationProtectedSourceFromSeed(ctx, ref, loaded, seed, at)
}

func (repository *Repository) readHistoricalPostgresReplicationProtectedSourceFromSeed(
	ctx context.Context, ref AttemptRef, loaded snapshot, seed InterruptedPostgresReplicationSeed, at time.Time,
) (InterruptedPostgresReplicationProtectedSource, error) {
	result, err := repository.readHistoricalPostgresReplicationProtectedSourceForward(ctx, ref, loaded, seed, at)
	if err != nil {
		return InterruptedPostgresReplicationProtectedSource{}, err
	}
	if err := repository.readInterruptedPostgresReplicationProtectedSourceObservation(ctx, ref, loaded.view.Work.ReadRevision, &result, at); err != nil {
		return InterruptedPostgresReplicationProtectedSource{}, err
	}
	return result, nil
}

func (repository *Repository) readHistoricalPostgresReplicationProtectedSourceForward(
	ctx context.Context, ref AttemptRef, loaded snapshot, seed InterruptedPostgresReplicationSeed, at time.Time,
) (InterruptedPostgresReplicationProtectedSource, error) {
	var zero InterruptedPostgresReplicationProtectedSource
	revision := loaded.view.Work.ReadRevision
	binding := seed.Binding
	deadline := minPostgresReplicationBridgeDeadline(seed.Forward.Deadline, loaded.view.Work.Task.Task.Deadline)
	setup, err := repository.openPostgresReplicationProtectedSetupReview(
		ctx,
		ref,
		revision,
		seed.VerifyCandidateRevision,
		seed.reviewRevision,
		postgresReplicationProtectedSetup{Basis: PostgresReplicationProtectedSetupBasis{
			Plan: seed.Cutover.Plan, CandidateInput: binding.CandidateInput, CandidateVolume: binding.CandidateVolume,
			Source: binding.Source, Bridge: seed.Topology, Attached: seed.Attached, AttachedRevision: seed.AttachedRevision,
			SlotReceipt: binding.SlotReceipt, SlotReceiptRevision: binding.SlotReceiptRevision, Seed: seed.SeedReceipt,
			SeedEvidence: seed.SeedReceiptEvidence, SeedRevision: seed.SeedReceiptRevision,
		}, Guards: seed.Conditions,
			Earliest: laterPostgresReplicationProtectedSetupInstant(
				seed.SeedReceiptRecordedAt,
				seed.attachedRecordedAt,
			),
			Deadline: deadline, AttemptDeadline: seed.Forward.Deadline},
	)
	if err != nil {
		return zero, err
	}
	material, err := repository.preparePostgresReplicationProtectedMaterials(
		ctx, ref, revision, seed.VerifyCandidateRevision, setup, nil, at)
	if err != nil {
		return zero, err
	}
	install, err := repository.preparePostgresReplicationProtectedSourceInstall(
		ctx, ref, revision, seed.VerifyCandidateRevision, material, nil, at)
	if err != nil {
		return zero, err
	}
	receipt, err := repository.preparePostgresReplicationProtectedSourceReceipt(
		ctx, ref, revision, seed.VerifyCandidateRevision, install, nil, at, true)
	if err != nil {
		return zero, err
	}
	if max(install.ReplayRevision, receipt.ReplayRevision) >= seed.executorRevision ||
		receipt.ReplayRevision > 0 && !receipt.RecordedAt.Before(deadline) {
		return zero, invalidPostgresReplicationProtectedSetup()
	}
	seed.Conditions = receipt.Change.Conditions
	result := InterruptedPostgresReplicationProtectedSource{InterruptedPostgresReplicationSeed: seed,
		Materials: material.Materials, MaterialRevision: material.ReplayRevision, MaterialEvidence: material.Evidence,
		Install: change.PostgresReplicationProtectedSourceInstallGrant{
			Revision: install.ReplayRevision, MaterialRevision: material.ReplayRevision, MaterialEvidence: material.Evidence,
			SourceConfig: material.Materials.SourceConfig, AdmittedAt: install.RecordedAt, ExpiresAt: install.ExpiresAt, Replay: true,
		},
		InstallEvidence: install.Evidence, SourceReceipt: receipt.Observation,
		SourceReceiptRevision: receipt.ReplayRevision, SourceReceiptEvidence: receipt.Evidence, sourceReceipt: receipt}
	return result, nil
}

func (repository *Repository) readHistoricalPostgresReplicationProtectedSourceSeed(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	interrupted PostgresReplicationInterruption,
	at time.Time,
	phase postgresReplicationProtectedRecoveryPhase,
	standby bool,
) (InterruptedPostgresReplicationSeed, error) {
	var zero InterruptedPostgresReplicationSeed
	actor := interrupted.Replacement
	excluded := postgresReplicationPreparationAfterProtectedSourceKeys(ref.WorkID)
	if standby {
		// The standby history and its later-effect guards are joined after
		// reopening the immutable original source receipt at this revision.
		excluded = nil
	}
	if phase >= postgresReplicationProtectedRecoveryAdmittedSeedStage {
		excluded = append(
			excluded,
			postgresReplicationSeedHelperRetirementKey(ref.WorkID),
			postgresReplicationSeedHelperRetiredKey(ref.WorkID),
			postgresReplicationSeedStageRetirementKey(ref.WorkID),
			postgresReplicationSeedStageRetiredKey(ref.WorkID),
		)
	} else {
		excluded = append(excluded, postgresReplicationSlotCleanupKeys(ref.WorkID)...)
	}
	if phase < postgresReplicationProtectedRecoveryBridge {
		excluded = append(excluded, postgresReplicationBridgeCleanupKeys(ref.WorkID)...)
	}
	if phase == postgresReplicationProtectedRecoverySource {
		excluded = append(excluded, postgresReplicationAdmittedSeedCustodyKeys(ref.WorkID)...)
		excluded = append(excluded, postgresReplicationSeedRecoveryObservationKey(ref.WorkID, actor))
	}
	if phase < postgresReplicationProtectedRecoveryWAL {
		excluded = append(excluded, postgresReplicationWALRecoveryObservationKey(ref.WorkID, actor),
			postgresReplicationWALUndoKey(ref.WorkID), postgresReplicationWALRestoredKey(ref.WorkID))
	}
	slot, err := repository.readOriginalPostgresReplicationSlotHistory(
		ctx, ref, loaded, actor, loaded.view.ExecutorRevision, at, excluded)
	if err != nil {
		return zero, err
	}
	if slot.ReceiptRevision <= slot.Grant.Revision || slot.ReceiptEvidence.Validate() != nil {
		return zero, invalidPostgresReplicationProtectedSetup()
	}
	slot.Conditions, err = JoinPostgresCredentialReadConditions(interrupted.Conditions, slot.Conditions)
	if err != nil {
		return zero, err
	}
	seed, err := repository.readInterruptedPostgresReplicationSeedLaunch(ctx, ref, loaded, slot, at)
	if err != nil {
		return zero, err
	}
	if seed.SeedReceiptRevision <= seed.LaunchRevision || seed.SeedReceiptEvidence.Validate() != nil {
		return zero, invalidPostgresReplicationProtectedSetup()
	}
	return seed, nil
}
