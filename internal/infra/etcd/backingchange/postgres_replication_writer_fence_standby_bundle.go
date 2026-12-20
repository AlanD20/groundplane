package backingchange

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func (repository *Repository) readInterruptedWriterFenceStandbyBundle(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	scope *InterruptedPostgresReplicationWriterFence,
	at time.Time,
) error {
	revision := loaded.view.Work.ReadRevision
	review := PostgresReplicationAssignmentSnapshot{PublicationRevision: loaded.state.LockRevision}
	reviewGuards, err := repository.readPostgresReplicationAssignmentReview(ctx, ref, revision, loaded, &review)
	if err != nil {
		return err
	}
	review.Conditions = reviewGuards
	seed, err := repository.readInterruptedWriterFenceStandbySeed(ctx, ref, loaded, *scope, review, at)
	if err != nil {
		return err
	}
	source, err := repository.readHistoricalPostgresReplicationProtectedSourceFromSeed(ctx, ref, loaded, seed, at)
	if err != nil {
		return err
	}
	if source.SourceReceiptRevision <= source.Install.Revision || source.SourceReceiptEvidence.Validate() != nil ||
		source.ObservationRevision != 0 {
		return invalidInterruptedPostgresReplicationWriterFence()
	}
	deadline := minPostgresReplicationBridgeDeadline(scope.Forward.Deadline, loaded.view.Work.Task.Task.Deadline)
	historical, err := repository.readInterruptedPostgresReplicationStandbyHistory(
		ctx,
		ref,
		revision,
		source,
		deadline,
		at,
	)
	if err != nil {
		return err
	}
	verified := scope.Standby.Standby
	approved := source.sourceReceipt.install.Basis
	if historical.Create.Revision != verified.Created.GrantRevision ||
		historical.CreatedRevision != verified.CreatedRevision ||
		historical.Created != verified.Created ||
		historical.CreatedEvidence != verified.CreatedEvidence ||
		historical.Preparation != verified.Preparation ||
		historical.LaunchRevision != verified.Observation.LaunchRevision ||
		historical.StartupRevision != scope.Standby.ObservationRevision ||
		historical.Startup != verified.Observation ||
		historical.StartupEvidence != verified.ObservationEvidence ||
		approved.CandidateInput != verified.CandidateInput ||
		approved.Review.CandidateImage != verified.Preparation.ImageReference {
		return invalidInterruptedPostgresReplicationWriterFence()
	}
	scope.Conditions, err = joinPostgresCredentialReadConditionsWithin(
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm, scope.Conditions, historical.Conditions)
	if err != nil {
		return err
	}
	scope.SlotReview, scope.BridgeReview = review.Slot, review.Bridge
	scope.SlotReceipt, scope.SlotReceiptRevision, scope.SlotReceiptEvidence = seed.Receipt, seed.ReceiptRevision, seed.ReceiptEvidence
	scope.SeedReceipt, scope.StandbyCreate, scope.TLS = seed.SeedReceipt, historical.Create, source.Materials.TLS
	return nil
}
