package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

type PostgresReplicationSeedBinding struct {
	SlotReceipt           change.PostgresReplicationSlotReceipt
	SlotReceiptEvidence   workexecution.Input
	SlotReceiptRevision   int64
	SlotReceiptRecordedAt time.Time
	Source                change.PostgresReplicationRuntimePin
	Tools                 postgres16protocol.ManagedReleaseImage
	CandidateInput        workexecution.Input
	CandidateVolume       string
	Conditions            []keyvalue.Condition
}

// ReadPostgresReplicationSeedBinding selects the exact reserved source slot
// and reviewed candidate. Its guards must be joined to a separate one-time
// seed launch. The Agent must recheck the slot and retained WAL before seeding.
func (repository *Repository) ReadPostgresReplicationSeedBinding(
	ctx context.Context,
	ref AttemptRef,
	revision, verifyCandidateRevision int64,
	at time.Time,
) (PostgresReplicationSeedBinding, error) {
	prepared, err := repository.PreparePostgresReplicationSlotReceipt(
		ctx,
		ref,
		revision,
		verifyCandidateRevision,
		nil,
		at,
	)
	if err != nil {
		return PostgresReplicationSeedBinding{}, err
	}
	effect := prepared.Receipt.Intent.Effect
	if prepared.ReplayRevision <= prepared.Receipt.GrantRevision || len(prepared.Change.Mutations) != 0 ||
		effect.Step != change.VerifyCandidate || effect.CandidateInput.Validate() != nil || effect.Target.VolumeID == "" ||
		prepared.Evidence.Validate() != nil {
		return PostgresReplicationSeedBinding{}, invalidPostgresReplicationSlot()
	}
	return PostgresReplicationSeedBinding{SlotReceipt: prepared.Receipt, SlotReceiptEvidence: prepared.Evidence,
		SlotReceiptRevision: prepared.ReplayRevision, SlotReceiptRecordedAt: prepared.RecordedAt, Source: prepared.Review.Source,
		Tools: prepared.Review.SeedTools, CandidateInput: effect.CandidateInput, CandidateVolume: effect.Target.VolumeID,
		Conditions: prepared.Change.Conditions}, nil
}
