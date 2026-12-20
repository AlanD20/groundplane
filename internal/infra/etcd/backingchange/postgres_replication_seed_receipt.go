package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresReplicationSeedReceiptKind = "backing-change-postgres-replication-seed-receipt"

type storedPostgresReplicationSeedReceipt struct {
	Attempt                 AttemptRef                            `json:"attempt"`
	VerifyCandidateRevision int64                                 `json:"verify_candidate_revision"`
	Report                  change.PostgresReplicationSeedReceipt `json:"report"`
	RecordedAt              time.Time                             `json:"recorded_at"`
}

type PreparedPostgresReplicationSeedReceipt struct {
	Change         workqueue.Change
	Receipt        change.PostgresReplicationSeedReceipt
	Evidence       workexecution.Input
	RecordedAt     time.Time
	ReplayRevision int64
	Binding        PostgresReplicationSeedBinding
}

func postgresReplicationSeedReceiptKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-seed-receipt"
}

// PreparePostgresReplicationSeedReceipt binds the successful verified seed
// to its retained launch. A nil request looks up an existing receipt and
// carries the live comparison guards without authorizing any Docker effect.
func (repository *Repository) PreparePostgresReplicationSeedReceipt(
	ctx context.Context,
	ref AttemptRef,
	revision, verifyCandidateRevision int64,
	request *change.PostgresReplicationSeedReceipt,
	at time.Time,
) (PreparedPostgresReplicationSeedReceipt, error) {
	var zero PreparedPostgresReplicationSeedReceipt
	binding, err := repository.ReadPostgresReplicationSeedBinding(ctx, ref, revision, verifyCandidateRevision, at)
	if err != nil {
		return zero, err
	}
	key := postgresReplicationSeedReceiptKey(ref.WorkID)
	values, err := repository.readExact(ctx, revision, postgresReplicationSeedLaunchKey(ref.WorkID), key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(values)
	launch, err := preparePostgresReplicationSeedLaunch(
		ref,
		revision,
		verifyCandidateRevision,
		binding,
		values[0],
		nil,
		at,
	)
	if err != nil {
		return zero, err
	}
	if launch.ReplayRevision <= binding.SlotReceiptRevision || len(launch.Change.Mutations) != 0 {
		return zero, invalidPostgresReplicationSlot()
	}
	prepared, err := preparePostgresReplicationSeedReceipt(
		ref,
		revision,
		verifyCandidateRevision,
		binding.Source.Storage,
		launch,
		values[1],
		request,
		at,
	)
	if err != nil {
		return zero, err
	}
	prepared.Binding = binding
	return prepared, nil
}

func preparePostgresReplicationSeedReceipt(
	ref AttemptRef,
	revision, verifyCandidateRevision int64,
	source change.PostgresStorageIdentity,
	launch PreparedPostgresReplicationSeedLaunch,
	existing *keyvalue.KeyValue,
	request *change.PostgresReplicationSeedReceipt,
	at time.Time,
) (PreparedPostgresReplicationSeedReceipt, error) {
	var zero PreparedPostgresReplicationSeedReceipt
	key := postgresReplicationSeedReceiptKey(ref.WorkID)
	row := keyvalue.Condition{Key: key}
	if existing != nil {
		row.ModRevision = existing.ModRevision
	}
	guards, err := keyvalue.MergeExactGuards(launch.Change.Conditions, []keyvalue.Condition{row})
	if err != nil || len(guards)+1 > keyvalue.MaximumOperations {
		return zero, invalidPostgresReplicationSlot()
	}
	prepared := PreparedPostgresReplicationSeedReceipt{Change: workqueue.Change{Conditions: guards}}
	if existing != nil {
		saved, err := decode[storedPostgresReplicationSeedReceipt](
			postgresReplicationSeedReceiptKind,
			existing,
			key,
			revision,
		)
		if err != nil || existing.Version != 1 || existing.ModRevision <= launch.ReplayRevision ||
			saved.Attempt != ref ||
			saved.VerifyCandidateRevision != verifyCandidateRevision ||
			saved.RecordedAt.After(at) ||
			!validPostgresReplicationSeedReceipt(ref, saved.Report, source, launch, saved.RecordedAt) ||
			request != nil && *request != saved.Report {
			return zero, invalidPostgresReplicationSlot()
		}
		prepared.Receipt, prepared.RecordedAt, prepared.ReplayRevision = saved.Report, saved.RecordedAt, existing.ModRevision
		prepared.Evidence = evidence(existing.Value, launch.Launch.CandidateInput)
		return prepared, nil
	}
	if request == nil || !validPostgresReplicationSeedReceipt(ref, *request, source, launch, at) {
		return zero, invalidPostgresReplicationSlot()
	}
	raw, err := encode(postgresReplicationSeedReceiptKind, storedPostgresReplicationSeedReceipt{
		Attempt: ref, VerifyCandidateRevision: verifyCandidateRevision, Report: *request, RecordedAt: at,
	})
	if err != nil {
		return zero, err
	}
	prepared.Change.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}
	prepared.Receipt, prepared.RecordedAt = *request, at
	prepared.Evidence = evidence(raw, launch.Launch.CandidateInput)
	return prepared, nil
}

func validPostgresReplicationSeedReceipt(
	ref AttemptRef,
	receipt change.PostgresReplicationSeedReceipt,
	source change.PostgresStorageIdentity,
	launch PreparedPostgresReplicationSeedLaunch,
	at time.Time,
) bool {
	return receipt.Validate(ref.AttemptID, source) == nil && receipt.LaunchRevision == launch.ReplayRevision &&
		receipt.Launch == launch.Launch &&
		backupruntime.ValidBackupRuntimeInstant(receipt.StartedAt) &&
		backupruntime.ValidBackupRuntimeInstant(receipt.ObservedAt) &&
		backupruntime.ValidBackupRuntimeInstant(at) &&
		receipt.StartedAt.After(launch.RecordedAt) &&
		!receipt.ObservedAt.After(at) &&
		at.Sub(receipt.ObservedAt) <= postgresReplicationSlotObservationAge
}
