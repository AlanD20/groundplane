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

const postgresReplicationSlotReceiptKind = "backing-change-postgres-replication-slot-receipt"

type storedPostgresReplicationSlotReceipt struct {
	Attempt                 AttemptRef                            `json:"attempt"`
	VerifyCandidateRevision int64                                 `json:"verify_candidate_revision"`
	Report                  change.PostgresReplicationSlotReceipt `json:"report"`
	RecordedAt              time.Time                             `json:"recorded_at"`
}

type PreparedPostgresReplicationSlotReceipt struct {
	Change         workqueue.Change
	Receipt        change.PostgresReplicationSlotReceipt
	Review         PostgresReplicationSlotReview
	Evidence       workexecution.Input
	RecordedAt     time.Time
	ReplayRevision int64
}

func postgresReplicationSlotReceiptKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-slot-receipt"
}

// PreparePostgresReplicationSlotReceipt records exactly one readback of the
// admitted slot. Nil is lookup-only. Neither path authorizes a SQL mutation.
func (repository *Repository) PreparePostgresReplicationSlotReceipt(
	ctx context.Context,
	ref AttemptRef,
	revision, verifyCandidateRevision int64,
	request *change.PostgresReplicationSlotReceipt,
	at time.Time,
) (PreparedPostgresReplicationSlotReceipt, error) {
	var zero PreparedPostgresReplicationSlotReceipt
	action, err := repository.PreparePostgresReplicationSlotAdmission(
		ctx,
		ref,
		revision,
		verifyCandidateRevision,
		nil,
		at,
	)
	if err != nil {
		return zero, err
	}
	if action.ReplayRevision <= verifyCandidateRevision || len(action.Change.Mutations) != 0 {
		return zero, invalidPostgresReplicationSlot()
	}
	key := postgresReplicationSlotReceiptKey(ref.WorkID)
	values, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(values)
	prepared, err := preparePostgresReplicationSlotReceipt(
		ref,
		revision,
		verifyCandidateRevision,
		action,
		values[0],
		request,
		at,
	)
	if err != nil {
		return zero, err
	}
	prepared.Review = action.Review
	return prepared, nil
}

func preparePostgresReplicationSlotReceipt(
	ref AttemptRef,
	revision, verifyCandidateRevision int64,
	action PreparedPostgresReplicationSlotAdmission,
	existing *keyvalue.KeyValue,
	request *change.PostgresReplicationSlotReceipt,
	at time.Time,
) (PreparedPostgresReplicationSlotReceipt, error) {
	var zero PreparedPostgresReplicationSlotReceipt
	key := postgresReplicationSlotReceiptKey(ref.WorkID)
	row := keyvalue.Condition{Key: key}
	if existing != nil {
		row.ModRevision = existing.ModRevision
	}
	guards, err := keyvalue.MergeExactGuards(action.Change.Conditions, []keyvalue.Condition{row})
	if err != nil || len(guards)+1 > keyvalue.MaximumOperations {
		return zero, invalidPostgresReplicationSlot()
	}
	grant := change.PostgresReplicationSlotGrant{
		Preflight:  action.Preflight,
		Revision:   action.ReplayRevision,
		AdmittedAt: action.RecordedAt,
		Replay:     true,
	}
	prepared := workqueue.Change{Conditions: guards}
	if existing != nil {
		saved, err := decode[storedPostgresReplicationSlotReceipt](
			postgresReplicationSlotReceiptKind,
			existing,
			key,
			revision,
		)
		if err != nil || existing.Version != 1 || existing.ModRevision <= grant.Revision || saved.Attempt != ref ||
			saved.VerifyCandidateRevision != verifyCandidateRevision || saved.RecordedAt.After(at) ||
			!validPostgresReplicationSlotReceipt(
				saved.Report,
				grant,
				saved.RecordedAt,
			) || request != nil && *request != saved.Report {
			return zero, invalidPostgresReplicationSlot()
		}
		return PreparedPostgresReplicationSlotReceipt{Change: prepared, Receipt: saved.Report,
			Evidence: evidence(existing.Value, grant.Preflight.Intent.Effect.Plan), RecordedAt: saved.RecordedAt,
			ReplayRevision: existing.ModRevision}, nil
	}
	if request == nil || !validPostgresReplicationSlotReceipt(*request, grant, at) {
		return zero, invalidPostgresReplicationSlot()
	}
	raw, err := encode(postgresReplicationSlotReceiptKind, storedPostgresReplicationSlotReceipt{
		Attempt: ref, VerifyCandidateRevision: verifyCandidateRevision, Report: *request, RecordedAt: at,
	})
	if err != nil {
		return zero, err
	}
	prepared.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}
	return PreparedPostgresReplicationSlotReceipt{Change: prepared, Receipt: *request,
		Evidence: evidence(raw, grant.Preflight.Intent.Effect.Plan), RecordedAt: at}, nil
}

func validPostgresReplicationSlotReceipt(
	receipt change.PostgresReplicationSlotReceipt,
	grant change.PostgresReplicationSlotGrant,
	at time.Time,
) bool {
	return receipt.Validate(grant) == nil && backupruntime.ValidBackupRuntimeInstant(receipt.ObservedAt) &&
		backupruntime.ValidBackupRuntimeInstant(at) && !receipt.ObservedAt.After(at) &&
		at.Sub(receipt.ObservedAt) <= postgresReplicationSlotObservationAge
}
