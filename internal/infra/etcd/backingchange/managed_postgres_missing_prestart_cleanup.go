package backingchange

import (
	"context"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

// Missing-primary recovery can retire the exact dormant candidate while the
// original remains absent. A dispatched Start requires a committed
// never-started observation after the original dispatch deadline.
func (repository *Repository) readManagedMissingPreStartGuards(ctx context.Context, ref AttemptRef, revision int64,
	state storedState, stateRevision int64,
) ([]keyvalue.Condition, bool, error) {
	sequence := dormantCleanupCheckpointSequence(state)
	if state.Plan.Mode != change.Managed || state.Plan.PriorAbsence == nil || sequence == 0 {
		return nil, false, conflict("Managed PostgreSQL missing-primary cleanup has no dormant pre-start phase")
	}
	workID, cutover := ref.WorkID, state.Cutover
	startKey := postgresCandidateStartKey(workID)
	keys := []string{startKey, GrantKey(workID, 2), GrantKey(workID, 3), GrantKey(workID, 4), ReceiptKey(workID, 4),
		postgresFenceActionKey(
			workID,
			PostgresFenceDisableRestart,
		), postgresFenceActionKey(workID, PostgresFenceRequestShutdown),
		postgresCandidateEnabledKey(workID), PostgresServingPublicationKey(workID)}
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return nil, false, err
	}
	defer keyvalue.ClearValues(rows)
	guards := []keyvalue.Condition{{Key: startKey}}
	if start := rows[0]; start != nil {
		if sequence != 7 || start.Version != 1 || start.ModRevision <= stateRevision {
			return nil, false, conflict("Managed PostgreSQL missing-primary cleanup has an invalid Start boundary")
		}
		observed, neverStarted, err := repository.readManagedMissingNeverStartedGuard(
			ctx,
			ref,
			revision,
			start.ModRevision,
		)
		if err != nil || !neverStarted {
			return nil, false, err
		}
		guards[0].ModRevision = start.ModRevision
		guards = append(guards, observed)
	}
	for index, row := range rows[1:4] {
		step := index + 2
		var effect *change.Effect
		if len(cutover.Receipts) >= step {
			effect = &cutover.Receipts[step-1].Effect
		} else if cutover.Pending != nil && cutover.Pending.Sequence == uint64(step) {
			effect = cutover.Pending
		}
		key := keys[index+1]
		if effect == nil {
			if row != nil {
				return nil, false, conflict(
					"Managed PostgreSQL missing-primary cleanup found an unexpected cutover grant",
				)
			}
			guards = append(guards, keyvalue.Condition{Key: key})
			continue
		}
		saved, err := decode[storedGrant](grantKind, row, key, revision)
		if err != nil || row.Version != 1 || row.ModRevision > stateRevision ||
			saved != (storedGrant{Attempt: ref, Effect: *effect}) {
			return nil, false, conflict("Managed PostgreSQL missing-primary cleanup lost an exact admitted effect")
		}
		guards = append(guards, keyvalue.Condition{Key: key, ModRevision: row.ModRevision})
	}
	for index, row := range rows[4:] {
		if row != nil {
			return nil, false, conflict(
				"Managed PostgreSQL missing-primary cleanup found a predecessor action or serving effect",
			)
		}
		guards = append(guards, keyvalue.Condition{Key: keys[index+4]})
	}
	if len(cutover.Receipts) >= 2 {
		fence, _, witness, err := readPostgresRestoreEvidence[storedPostgresFenceReceipt](
			ctx,
			repository,
			ref,
			revision,
			cutover.Receipts[1],
			postgresFenceReceiptKey(workID),
			postgresFenceReceiptKind,
		)
		if err != nil || fence.Attempt != ref || fence.Request.Absence == nil || fence.Request.Present != nil ||
			fence.DisabledRevision != 0 || fence.ShutdownRevision != 0 || cutover.Receipts[1].FinalCommit != (workexecution.Input{}) {
			return nil, false, conflict("Managed PostgreSQL missing-primary cleanup lost its protected absence receipt")
		}
		guards, err = keyvalue.MergeExactGuards(guards, witness)
		if err != nil {
			return nil, false, err
		}
	} else {
		guards = append(guards, keyvalue.Condition{Key: ReceiptKey(workID, 2)}, keyvalue.Condition{Key: postgresFenceReceiptKey(workID)})
	}
	if len(cutover.Receipts) >= 3 {
		final, _, witness, err := readPostgresRestoreEvidence[storedPostgresFinalData](
			ctx, repository, ref, revision, cutover.Receipts[2], postgresFinalDataKey(workID), postgresFinalDataKind,
		)
		if err != nil || final.Attempt != ref || final.FenceProof != cutover.Receipts[1].Proof {
			return nil, false, conflict("Managed PostgreSQL missing-primary cleanup lost its final-data boundary")
		}
		guards, err = keyvalue.MergeExactGuards(guards, witness)
		if err != nil {
			return nil, false, err
		}
	} else {
		guards = append(guards, keyvalue.Condition{Key: ReceiptKey(workID, 3)}, keyvalue.Condition{Key: postgresFinalDataKey(workID)})
	}
	return guards, true, nil
}
