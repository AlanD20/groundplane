package backingchange

import (
	"context"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// ReadVerifiedManagedPostgresAssignmentCandidate reopens the exact committed
// candidate after reconnect. The original placement, grant and final receipt
// are read at the same revision as the assignment. This grants no host effect.
func (repository *Repository) ReadVerifiedManagedPostgresAssignmentCandidate(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
) (
	executionplan.DormantBackingCandidate, error,
) {
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return executionplan.DormantBackingCandidate{}, err
	}
	verified, _, err := repository.readManagedPostgresVerifiedCandidate(ctx, ref, revision, loaded)
	return verified.Observed, err
}

func (repository *Repository) readManagedPostgresVerifiedCandidate(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	loaded snapshot,
) (
	storedManagedPostgresVerifiedCandidate, PreparedReceipt, error,
) {
	if !loaded.view.CurrentExecutor || !loaded.view.ActiveAttempt {
		return storedManagedPostgresVerifiedCandidate{}, PreparedReceipt{}, invalidManagedPostgresCandidateVerification()
	}
	return repository.readSealedManagedPostgresVerifiedCandidate(ctx, ref, revision, loaded)
}

// The sealed candidate can also be reopened under separately checked
// replacement-executor authority. This read grants no host effect.
func (repository *Repository) readSealedManagedPostgresVerifiedCandidate(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	loaded snapshot,
) (
	storedManagedPostgresVerifiedCandidate, PreparedReceipt, error,
) {
	if loaded.view.Attempt.Attempt.StartedAt == nil {
		return storedManagedPostgresVerifiedCandidate{}, PreparedReceipt{}, invalidManagedPostgresCandidateVerification()
	}
	candidate, receipt, err := repository.readManagedPostgresVerifiedHistory(
		ctx,
		ref,
		revision,
		loaded.state,
		loaded.stateRevision,
	)
	if err != nil {
		return storedManagedPostgresVerifiedCandidate{}, PreparedReceipt{}, err
	}
	receipt.Change.Conditions = append(loaded.guards(ref), receipt.Change.Conditions...)
	return candidate, receipt, nil
}

func (repository *Repository) readManagedPostgresVerifiedHistory(ctx context.Context, ref AttemptRef, revision int64,
	state storedState, stateRevision int64,
) (storedManagedPostgresVerifiedCandidate, PreparedReceipt, error) {
	var noCandidate storedManagedPostgresVerifiedCandidate
	var noReceipt PreparedReceipt
	cutover := state.Cutover
	if state.Plan.Mode != change.Managed || state.Attempt == nil || *state.Attempt != ref ||
		len(cutover.Receipts) == 0 {
		return noCandidate, noReceipt, invalidManagedPostgresCandidateVerification()
	}
	witnessKey := managedPostgresVerifiedCandidateKey(ref.WorkID)
	placementKey := managedPostgresDormantCandidateAdmissionKey(ref.WorkID)
	transferKey := managedPostgresCandidateTransferKey(ref.WorkID)
	grantKey, receiptKey := GrantKey(ref.WorkID, 1), ReceiptKey(ref.WorkID, 1)
	values, err := repository.readExact(ctx, revision, witnessKey, placementKey, grantKey, receiptKey, transferKey)
	if err != nil {
		return noCandidate, noReceipt, err
	}
	defer keyvalue.ClearValues(values)
	witness, placement, grant, receipt := values[0], values[1], values[2], values[3]
	if !exactManagedVerifiedCandidateRow(witness) || !exactManagedVerifiedCandidateRow(placement) ||
		!exactManagedVerifiedCandidateRow(grant) || !exactManagedVerifiedCandidateRow(receipt) ||
		witness.ModRevision != receipt.ModRevision || witness.ModRevision > stateRevision ||
		grant.ModRevision >= placement.ModRevision || placement.ModRevision >= receipt.ModRevision {
		return noCandidate, noReceipt, invalidManagedPostgresCandidateVerification()
	}
	observed, err := decode[storedManagedPostgresVerifiedCandidate](
		managedPostgresVerifiedCandidateKind,
		witness,
		witnessKey,
		revision,
	)
	if err != nil || observed.Attempt != ref || observed.GrantRevision != grant.ModRevision ||
		observed.PlacementRevision != placement.ModRevision {
		return noCandidate, noReceipt, invalidManagedPostgresCandidateVerification()
	}
	native := cutover.Receipts[0]
	savedGrant, err := decode[storedGrant](grantKind, grant, grantKey, revision)
	if err != nil || savedGrant != (storedGrant{Attempt: ref, Effect: native.Effect}) {
		return noCandidate, noReceipt, invalidManagedPostgresCandidateVerification()
	}
	savedReceipt, err := decode[storedReceipt](receiptKind, receipt, receiptKey, revision)
	if err != nil ||
		savedReceipt != (storedReceipt{Attempt: ref, Report: Report{GrantRevision: grant.ModRevision, Receipt: native}}) {
		return noCandidate, noReceipt, invalidManagedPostgresCandidateVerification()
	}
	savedPlacement, err := decode[storedManagedPostgresDormantCandidate](
		managedPostgresDormantCandidateAdmissionKind,
		placement,
		placementKey,
		revision,
	)
	if err != nil || savedPlacement.Attempt != ref || savedPlacement.Effect != native.Effect ||
		savedPlacement.GrantRevision != grant.ModRevision ||
		savedPlacement.Preflight.Storage != (change.PostgresStorageIdentity{Device: observed.Observed.DataDevice, Inode: observed.Observed.DataInode}) ||
		!validManagedPostgresVerifiedTransfer(values[4], transferKey, revision, placement.ModRevision, savedPlacement) {
		return noCandidate, noReceipt, invalidManagedPostgresCandidateVerification()
	}
	generation, err := observed.Observed.Generation()
	if err != nil || native.Effect.Step != change.VerifyCandidate || native.Effect.Sequence != 1 ||
		native.Observed != generation || native.Proof != generation.Runtime {
		return noCandidate, noReceipt, invalidManagedPostgresCandidateVerification()
	}
	guards := []keyvalue.Condition{{Key: witnessKey, ModRevision: witness.ModRevision},
		keyvalue.Condition{
			Key:         placementKey,
			ModRevision: placement.ModRevision,
		}, keyvalue.Condition{Key: grantKey, ModRevision: grant.ModRevision},
		keyvalue.Condition{
			Key:         receiptKey,
			ModRevision: receipt.ModRevision,
		}, keyvalue.Condition{Key: transferKey, ModRevision: savedPlacement.TransferRevision}}
	if requiresManagedPostgresPrivateStageRetirement(state.Plan) {
		recorded, err := repository.requireManagedPostgresLogicalDormant(
			ctx,
			ref.WorkID,
			revision,
			placement.ModRevision,
			observed.Observed,
		)
		if err != nil || recorded.Conditions[0].ModRevision >= receipt.ModRevision {
			return noCandidate, noReceipt, invalidManagedPostgresCandidateVerification()
		}
		guards, err = keyvalue.MergeExactGuards(guards, recorded.Conditions)
		if err != nil {
			return noCandidate, noReceipt, err
		}
	}
	return observed, PreparedReceipt{
		Change:         workqueue.Change{Conditions: guards},
		ReplayRevision: receipt.ModRevision,
	}, nil
}

func exactManagedVerifiedCandidateRow(row *keyvalue.KeyValue) bool {
	return row != nil && row.Version == 1 && row.ModRevision > 0
}
