package backingchange

import (
	"context"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func isManagedOriginalRecoveryState(state storedState) bool {
	cutover := state.Cutover
	sequence := uint64(len(cutover.Receipts)) * 2
	if cutover.Pending != nil {
		sequence++
	}
	return state.Plan.Mode == change.Managed && state.Plan.PriorRuntime != nil &&
		state.Plan.Operation.ReplacesFromRecoveryPoint() &&
		managedPostgresOriginalRecoveryPhase(cutover, sequence)
}

func (repository *Repository) readManagedOriginalPublication(
	ctx context.Context,
	view workqueue.View,
	state storedState,
	stateRevision int64,
	ref AttemptRef,
) (managedOriginalPublication, []keyvalue.Condition, error) {
	var zero managedOriginalPublication
	item := view.Item.Item
	if !isManagedOriginalRecoveryState(state) || state.Attempt == nil || *state.Attempt != ref ||
		item.ID != ref.WorkID || item.TaskID != ref.TaskID || item.Phase != workexecution.Settled ||
		item.ActiveAttemptID != "" || item.Cleanup != workexecution.CleanupNone ||
		item.Result == nil || !validRollbackZeroEffectOutcome(item.Outcome) {
		return zero, nil, conflict("Managed PostgreSQL original recovery history requires its exact terminal Work")
	}
	_, digest, err := executionplan.BackingInstanceRestoreStagingIdentity(
		ref.TaskID,
		ref.AttemptID,
		state.Plan.RecoveryPoint,
	)
	if err != nil {
		return zero, nil, err
	}
	_, policyKey := managedOriginalPolicyKeys(ref)
	proofKey := managedOriginalPublicationKey(ref)
	keys := []string{
		proofKey,
		managedOriginalRetiredKey(ref),
		managedOriginalRestartKey(ref),
		managedOriginalRunningKey(ref),
		policyKey,
		backingrecords.ManagedPostgresRecoveryKey(
			state.Plan.BackingProject,
			ref.TaskID,
		),
		instanceRestoreSourceIndexKey(digest),
		PostgresServingPublicationKey(ref.WorkID),
		postgresCandidateStartKey(ref.WorkID),
	}
	revision := view.ReadRevision
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return zero, nil, err
	}
	defer keyvalue.ClearValues(rows)
	saved, err := decode[managedOriginalPublication](managedOriginalPublicationKind, rows[0], proofKey, revision)
	if err != nil || rows[0].Version != 1 || rows[0].ModRevision != view.Item.Revision ||
		saved.Attempt != ref || saved.Plan != state.Cutover.Plan || saved.PhaseRevision != stateRevision ||
		saved.Outcome != item.Outcome || *item.Result != evidence(rows[0].Value, saved.Plan) ||
		!recordcodec.IsCanonicalUTC(saved.RecordedAt) || saved.RetiredRevision <= stateRevision ||
		saved.StartRevision <= saved.RetiredRevision || saved.RunningRevision <= saved.StartRevision ||
		saved.PolicyRevision <= saved.RunningRevision || saved.PolicyRevision >= rows[0].ModRevision {
		return zero, nil, conflict("Managed PostgreSQL recovery history differs from the original publication")
	}
	exact := []int64{
		saved.RetiredRevision,
		saved.StartRevision,
		saved.RunningRevision,
		saved.PolicyRevision,
		view.Item.Revision,
	}
	for index, expected := range exact {
		row := rows[index+1]
		if row == nil || row.Version != 1 || row.ModRevision != expected {
			return zero, nil, conflict("Managed PostgreSQL recovery history lost an exact native receipt")
		}
	}
	for _, row := range rows[6:] {
		if row != nil {
			return zero, nil, conflict(
				"Managed PostgreSQL recovery history contains a conflicting candidate effect or source stage",
			)
		}
	}
	if policy, err := decode[managedOriginalPolicyReceipt](managedOriginalPolicyReceiptKind, rows[4], policyKey, revision); err != nil ||
		policy.Attempt != ref ||
		policy.Report.Observed.RunningRevision != saved.RunningRevision ||
		saved.PolicyProof != evidence(rows[4].Value, saved.Plan) ||
		policy.RecordedAt.After(saved.RecordedAt) {
		return zero, nil, conflict("Managed PostgreSQL recovery history lost the accepted restart-policy proof")
	}
	guards := make([]keyvalue.Condition, len(keys))
	for index, key := range keys {
		guards[index] = keyvalue.Condition{Key: key, ModRevision: rollbackOptionalRevision(rows[index])}
	}
	return saved, guards, nil
}
