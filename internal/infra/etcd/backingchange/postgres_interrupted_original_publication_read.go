package backingchange

import (
	"context"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func (repository *Repository) readOriginalRecoveryRestoralResult(ctx context.Context, view workqueue.View,
	state storedState, stateRevision int64, ref AttemptRef,
) (storedPostgresOriginalRestoral, []keyvalue.Condition, error) {
	var zero storedPostgresOriginalRestoral
	item, cutover := view.Item.Item, state.Cutover
	if state.Attempt == nil || *state.Attempt != ref || cutover.Pending == nil ||
		cutover.Pending.Step != change.EnableCandidate ||
		len(cutover.Receipts) != 3 ||
		state.Plan.PriorRuntime == nil ||
		item.TaskID != ref.TaskID ||
		item.ID != ref.WorkID ||
		item.Phase != workexecution.Settled ||
		item.ActiveAttemptID != "" ||
		item.Cleanup != workexecution.CleanupNone ||
		item.Result == nil ||
		!validRollbackZeroEffectOutcome(item.Outcome) {
		return zero, nil, conflict("PostgreSQL original restoral requires its exact unsuccessful terminal task")
	}
	_, digest, err := executionplan.BackingInstanceRestoreStagingIdentity(
		ref.TaskID,
		ref.AttemptID,
		state.Plan.RecoveryPoint,
	)
	if err != nil {
		return zero, nil, err
	}
	_, policyResult := postgresOriginalRecoveryPolicyKeys(ref)
	key := postgresOriginalRecoveryPublicationKey(ref)
	keys := []string{
		key,
		postgresOriginalRecoveryRetiredKey(ref),
		postgresOriginalRecoveryRunningKey(ref),
		policyResult,
		instanceRestoreSourceIndexKey(digest),
		PostgresServingPublicationKey(ref.WorkID),
	}
	rows, err := repository.readExact(ctx, view.ReadRevision, keys...)
	if err != nil {
		return zero, nil, err
	}
	defer keyvalue.ClearValues(rows)
	result, err := decode[storedPostgresOriginalRestoral](
		postgresOriginalRecoveryPublicationKind,
		rows[0],
		key,
		view.ReadRevision,
	)
	if err != nil || rows[0].Version != 1 || rows[0].ModRevision != view.Item.Revision ||
		result.Attempt != ref || result.Plan != cutover.Plan || result.EnableRevision != stateRevision ||
		result.Outcome != item.Outcome || *item.Result != evidence(rows[0].Value, result.Plan) ||
		!recordcodec.IsCanonicalUTC(result.RecordedAt) || result.RetiredRevision <= stateRevision ||
		result.RunningRevision <= result.RetiredRevision || result.RunningRevision >= rows[0].ModRevision ||
		rows[4] != nil || rows[5] != nil {
		return zero, nil, conflict("PostgreSQL original restoral history differs from terminal work")
	}
	retired, err := decode[storedPostgresOriginalRecoveryRetired](
		postgresOriginalRecoveryRetiredKind,
		rows[1],
		keys[1],
		view.ReadRevision,
	)
	if err != nil || rows[1].Version != 1 || rows[1].ModRevision != result.RetiredRevision || retired.Attempt != ref ||
		retired.Plan != result.Plan {
		return zero, nil, conflict("PostgreSQL original restoral lost candidate exclusion")
	}
	running, err := decode[storedPostgresOriginalRunning](
		postgresOriginalRecoveryRunningKind,
		rows[2],
		keys[2],
		view.ReadRevision,
	)
	if err != nil || rows[2].Version != 1 || rows[2].ModRevision != result.RunningRevision || running.Attempt != ref ||
		running.Plan != result.Plan ||
		running.Report.RetiredRevision != result.RetiredRevision ||
		!running.Report.Primary ||
		!running.Report.CandidateAbsent ||
		running.Report.Original.ContainerID != retired.Readback.Original.ContainerID ||
		running.Report.Original.Storage != retired.Readback.Original.Storage {
		return zero, nil, conflict("PostgreSQL original restoral lost its exact restarted original")
	}
	if result.PolicyRevision > 0 {
		policy, err := decode[storedPostgresOriginalRecoveryPolicy](
			postgresOriginalRecoveryPolicyReceiptKind,
			rows[3],
			keys[3],
			view.ReadRevision,
		)
		if err != nil || rows[3].Version != 1 || rows[3].ModRevision != result.PolicyRevision ||
			result.PolicyRevision <= result.RunningRevision || result.PolicyRevision >= rows[0].ModRevision || policy.Attempt != ref ||
			policy.Report.RunningRevision != result.RunningRevision || policy.Report.Original != running.Report.Original {
			return zero, nil, conflict("PostgreSQL original restoral lost approved restart policy evidence")
		}
	} else if rows[3] != nil || result.PolicyRevision < 0 {
		return zero, nil, conflict("PostgreSQL original restoral restart policy evidence conflicts")
	}
	guards := make([]keyvalue.Condition, len(keys))
	for i, key := range keys {
		guards[i].Key = key
		if row := rows[i]; row != nil {
			guards[i].ModRevision = row.ModRevision
		}
	}
	return result, guards, nil
}
