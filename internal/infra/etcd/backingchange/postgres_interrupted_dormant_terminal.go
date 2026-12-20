package backingchange

import (
	"context"
	"slices"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func (repository *Repository) readInterruptedDormantCleanupResult(ctx context.Context, view workqueue.View,
	state storedState, stateRevision int64, ref AttemptRef,
) (storedPostgresInterruptedDormantResult, []keyvalue.Condition, error) {
	var zero storedPostgresInterruptedDormantResult
	item, revision := view.Item.Item, view.ReadRevision
	cutover := state.Cutover
	if state.Attempt == nil || *state.Attempt != ref || ref.validate() != nil || ref.WorkID != item.ID ||
		ref.TaskID != item.TaskID ||
		item.Phase != workexecution.Settled ||
		item.Cleanup != workexecution.CleanupNone ||
		item.ActiveAttemptID != "" ||
		!validRollbackZeroEffectOutcome(item.Outcome) ||
		item.Result == nil ||
		state.Plan.Operation != change.RestoreInstance ||
		(state.Plan.Mode != change.Direct && state.Plan.Mode != change.Managed) ||
		dormantCleanupCheckpointSequence(state) == 0 {
		return zero, nil, conflict("PostgreSQL dormant history requires an exact settled pre-fence cleanup")
	}
	resultKey := postgresInterruptedCleanupResultKey(ref)
	results, err := repository.readExact(ctx, revision, resultKey)
	if err != nil {
		return zero, nil, err
	}
	defer keyvalue.ClearValues(results)
	row := results[0]
	result, err := decode[storedPostgresInterruptedDormantResult](
		postgresInterruptedDormantResultKind,
		row,
		resultKey,
		revision,
	)
	if err != nil || row.Version != 1 || row.ModRevision != view.Item.Revision || result.Attempt != ref ||
		result.Plan != cutover.Plan ||
		result.Outcome != item.Outcome ||
		*item.Result != evidence(row.Value, result.Plan) ||
		!recordcodec.IsCanonicalUTC(result.RecordedAt) ||
		result.Replacement.Validate() != nil ||
		result.Replacement.Executor != workexecution.Agent ||
		result.Replacement.HostID != ref.Executor.HostID ||
		result.Replacement.Generation <= ref.Executor.Generation {
		return zero, nil, conflict("PostgreSQL dormant cleanup proof was not committed with terminal work")
	}
	guards, err := repository.readInterruptedDormantCleanupGrantEvidence(ctx, view, state, stateRevision, result)
	if err != nil {
		return zero, nil, err
	}
	return result, append(guards, keyvalue.Condition{Key: resultKey, ModRevision: row.ModRevision}), nil
}

func (repository *Repository) readInterruptedDormantCleanupGrantEvidence(
	ctx context.Context,
	view workqueue.View,
	state storedState,
	stateRevision int64,
	result storedPostgresInterruptedDormantResult,
) ([]keyvalue.Condition, error) {
	ref, revision := result.Attempt, view.ReadRevision
	key := postgresInterruptedDormantCleanupGrantKey(ref, result.Replacement)
	_, digest, err := executionplan.BackingInstanceRestoreStagingIdentity(
		ref.TaskID,
		ref.AttemptID,
		state.Plan.RecoveryPoint,
	)
	if err != nil {
		return nil, err
	}
	var fence keyvalue.Condition
	var missingGuards []keyvalue.Condition
	var missingPhase int64
	var unused bool
	if state.Plan.Mode == change.Managed && state.Plan.PriorAbsence != nil {
		missingGuards, unused, err = repository.readManagedMissingPreStartGuards(
			ctx,
			ref,
			revision,
			state,
			stateRevision,
		)
		missingPhase = stateRevision
	} else {
		fence, unused, err = repository.readUnusedDormantFence(ctx, ref, revision, state, stateRevision)
	}
	if err != nil || !unused {
		return nil, conflict("PostgreSQL dormant cleanup history contains a dispatched fence")
	}
	keys := []string{key, GrantKey(ref.WorkID, 1), CandidateLaunchKey(ref.WorkID), ReceiptKey(ref.WorkID, 1),
		instanceRestoreSourceIndexKey(digest), PostgresServingPublicationKey(ref.WorkID)}
	if fence.Key == "" && missingPhase == 0 {
		keys = append(keys, GrantKey(ref.WorkID, 2))
	}
	if state.Plan.Mode == change.Managed {
		keys = append(keys, managedPostgresEndpointEffectKeys(ref.WorkID)...)
		keys = append(
			keys,
			ReceiptKey(ref.WorkID, 2),
			postgresFenceReceiptKey(ref.WorkID),
			postgresFenceActionKey(
				ref.WorkID,
				PostgresFenceDisableRestart,
			),
			postgresFenceActionKey(ref.WorkID, PostgresFenceRequestShutdown),
		)
	}
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearValues(rows)
	grant, err := decode[storedPostgresInterruptedDormantCleanupGrant](
		postgresInterruptedDormantCleanupGrantKind,
		rows[0],
		key,
		revision,
	)
	verified := state.Cutover.Receipts[0]
	if err != nil || rows[0].Version != 1 || rows[0].ModRevision <= stateRevision ||
		rows[0].ModRevision >= view.Item.Revision ||
		grant.Attempt != ref ||
		grant.Replacement != result.Replacement ||
		grant.ReplacementProcess == [16]byte{} ||
		grant.Plan != result.Plan ||
		grant.UnusedFenceRevision != fence.ModRevision ||
		grant.MissingPhaseRevision != missingPhase ||
		grant.VerifiedProof != verified.Proof ||
		!recordcodec.IsCanonicalUTC(grant.RecordedAt) {
		return nil, conflict("PostgreSQL dormant cleanup history differs from its original pre-fence grant")
	}
	if missingPhase == 0 && fence.Key == "" && grant.VerifiedRevision != stateRevision ||
		fence.Key != "" && grant.VerifiedRevision >= fence.ModRevision {
		return nil, conflict("PostgreSQL dormant cleanup history lost its verified candidate revision")
	}
	for index, row := range rows[4:] {
		if row != nil &&
			!slices.Contains(missingGuards, keyvalue.Condition{Key: keys[4+index], ModRevision: row.ModRevision}) {
			return nil, conflict("PostgreSQL dormant cleanup history contains a later source or cutover effect")
		}
	}
	initial, err := decode[storedGrant](grantKind, rows[1], keys[1], revision)
	if err != nil || rows[1].Version != 1 || rows[1].ModRevision != grant.CandidateGrantRevision ||
		initial != (storedGrant{Attempt: ref, Effect: verified.Effect}) {
		return nil, conflict("PostgreSQL dormant cleanup lost the initial candidate effect")
	}
	var launch agentpb.BackingChangeCandidateLaunch
	if rows[2] == nil || rows[2].Version != 1 || rows[2].ModRevision != grant.LaunchRevision ||
		grant.LaunchRevision <= grant.CandidateGrantRevision ||
		grant.LaunchRevision >= grant.DormantRevision ||
		proto.Unmarshal(rows[2].Value, &launch) != nil ||
		launch.GetPostgres() == nil {
		return nil, conflict("PostgreSQL dormant cleanup lost the original private launch")
	}
	native, err := decode[storedReceipt](receiptKind, rows[3], keys[3], revision)
	if err != nil || rows[3].Version != 1 || rows[3].ModRevision != grant.VerifiedRevision || native.Attempt != ref ||
		native.Report.Receipt != verified || native.Report.GrantRevision != grant.CandidateGrantRevision {
		return nil, conflict("PostgreSQL dormant cleanup lost the verified native receipt")
	}
	dormant, guards, err := repository.readDormantCleanupTerminalCandidate(ctx, view, state, stateRevision, ref, grant)
	if err != nil ||
		!matchesPostgresCandidateCleanupReadback(result.Readback.InterruptedPostgresCandidateReadback, ref, state.Plan,
			grant.CandidateGrantRevision, rows[0].ModRevision, launch.GetContainerId()) ||
		!matchesDormantPostgresRetirement(
			result.Readback,
			dormant,
			grant.VerifiedRevision,
			rows[0].ModRevision,
			grant.RecordedAt,
			result.RecordedAt,
		) {
		return nil, conflict("PostgreSQL dormant cleanup lost the adopted storage and private stage readback")
	}
	if fence.Key != "" {
		guards = append(guards, fence)
	}
	for i, key := range keys {
		guard := keyvalue.Condition{Key: key}
		if rows[i] != nil {
			guard.ModRevision = rows[i].ModRevision
		}
		guards = append(guards, guard)
	}
	return keyvalue.MergeExactGuards(guards, missingGuards)
}

func (repository *Repository) readDormantCleanupTerminalCandidate(
	ctx context.Context,
	view workqueue.View,
	state storedState,
	stateRevision int64,
	ref AttemptRef,
	grant storedPostgresInterruptedDormantCleanupGrant,
) (executionplan.DormantBackingCandidate, []keyvalue.Condition, error) {
	var zero executionplan.DormantBackingCandidate
	revision := view.ReadRevision
	if state.Plan.Mode == change.Direct {
		dormant, err := repository.readRecordedPostgresDormant(
			ctx,
			ref,
			revision,
			grant.CandidateGrantRevision,
			stateRevision,
		)
		if err != nil || dormant.Observation == nil || dormant.ReplayRevision != grant.DormantRevision {
			return zero, nil, conflict("PostgreSQL dormant cleanup lost the recorded adopted candidate")
		}
		return *dormant.Observation, dormant.Change.Conditions, nil
	}
	verified, receipt, err := repository.readManagedPostgresVerifiedHistory(ctx, ref, revision, state, stateRevision)
	if err != nil || verified.GrantRevision != grant.CandidateGrantRevision ||
		verified.PlacementRevision != grant.DormantRevision ||
		receipt.ReplayRevision != grant.VerifiedRevision {
		return zero, nil, invalidManagedPostgresCandidateVerification()
	}
	return verified.Observed, receipt.Change.Conditions, nil
}
