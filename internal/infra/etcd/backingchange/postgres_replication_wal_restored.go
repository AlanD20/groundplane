package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresReplicationWALRestoredKind = "backing-change-postgres-replication-wal-restored"

type storedPostgresReplicationWALRestored struct {
	Forward                 AttemptRef                            `json:"forward"`
	ExecutorRevision        int64                                 `json:"executor_revision"`
	VerifyCandidateRevision int64                                 `json:"verify_candidate_revision"`
	UndoEvidence            workexecution.Input                   `json:"undo_evidence"`
	BridgeRetiredRevision   int64                                 `json:"bridge_retired_revision,omitempty"`
	BridgeRetiredEvidence   workexecution.Input                   `json:"bridge_retired_evidence,omitzero"`
	Restored                change.PostgresReplicationWALRestored `json:"restored"`
	Outcome                 workexecution.Outcome                 `json:"outcome"`
	RecordedAt              time.Time                             `json:"recorded_at"`
}

func postgresReplicationWALRestoredKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-wal-restored"
}

type PreparedInterruptedPostgresReplicationWALRestored struct {
	Change         workqueue.Change
	Scope          InterruptedPostgresReplicationWALUndo
	Restored       change.PostgresReplicationWALRestored
	Evidence       workexecution.Input
	ReplayRevision int64
}

// PrepareInterruptedPostgresReplicationWALRestored commits the verified
// former file, the terminal Work outcome, and lock release together.
func (repository *Repository) PrepareInterruptedPostgresReplicationWALRestored(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	restored change.PostgresReplicationWALRestored,
	at time.Time,
) (PreparedInterruptedPostgresReplicationWALRestored, error) {
	var zero PreparedInterruptedPostgresReplicationWALRestored
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	if loaded.view.Attempt.Attempt.FinishedAt != nil {
		return repository.replayInterruptedPostgresReplicationWALRestored(ctx, ref, loaded, actor, restored, at)
	}
	scope, err := repository.ReadInterruptedPostgresReplicationWALUndo(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	if scope.Undo.Revision == 0 || !validInterruptedPostgresReplicationWALRestored(scope.Undo, actor, restored, at) {
		return zero, invalidPostgresReplicationWALUndo()
	}
	completed, err := repository.prepareInterruptedPostgresReplicationWALSettlement(
		ctx,
		ref,
		loaded,
		scope,
		restored,
		at,
	)
	if err != nil {
		return zero, err
	}
	return completed, nil
}

func validInterruptedPostgresReplicationWALRestored(
	grant change.PostgresReplicationWALUndoGrant,
	actor workexecution.Identity,
	restored change.PostgresReplicationWALRestored,
	at time.Time,
) bool {
	return restored.Validate(grant, actor) == nil &&
		freshPostgresReplicationStandbyObservation(restored.ObservedAt, grant.AdmittedAt, at)
}

func (repository *Repository) prepareInterruptedPostgresReplicationWALSettlement(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	scope InterruptedPostgresReplicationWALUndo,
	restored change.PostgresReplicationWALRestored,
	at time.Time,
) (PreparedInterruptedPostgresReplicationWALRestored, error) {
	var zero PreparedInterruptedPostgresReplicationWALRestored
	completion, err := repository.work.ReadInterruptedBackingPreparationAt(ctx, loaded.view)
	if err != nil {
		return zero, err
	}
	outcome := workexecution.Failed
	if stop := loaded.view.Work.Task.Task.Stop; stop != nil {
		outcome = stop.Outcome
	} else if loaded.view.Work.Item.Item.ForwardRevoked {
		outcome = workexecution.Superseded
	}
	raw, err := encode(postgresReplicationWALRestoredKind, storedPostgresReplicationWALRestored{Forward: ref,
		ExecutorRevision: loaded.view.ExecutorRevision, VerifyCandidateRevision: scope.VerifyCandidateRevision,
		UndoEvidence: scope.UndoEvidence, Restored: restored, Outcome: outcome, RecordedAt: at,
		BridgeRetiredRevision: scope.BridgeRetiredRevision, BridgeRetiredEvidence: scope.BridgeRetiredEvidence})
	if err != nil {
		return zero, err
	}
	defer clear(raw)
	proof := evidence(raw, scope.Cutover.Plan)
	completion.At = at
	completion.Result = workexecution.Completion{Outcome: outcome, Evidence: proof, EffectsSettled: true}
	settled, err := workqueue.PrepareCompletion(completion)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(settled.Mutations)
	protected := scope.ProtectedSourceTLSRetiredRevision > 0
	locks, err := repository.preparePostgresReplicationCleanupLockRelease(ctx, loaded, scope.Conditions, protected)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(locks.Mutations)
	release, err := repository.preparePostgresReplicationReviewedBridgeRelease(ctx, loaded)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(release.Mutations)
	result, err := workqueue.JoinChanges(settled, locks, release, workqueue.Change{
		Mutations: []keyvalue.Mutation{
			{Type: keyvalue.MutationPut, Key: postgresReplicationWALRestoredKey(ref.WorkID), Value: raw},
		},
	})
	if err != nil {
		return zero, err
	}
	if err := repository.validatePostgresReplicationCleanupBounds(ctx, result, protected); err != nil {
		return zero, err
	}
	result.Mutations = keyvalue.CloneMutations(result.Mutations)
	return PreparedInterruptedPostgresReplicationWALRestored{
		Change:   result,
		Scope:    scope,
		Restored: restored,
		Evidence: proof,
	}, nil
}

func (repository *Repository) replayInterruptedPostgresReplicationWALRestored(ctx context.Context, ref AttemptRef,
	loaded snapshot, actor workexecution.Identity, restored change.PostgresReplicationWALRestored, at time.Time,
) (PreparedInterruptedPostgresReplicationWALRestored, error) {
	var zero PreparedInterruptedPostgresReplicationWALRestored
	if !recordcodec.IsCanonicalUTC(at) || restored.Actor != actor || loaded.view.CurrentExecutor {
		return zero, invalidPostgresReplicationWALUndo()
	}
	current := workqueue.ExecutorKey(actor)
	rows, err := repository.readExact(ctx, loaded.view.Work.ReadRevision, current)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	if _, err := openPostgresCleanupExecutor(rows[0], current, loaded.view.ExecutorRevision, actor); err != nil {
		return zero, err
	}
	result, err := repository.readInterruptedPostgresReplicationWALRestored(ctx, ref, loaded)
	if err != nil {
		return zero, err
	}
	if result.Restored != restored || at.Before(*loaded.view.Attempt.Attempt.FinishedAt) {
		return zero, invalidPostgresReplicationWALUndo()
	}
	result.Change.Conditions, err = result.Scope.joinReplicationCleanupConditions(result.Change.Conditions,
		[]keyvalue.Condition{{Key: current, ModRevision: loaded.view.ExecutorRevision}})
	return result, err
}

func (repository *Repository) readInterruptedPostgresReplicationWALRestored(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
) (PreparedInterruptedPostgresReplicationWALRestored, error) {
	var zero PreparedInterruptedPostgresReplicationWALRestored
	attempt, item := loaded.view.Attempt.Attempt, loaded.view.Work.Item.Item
	if !isPostgresReplicationEmptyPreparationBoundary(loaded) || attempt.FinishedAt == nil || attempt.Result == nil ||
		!validRollbackZeroEffectOutcome(
			attempt.Outcome,
		) || item.Phase != workexecution.Settled || item.ActiveAttemptID != "" ||
		item.Cleanup != workexecution.CleanupNone || item.Outcome != attempt.Outcome || item.Result == nil ||
		*item.Result != *attempt.Result || loaded.view.Attempt.Revision != loaded.view.Work.Item.Revision {
		return zero, invalidPostgresReplicationWALUndo()
	}
	revision := loaded.view.Work.ReadRevision
	key, undoKey := postgresReplicationWALRestoredKey(ref.WorkID), postgresReplicationWALUndoKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key, undoKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	saved, err := decode[storedPostgresReplicationWALRestored](
		postgresReplicationWALRestoredKind,
		rows[0],
		key,
		revision,
	)
	if err != nil || rows[0].Version != 1 || rows[0].ModRevision != loaded.view.Attempt.Revision ||
		saved.Forward != ref ||
		saved.VerifyCandidateRevision != loaded.stateRevision ||
		saved.ExecutorRevision >= rows[0].ModRevision ||
		saved.Outcome != attempt.Outcome ||
		!recordcodec.IsCanonicalUTC(saved.RecordedAt) ||
		!saved.RecordedAt.Equal(*attempt.FinishedAt) ||
		!validBridgeRetirementActor(ref.Executor, saved.Restored.Actor, saved.Restored.Actor) ||
		*attempt.Result != evidence(rows[0].Value, loaded.state.Cutover.Plan) {
		return zero, invalidPostgresReplicationWALUndo()
	}
	historical := loaded
	historical.view.ExecutorRevision = saved.ExecutorRevision
	review, history, err := repository.readInterruptedPostgresReplicationWALHistory(
		ctx,
		ref,
		historical,
		saved.Restored.Actor,
		loaded.guards(ref),
		saved.RecordedAt,
	)
	if err != nil {
		return zero, err
	}
	if saved.BridgeRetiredRevision != history.BridgeRetiredRevision ||
		saved.BridgeRetiredEvidence != history.BridgeRetiredEvidence {
		return zero, invalidPostgresReplicationWALUndo()
	}
	forward := review.Forward
	forward.FinishedAt, forward.Outcome, forward.Result = nil, "", nil
	wal := InterruptedPostgresReplicationWAL{
		Forward:                                 forward,
		Replacement:                             saved.Restored.Actor,
		Plan:                                    review.Plan,
		Cutover:                                 review.Cutover,
		Slot:                                    review.Slot,
		Topology:                                review.Topology,
		VerifyCandidateRevision:                 review.VerifyCandidateRevision,
		Grant:                                   history.Grant,
		GrantEvidence:                           history.GrantEvidence,
		Installed:                               history.Installed,
		InstalledRevision:                       history.InstalledRevision,
		InstalledEvidence:                       history.InstalledEvidence,
		BridgeRetiredRevision:                   history.BridgeRetiredRevision,
		BridgeRetiredEvidence:                   history.BridgeRetiredEvidence,
		ProtectedSourceTLSRetiredRevision:       review.ProtectedSourceTLSRetiredRevision,
		postgresReplicationStandbyAccessHandoff: review.postgresReplicationStandbyAccessHandoff,
		ProtectedSourceTLSRetiredEvidence:       review.ProtectedSourceTLSRetiredEvidence,
		Conditions:                              history.Guards,
		executorRevision:                        saved.ExecutorRevision,
		bridgeRetiredAt:                         history.BridgeRetiredAt,
	}
	scope, err := repository.openInterruptedPostgresReplicationWALUndo(
		ctx,
		ref,
		revision,
		wal,
		rows[1],
		saved.RecordedAt,
	)
	if err != nil {
		return zero, err
	}
	if saved.UndoEvidence != scope.UndoEvidence ||
		!validInterruptedPostgresReplicationWALRestored(scope.Undo, saved.Restored.Actor,
			saved.Restored, saved.RecordedAt) {
		return zero, invalidPostgresReplicationWALUndo()
	}
	guards, err := scope.joinReplicationCleanupConditions(
		scope.Conditions,
		[]keyvalue.Condition{{Key: key, ModRevision: rows[0].ModRevision}},
	)
	if err != nil {
		return zero, err
	}
	return PreparedInterruptedPostgresReplicationWALRestored{Change: workqueue.Change{Conditions: guards}, Scope: scope,
		Restored: saved.Restored, Evidence: *attempt.Result, ReplayRevision: rows[0].ModRevision}, nil
}
