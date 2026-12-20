package backingchange

import (
	"context"
	"slices"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

type postgresReplayTransitionSeal struct {
	ref      AttemptRef
	effect   change.Effect
	evidence workexecution.Input
	minimum  int64
	replay   int64
	guards   []keyvalue.Condition
	digests  []workexecution.Input
	report   change.PostgresReplicationVerifyFinalDataRecoveryProof
}

func sealPostgresReplayTransition(
	ref AttemptRef,
	prepared workqueue.Change,
	effect change.Effect,
	proof workexecution.Input,
	replay, minimum int64,
) postgresReplayTransitionSeal {
	seal := postgresReplayTransitionSeal{ref: ref, effect: effect, evidence: proof, minimum: minimum, replay: replay,
		guards: slices.Clone(prepared.Conditions)}
	for _, mutation := range prepared.Mutations {
		seal.digests = append(seal.digests, evidence(mutation.Value, effect.Plan))
	}
	return seal
}

// CommitInterruptedPostgresReplicationReplayGrant admits exactly the read-only
// step, or confirms a historical admission under the replacement's session.
func (repository *Repository) CommitInterruptedPostgresReplicationReplayGrant(ctx context.Context,
	prepared PreparedInterruptedPostgresReplicationReplayGrant, session []keyvalue.Condition,
) (int64, error) {
	defer keyvalue.ClearMutationValues(prepared.Change.Mutations)
	seal := prepared.seal
	if prepared.Effect != seal.effect || prepared.Evidence != seal.evidence || prepared.ReplayRevision != seal.replay {
		return 0, invalidInterruptedPostgresReplicationReplay()
	}
	return repository.commitInterruptedReplayTransition(
		ctx,
		prepared.Change,
		seal,
		session,
		GrantKey(seal.ref.WorkID, 3),
	)
}

// CommitInterruptedPostgresReplicationReplay seals the ordinary receipt and
// typed replay proof atomically, retaining all ownership and later guards.
func (repository *Repository) CommitInterruptedPostgresReplicationReplay(ctx context.Context,
	prepared PreparedInterruptedPostgresReplicationReplay, session []keyvalue.Condition,
) (int64, error) {
	defer keyvalue.ClearMutationValues(prepared.Change.Mutations)
	seal := prepared.seal
	if prepared.Receipt != (change.Receipt{Effect: seal.effect, Observed: seal.effect.Target, Proof: seal.evidence}) ||
		prepared.Evidence != seal.evidence || prepared.ReplayRevision != seal.replay || !prepared.Report.Equal(seal.report) {
		return 0, invalidInterruptedPostgresReplicationReplay()
	}
	return repository.commitInterruptedReplayTransition(ctx, prepared.Change, seal, session,
		ReceiptKey(seal.ref.WorkID, 3), postgresReplicationReplayKey(seal.ref.WorkID))
}

func (repository *Repository) commitInterruptedReplayTransition(ctx context.Context, prepared workqueue.Change,
	seal postgresReplayTransitionSeal, session []keyvalue.Condition, eventKeys ...string,
) (int64, error) {
	if seal.ref.validate() != nil || seal.minimum <= 0 || seal.effect.Step != change.VerifyFinalData ||
		seal.effect.Sequence != 3 ||
		seal.evidence.Validate() != nil ||
		!slices.Equal(prepared.Conditions, seal.guards) ||
		len(prepared.Mutations) != len(seal.digests) {
		return 0, invalidInterruptedPostgresReplicationReplay()
	}
	guards, err := joinPostgresCredentialReadConditionsWithin(keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		prepared.Conditions, session)
	if err != nil {
		return 0, err
	}
	if seal.replay > 0 {
		if seal.replay <= seal.minimum || len(prepared.Mutations) != 0 {
			return 0, invalidInterruptedPostgresReplicationReplay()
		}
		if err := repository.confirmGrantReplay(
			ctx,
			guards,
			keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		); err != nil {
			return 0, err
		}
		return seal.replay, nil
	}
	keys := append([]string{workqueue.CheckpointKey(seal.ref.AttemptID), StateKey(seal.ref.WorkID)}, eventKeys...)
	if len(prepared.Mutations) != len(keys) {
		return 0, invalidInterruptedPostgresReplicationReplay()
	}
	for index, mutation := range prepared.Mutations {
		if mutation.Type != keyvalue.MutationPut || mutation.Prefix || mutation.Key != keys[index] ||
			evidence(mutation.Value, seal.effect.Plan) != seal.digests[index] {
			return 0, invalidInterruptedPostgresReplicationReplay()
		}
	}
	prepared.Conditions = guards
	result, err := repository.commitPostgresServingPublication(ctx, prepared, nil)
	keyvalue.ClearValues(result.FailureReads)
	if err != nil {
		return 0, err
	}
	if !result.Succeeded || result.Revision <= seal.minimum {
		return 0, invalidInterruptedPostgresReplicationReplay()
	}
	return result.Revision, nil
}

func (repository *Repository) replayInterruptedPostgresReplicationReplay(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity, row *keyvalue.KeyValue,
	report change.PostgresReplicationVerifyFinalDataRecoveryProof, at time.Time,
) (PreparedInterruptedPostgresReplicationReplay, error) {
	var zero PreparedInterruptedPostgresReplicationReplay
	saved, err := decode[storedPostgresReplicationReplay](
		postgresReplicationReplayKind,
		row,
		postgresReplicationReplayKey(ref.WorkID),
		revision,
	)
	if err != nil || row.Version != 1 || saved.Attempt != ref || saved.Recovery == nil ||
		saved.Recovery.Actor != actor ||
		!saved.recoveredReport().Equal(report) {
		return zero, invalidInterruptedPostgresReplicationReplay()
	}
	interrupted, err := repository.ReadPostgresReplicationInterruption(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	if interrupted.Phase != PostgresReplicationInterruptedEnableCandidate ||
		interrupted.ReceiptRevision != row.ModRevision ||
		interrupted.ReceiptRevision != interrupted.CheckpointRevision {
		return zero, invalidInterruptedPostgresReplicationReplay()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	scope, err := repository.readInterruptedPostgresReplayCutoff(ctx, ref, loaded, actor, at)
	if err != nil {
		return zero, err
	}
	checkpoint := loaded.view.Checkpoint.Record
	if checkpoint == nil || checkpoint.Sequence != 6 ||
		checkpoint.StageID != stageID(loaded.view.Work.Task.Task, change.VerifyFinalData) ||
		!checkpoint.RecordedAt.Equal(saved.RecordedAt) ||
		saved.GrantRevision <= scope.CutoffRevision ||
		saved.Recovery.ExecutorRevision <= 0 ||
		saved.Recovery.ExecutorRevision > loaded.view.ExecutorRevision ||
		saved.Recovery.ExecutorRevision >= row.ModRevision ||
		saved.GrantRevision >= row.ModRevision ||
		!freshPostgresReplicationStandbyObservation(
			report.ObservedAt,
			interrupted.Forward.Deadline,
			saved.RecordedAt,
		) ||
		report.Validate(
			scope.WriterFence.Plan,
			scope.Stage,
			scope.Cutoff.Cutoff,
			scope.CutoffRevision,
			scope.CutoffEvidence,
		) != nil {
		return zero, invalidInterruptedPostgresReplicationReplay()
	}
	effect := *scope.Stage.Pending
	receipt := change.Receipt{Effect: effect, Observed: effect.Target, Proof: report.Reference}
	prepared, err := repository.prepareReceipt(
		ctx,
		ref,
		revision,
		Report{Receipt: receipt, GrantRevision: saved.GrantRevision},
		at,
		change.VerifyFinalData,
	)
	if err != nil || prepared.ReplayRevision != row.ModRevision || len(prepared.Change.Mutations) != 0 {
		keyvalue.ClearMutationValues(prepared.Change.Mutations)
		return zero, invalidInterruptedPostgresReplicationReplay()
	}
	guards, err := joinPostgresCredentialReadConditionsWithin(keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		prepared.Change.Conditions, interrupted.Conditions, scope.Conditions,
		[]keyvalue.Condition{{Key: row.Key, ModRevision: row.ModRevision}})
	if err != nil {
		return zero, err
	}
	result := PreparedInterruptedPostgresReplicationReplay{
		Change:         workqueue.Change{Conditions: guards},
		Receipt:        receipt,
		Report:         saved.recoveredReport(),
		Evidence:       report.Reference,
		ReplayRevision: prepared.ReplayRevision,
	}
	result.seal = sealPostgresReplayTransition(
		ref,
		result.Change,
		effect,
		result.Evidence,
		result.ReplayRevision,
		saved.GrantRevision,
	)
	result.seal.report = saved.recoveredReport()
	return result, nil
}

func (saved storedPostgresReplicationReplay) recoveredReport() change.PostgresReplicationVerifyFinalDataRecoveryProof {
	return change.PostgresReplicationVerifyFinalDataRecoveryProof{
		Proof:         slices.Clone(saved.Report.Proof),
		Reference:     saved.Report.Reference,
		ObservedAt:    saved.Report.ObservedAt,
		PriorRevision: saved.Report.CutoffRevision,
		PriorEvidence: saved.Report.CutoffEvidence,
		ScopeSHA256:   saved.Recovery.ScopeSHA256,
	}
}
