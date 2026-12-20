package backingchange

import (
	"bytes"
	"context"
	"slices"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

type storedPostgresReplicationReplayRecovery struct {
	Actor            workexecution.Identity `json:"actor"`
	ExecutorRevision int64                  `json:"executor_revision"`
	ScopeSHA256      string                 `json:"scope_sha256"`
}

type PreparedInterruptedPostgresReplicationReplayGrant struct {
	Change         workqueue.Change
	Effect         change.Effect
	Evidence       workexecution.Input
	ReplayRevision int64
	seal           postgresReplayTransitionSeal
}

type PreparedInterruptedPostgresReplicationReplay struct {
	Change         workqueue.Change
	Receipt        change.Receipt
	Report         change.PostgresReplicationVerifyFinalDataRecoveryProof
	Evidence       workexecution.Input
	ReplayRevision int64
	seal           postgresReplayTransitionSeal
}

// PrepareInterruptedPostgresReplicationReplayGrant records only the ordinary
// VerifyFinalData parent, which authorizes querying the existing standby.
func (repository *Repository) PrepareInterruptedPostgresReplicationReplayGrant(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity, at time.Time,
) (PreparedInterruptedPostgresReplicationReplayGrant, error) {
	var zero PreparedInterruptedPostgresReplicationReplayGrant
	scope, err := repository.ReadInterruptedPostgresReplicationReplay(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	effect := *scope.Stage.Pending
	result := PreparedInterruptedPostgresReplicationReplayGrant{
		Effect:         effect,
		Evidence:       scope.GrantEvidence,
		ReplayRevision: scope.GrantRevision,
		Change:         workqueue.Change{Conditions: scope.Conditions},
	}
	if scope.GrantRevision == 0 {
		loaded, err := repository.load(ctx, ref, revision)
		if err != nil {
			return zero, err
		}
		raw, err := encode(grantKind, storedGrant{Attempt: ref, Effect: effect})
		if err != nil {
			return zero, err
		}
		defer clear(raw)
		result.Evidence = evidence(raw, scope.Stage.Plan)
		result.Change, err = prepareInterruptedReplayTransition(
			ref,
			loaded,
			scope.Conditions,
			scope.Stage,
			effect,
			GrantKey(ref.WorkID, 3),
			raw,
			5,
			at,
		)
		if err != nil {
			return zero, err
		}
	}
	result.seal = sealPostgresReplayTransition(
		ref,
		result.Change,
		result.Effect,
		result.Evidence,
		result.ReplayRevision,
		scope.CutoffRevision,
	)
	return result, nil
}

// ConfirmInterruptedPostgresReplicationReplayDelivery verifies the complete
// read-only delivery at the admitted grant revision and authenticated session.
func (repository *Repository) ConfirmInterruptedPostgresReplicationReplayDelivery(ctx context.Context,
	scope InterruptedPostgresReplicationReplay, session []keyvalue.Condition,
) error {
	grantKey := GrantKey(scope.WriterFence.Forward.WorkItemID, 3)
	if scope.GrantRevision <= scope.CutoffRevision || scope.GrantEvidence.Validate() != nil ||
		scope.Stage.Pending == nil || scope.Stage.Pending.Step != change.VerifyFinalData ||
		!slices.Contains(scope.deliveryGuards, keyvalue.Condition{Key: grantKey, ModRevision: scope.GrantRevision}) ||
		!slices.Equal(scope.Conditions, scope.deliveryGuards) {
		return invalidInterruptedPostgresReplicationReplay()
	}
	guards, err := joinPostgresCredentialReadConditionsWithin(keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		scope.Conditions, session)
	if err != nil {
		return err
	}
	return repository.confirmGrantReplay(ctx, guards, keyvalue.MaximumDirectPostgresRestoreOperationsPerArm)
}

// PrepareInterruptedPostgresReplicationReplay joins the exact standby readback
// and the ordinary VerifyFinalData receipt in one transition.
func (repository *Repository) PrepareInterruptedPostgresReplicationReplay(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	report change.PostgresReplicationVerifyFinalDataRecoveryProof,
	at time.Time,
) (PreparedInterruptedPostgresReplicationReplay, error) {
	var zero PreparedInterruptedPostgresReplicationReplay
	if ref.validate() != nil || !validBridgeRetirementActor(ref.Executor, actor, actor) ||
		len(report.Proof) == 0 || len(report.Proof) > postgresReplicationCutoffMaxBytes {
		return zero, invalidInterruptedPostgresReplicationReplay()
	}
	key := postgresReplicationReplayKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	if rows[0] != nil {
		return repository.replayInterruptedPostgresReplicationReplay(ctx, ref, revision, actor, rows[0], report, at)
	}
	scope, err := repository.ReadInterruptedPostgresReplicationReplay(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	if scope.GrantRevision <= scope.CutoffRevision ||
		!freshPostgresReplicationStandbyObservation(report.ObservedAt, scope.GrantRecordedAt, at) ||
		at.Sub(report.ObservedAt) > postgresReplicationWriterFencePreflightAge ||
		report.ObservedAt.Before(scope.WriterFence.Forward.Deadline) ||
		report.Validate(
			scope.WriterFence.Plan,
			scope.Stage,
			scope.Cutoff.Cutoff,
			scope.CutoffRevision,
			scope.CutoffEvidence,
		) != nil {
		return zero, invalidInterruptedPostgresReplicationReplay()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	effect := *scope.Stage.Pending
	receipt := change.Receipt{Effect: effect, Observed: effect.Target, Proof: report.Reference}
	next, err := scope.Stage.Acknowledge(scope.WriterFence.Plan, receipt)
	if err != nil {
		return zero, err
	}
	native, err := encode(
		receiptKind,
		storedReceipt{Attempt: ref, Report: Report{GrantRevision: scope.GrantRevision, Receipt: receipt}},
	)
	if err != nil {
		return zero, err
	}
	defer clear(native)
	typed, err := encode(postgresReplicationReplayKind, storedPostgresReplicationReplay{
		Attempt:       ref,
		GrantRevision: scope.GrantRevision,
		RecordedAt:    at,
		Report: PostgresReplicationReplayReport{
			CutoffRevision: report.PriorRevision,
			CutoffEvidence: report.PriorEvidence,
			Reference:      report.Reference,
			Proof:          report.Proof,
			ObservedAt:     report.ObservedAt,
		},
		Recovery: &storedPostgresReplicationReplayRecovery{Actor: actor, ExecutorRevision: loaded.view.ExecutorRevision,
			ScopeSHA256: report.ScopeSHA256},
	})
	if err != nil {
		return zero, err
	}
	defer clear(typed)
	transition, err := prepareInterruptedReplayTransition(ref, loaded, scope.Conditions, next, effect,
		ReceiptKey(ref.WorkID, 3), native, 6, at)
	if err != nil {
		return zero, err
	}
	transition.Mutations = append(
		transition.Mutations,
		keyvalue.Mutation{Type: keyvalue.MutationPut, Key: key, Value: bytes.Clone(typed)},
	)
	result := PreparedInterruptedPostgresReplicationReplay{Change: transition, Receipt: receipt, Report: report,
		Evidence: report.Reference}
	result.seal = sealPostgresReplayTransition(ref, transition, effect, result.Evidence, 0, scope.GrantRevision)
	result.seal.report = report
	result.seal.report.Proof = bytes.Clone(report.Proof)
	return result, nil
}

func prepareInterruptedReplayTransition(
	ref AttemptRef,
	loaded snapshot,
	conditions []keyvalue.Condition,
	next change.Cutover,
	effect change.Effect,
	key string,
	event []byte,
	sequence uint64,
	at time.Time,
) (workqueue.Change, error) {
	loaded.state.Cutover = next
	transition, err := loaded.prepareTransition(effect, key, event, sequence, at, loaded.guards(ref))
	if err != nil {
		return workqueue.Change{}, err
	}
	transition.Conditions, err = joinPostgresCredentialReadConditionsWithin(
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		transition.Conditions,
		conditions,
	)
	if err != nil {
		keyvalue.ClearMutationValues(transition.Mutations)
		return workqueue.Change{}, err
	}
	return transition, nil
}
