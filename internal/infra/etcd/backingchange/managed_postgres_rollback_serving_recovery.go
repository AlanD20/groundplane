package backingchange

import (
	"context"
	"slices"
	"strconv"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const (
	managedPostgresRollbackServingRecoveryKind   = "backing-change-managed-postgres-rollback-serving-recovery"
	managedPostgresRollbackServingRecoveryWindow = 2 * time.Minute
)

type storedManagedPostgresRollbackServingRecovery struct {
	Attempt          AttemptRef             `json:"attempt"`
	Actor            workexecution.Identity `json:"actor"`
	GrantRevision    int64                  `json:"grant_revision"`
	DispatchRevision int64                  `json:"dispatch_revision"`
	SwitchRevision   int64                  `json:"switch_revision"`
	SwitchProof      workexecution.Input    `json:"switch_proof"`
	AdmittedAt       time.Time              `json:"admitted_at"`
	ExpiresAt        time.Time              `json:"expires_at"`
}

type PreparedManagedPostgresRollbackServingRecovery struct {
	PreparedReceipt
	Attempt    workexecution.Attempt
	Assignment executionplan.ManagedPostgresRollbackAssignment
	Admission  executionplan.ManagedPostgresRollbackServingAdmission
	Recovery   executionplan.ManagedPostgresRollbackServingRecovery
}

func managedPostgresRollbackServingRecoveryKey(workID string, actor workexecution.Identity) string {
	return managedPostgresRollbackStateKey(
		workID,
	) + "/serving-recovery/" + actor.AgentID + "/" + strconv.FormatUint(
		actor.Generation,
		10,
	)
}

// PrepareManagedPostgresRollbackServingRecovery issues a bounded observation
// lease after the original policy dispatch. A replacement Agent gets no
// permission to repeat that write or perform a new policy or route change.
func (repository *Repository) PrepareManagedPostgresRollbackServingRecovery(
	ctx context.Context,
	view workqueue.ResumeView,
	actor workexecution.Identity,
	at time.Time,
) (PreparedManagedPostgresRollbackServingRecovery, error) {
	var zero PreparedManagedPostgresRollbackServingRecovery
	if view.Checkpoint.Record == nil || view.Checkpoint.Record.Sequence != 4 {
		return zero, conflict("Managed PostgreSQL rollback serving recovery requires the committed reverse switch")
	}
	ref, revision := postgresRollbackResultRef(view), view.Work.ReadRevision
	bound, err := repository.readManagedPostgresRollbackRecoveryAttempt(
		ctx,
		view,
		actor,
		managedPostgresRollbackServingRecoveryAccess,
	)
	if err != nil {
		return zero, err
	}
	defer clearManagedPostgresRollbackSource(&bound.source)
	switched, authorization, err := repository.readManagedPostgresRollbackServingPhase(ctx, ref, revision, bound)
	if err != nil {
		return zero, err
	}
	if authorization.dispatchRevision == 0 {
		return zero, nil
	}
	if !recordcodec.IsCanonicalUTC(at) || at.Before(authorization.dispatch.RecordedAt) {
		return zero, conflict("Managed PostgreSQL rollback serving recovery cannot predate policy dispatch")
	}
	key := managedPostgresRollbackServingRecoveryKey(ref.WorkID, actor)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	recovery := storedManagedPostgresRollbackServingRecovery{
		Attempt:          ref,
		Actor:            actor,
		GrantRevision:    authorization.grantRevision,
		DispatchRevision: authorization.dispatchRevision,
		SwitchRevision:   switched.delivery.SwitchRevision,
		SwitchProof:      switched.delivery.SwitchProof,
		AdmittedAt:       at,
		ExpiresAt:        at.Add(managedPostgresRollbackServingRecoveryWindow),
	}
	guards, err := repository.managedPostgresRollbackRecoveryConditions(ctx, view, authorization.conditions)
	if err != nil {
		return zero, err
	}
	guards = append(guards, keyvalue.Condition{Key: key, ModRevision: rollbackOptionalRevision(rows[0])})
	prepared := PreparedManagedPostgresRollbackServingRecovery{
		PreparedReceipt: PreparedReceipt{Change: workqueue.Change{Conditions: guards}},
		Attempt:         view.Attempt.Attempt,
		Assignment:      switched.delivery,
		Admission:       managedPostgresRollbackReadbackAdmission(authorization),
	}
	if row := rows[0]; row != nil {
		saved, err := openManagedPostgresRollbackServingRecovery(
			row,
			key,
			revision,
			ref,
			actor,
			switched,
			authorization,
		)
		if err != nil || at.Before(saved.AdmittedAt) {
			return zero, conflict("Managed PostgreSQL rollback serving recovery cannot reopen its prior lease")
		}
		if at.Before(saved.ExpiresAt) {
			prepared.ReplayRevision = row.ModRevision
			recovery = saved
		}
	}
	if prepared.ReplayRevision == 0 {
		prepared.Change, err = prepareManagedPostgresRollbackMutation(
			guards,
			key,
			managedPostgresRollbackServingRecoveryKind,
			recovery,
		)
		if err != nil {
			return zero, err
		}
	}
	artifact := bound.source.OriginalApplied.ComposeArtifact
	if len(artifact) == 0 || managedRollbackArtifactSHA(artifact) != switched.delivery.Original.PrimaryArtifactSHA256 {
		keyvalue.ClearMutationValues(prepared.Change.Mutations)
		return zero, conflict("Managed PostgreSQL rollback serving recovery has no exact retained artifact")
	}
	prepared.Admission.OriginalArtifact = slices.Clone(artifact)
	prepared.Recovery = executionplan.ManagedPostgresRollbackServingRecovery{
		Actor:      actor,
		Revision:   prepared.ReplayRevision,
		AdmittedAt: recovery.AdmittedAt,
		ExpiresAt:  recovery.ExpiresAt,
	}
	return prepared, nil
}

func (repository *Repository) readManagedPostgresRollbackRecoveryAttempt(ctx context.Context, view workqueue.ResumeView,
	actor workexecution.Identity, access managedPostgresRollbackAccess,
) (managedPostgresRollbackAssignment, error) {
	var zero managedPostgresRollbackAssignment
	ref := postgresRollbackResultRef(view)
	if view.CurrentExecutor || !view.CanSettleResult() || !view.ActiveAttempt || actor.Validate() != nil ||
		actor.Executor != workexecution.Agent || actor.HostID != ref.Executor.HostID || actor.Generation <= ref.Executor.Generation {
		return zero, conflict("Managed PostgreSQL rollback recovery requires its authenticated newer same-host Agent")
	}
	bound, err := repository.readManagedPostgresRollbackAssignmentAt(ctx, ref, view.Work.ReadRevision, access)
	if err != nil {
		return zero, err
	}
	if err := validateBackingSettlementAuthority(view, bound.view); err != nil {
		clearManagedPostgresRollbackSource(&bound.source)
		return zero, err
	}
	if actor != bound.executor {
		clearManagedPostgresRollbackSource(&bound.source)
		return zero, conflict("Managed PostgreSQL rollback recovery Agent lost the current executor")
	}
	return bound, nil
}

func (repository *Repository) managedPostgresRollbackRecoveryConditions(ctx context.Context, view workqueue.ResumeView,
	guards []keyvalue.Condition,
) ([]keyvalue.Condition, error) {
	owned, err := repository.work.ReadCompletionAt(ctx, view)
	if err != nil {
		return nil, err
	}
	claims := make([]keyvalue.Condition, 0, len(owned.Claims))
	for _, claim := range owned.Claims {
		if claim.Owner == nil || claim.Revision <= 0 {
			return nil, conflict("Managed PostgreSQL rollback recovery lost its native claims")
		}
		claims = append(claims, keyvalue.Condition{Key: workqueue.ClaimKey(claim.Claim), ModRevision: claim.Revision})
	}
	return keyvalue.MergeExactGuards(guards, claims)
}

func managedPostgresRollbackReadbackAdmission(
	state managedPostgresRollbackServingAuthorization,
) executionplan.ManagedPostgresRollbackServingAdmission {
	return executionplan.ManagedPostgresRollbackServingAdmission{
		Effect:           state.grant.Effect,
		Revision:         state.grantRevision,
		AdmittedAt:       state.grant.RecordedAt,
		DispatchRevision: state.dispatchRevision,
		Replay:           true,
		Before:           &state.dispatch.Before,
		Takeover:         state.dispatch.Takeover,
	}
}

func openManagedPostgresRollbackServingRecovery(
	row *keyvalue.KeyValue,
	key string,
	revision int64,
	ref AttemptRef,
	actor workexecution.Identity,
	switched managedPostgresRollbackSwitchedDelivery,
	authorization managedPostgresRollbackServingAuthorization,
) (storedManagedPostgresRollbackServingRecovery, error) {
	var zero storedManagedPostgresRollbackServingRecovery
	stored, err := decode[storedManagedPostgresRollbackServingRecovery](
		managedPostgresRollbackServingRecoveryKind,
		row,
		key,
		revision,
	)
	if err != nil || row.Version <= 0 || authorization.dispatchRevision <= 0 ||
		row.ModRevision <= authorization.dispatchRevision ||
		stored.Attempt != ref ||
		stored.Actor != actor ||
		actor.Validate() != nil ||
		actor.Executor != workexecution.Agent ||
		actor.HostID != ref.Executor.HostID ||
		actor.Generation <= ref.Executor.Generation ||
		stored.GrantRevision != authorization.grantRevision ||
		stored.DispatchRevision != authorization.dispatchRevision ||
		stored.SwitchRevision != switched.delivery.SwitchRevision ||
		stored.SwitchProof != switched.delivery.SwitchProof ||
		!recordcodec.IsCanonicalUTC(stored.AdmittedAt) ||
		!recordcodec.IsCanonicalUTC(stored.ExpiresAt) ||
		stored.AdmittedAt.Before(authorization.dispatch.RecordedAt) ||
		!stored.ExpiresAt.Equal(stored.AdmittedAt.Add(managedPostgresRollbackServingRecoveryWindow)) {
		return zero, conflict("Managed PostgreSQL rollback serving recovery has no exact bounded policy readback lease")
	}
	return stored, nil
}

func (repository *Repository) PrepareManagedPostgresRollbackServedByReplacement(
	ctx context.Context,
	view workqueue.ResumeView,
	actor workexecution.Identity,
	observed executionplan.ManagedPostgresRollbackServingObservation,
	at time.Time,
) (PreparedManagedPostgresRollbackServing, error) {
	var zero PreparedManagedPostgresRollbackServing
	bound, err := repository.readManagedPostgresRollbackRecoveryAttempt(
		ctx,
		view,
		actor,
		managedPostgresRollbackServingRecoveryAccess,
	)
	if err != nil {
		return zero, err
	}
	defer clearManagedPostgresRollbackSource(&bound.source)
	ref, revision := postgresRollbackResultRef(view), view.Work.ReadRevision
	switched, authorization, err := repository.readManagedPostgresRollbackServingPhase(ctx, ref, revision, bound)
	if err != nil {
		return zero, err
	}
	receiptKey := managedPostgresRollbackServingKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, receiptKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	if observed.Recovery.Actor != actor || !recordcodec.IsCanonicalUTC(at) || at.Before(observed.Readback.ObservedAt) {
		return zero, conflict(
			"Managed PostgreSQL rollback replacement report differs from its authenticated recovery Agent",
		)
	}
	leaseGuard, err := repository.verifyManagedPostgresRollbackServingRecovery(
		ctx,
		ref,
		revision,
		switched,
		authorization,
		observed.Recovery,
	)
	if err != nil {
		return zero, err
	}
	guards, err := repository.managedPostgresRollbackRecoveryConditions(ctx, view, authorization.conditions)
	if err != nil {
		return zero, err
	}
	guards = append(guards, leaseGuard)
	if view.Checkpoint.Record.Sequence == 5 {
		saved, proof, err := openManagedPostgresRollbackServing(
			rows[0],
			receiptKey,
			revision,
			ref,
			bound,
			switched,
			authorization,
		)
		if err != nil || saved.Observation != observed || at.Before(saved.RecordedAt) {
			return zero, conflict(
				"Managed PostgreSQL rollback replacement report differs from its committed serving receipt",
			)
		}
		return PreparedManagedPostgresRollbackServing{
			PreparedReceipt: PreparedReceipt{Change: workqueue.Change{Conditions: guards},
				ReplayRevision: rows[0].ModRevision},
			Proof: proof,
		}, nil
	}
	if rows[0] != nil ||
		!executionplan.ValidManagedPostgresRollbackServingRecordTime(view.Attempt.Attempt, observed, at) ||
		at.Sub(observed.Readback.ObservedAt) > 30*time.Second {
		return zero, conflict("Managed PostgreSQL rollback replacement readback is outside its serving recovery window")
	}
	if err := executionplan.ValidateManagedPostgresRollbackServingRecoveryObservation(view.Attempt.Attempt, switched.delivery,
		managedPostgresRollbackReadbackAdmission(authorization), observed); err != nil {
		return zero, err
	}
	stored := storedManagedPostgresRollbackServing{
		Attempt:     environmentprojection.BackingPostgresRollbackAttempt(ref),
		Observation: observed,
		RecordedAt:  at,
	}
	prepared, proof, err := prepareManagedPostgresRollbackCheckpoint(
		ref,
		bound,
		change.VerifyOriginalServing,
		5,
		at,
		guards,
		receiptKey,
		managedPostgresRollbackServingKind,
		stored,
	)
	if err != nil {
		return zero, err
	}
	return PreparedManagedPostgresRollbackServing{PreparedReceipt: PreparedReceipt{Change: prepared}, Proof: proof}, nil
}

func (repository *Repository) verifyManagedPostgresRollbackServingRecovery(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	switched managedPostgresRollbackSwitchedDelivery,
	authorization managedPostgresRollbackServingAuthorization,
	recovery executionplan.ManagedPostgresRollbackServingRecovery,
) (keyvalue.Condition, error) {
	var zero keyvalue.Condition
	if recovery.Actor.Validate() != nil || recovery.Revision <= authorization.dispatchRevision ||
		recovery.Revision > revision {
		return zero, conflict("Managed PostgreSQL rollback replacement receipt lacks its exact recovery lease")
	}
	key := managedPostgresRollbackServingRecoveryKey(ref.WorkID, recovery.Actor)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	saved, err := openManagedPostgresRollbackServingRecovery(
		rows[0],
		key,
		revision,
		ref,
		recovery.Actor,
		switched,
		authorization,
	)
	if err != nil || rows[0].ModRevision != recovery.Revision || !saved.AdmittedAt.Equal(recovery.AdmittedAt) ||
		!saved.ExpiresAt.Equal(recovery.ExpiresAt) {
		return zero, conflict("Managed PostgreSQL rollback replacement receipt changed its original recovery lease")
	}
	return keyvalue.Condition{Key: key, ModRevision: recovery.Revision}, nil
}

// ReadManagedPostgresRollbackServingRecoveryTerminal replays a lost ACK only
// for the byte-equivalent accepted observation and successful terminal Work.
func (repository *Repository) ReadManagedPostgresRollbackServingRecoveryTerminal(
	ctx context.Context,
	view workqueue.ResumeView,
	observed executionplan.ManagedPostgresRollbackServingObservation,
) (executionplan.ManagedPostgresRollbackServingReceipt, error) {
	var zero executionplan.ManagedPostgresRollbackServingReceipt
	ref := postgresRollbackResultRef(view)
	attempt, item, checkpoint := view.Attempt.Attempt, view.Work.Item.Item, view.Checkpoint
	if view.Work.Task.Task.Action != workexecution.ActionRollback || item.Operation != workexecution.BackingChange ||
		attempt.FinishedAt == nil || attempt.Result == nil || attempt.Outcome != workexecution.Succeeded || item.Phase != workexecution.Settled ||
		item.Result == nil || *item.Result != *attempt.Result || checkpoint.Record == nil || checkpoint.Record.Sequence != 5 ||
		checkpoint.Record.Evidence != *attempt.Result || checkpoint.Record.StageID != postgresRollbackStageID(view.Work.Task.Task, change.VerifyOriginalServing) ||
		checkpoint.Revision <= observed.Recovery.Revision || view.Attempt.Revision <= checkpoint.Revision {
		return zero, conflict("Managed PostgreSQL rollback serving recovery replay has no matching successful Work")
	}
	key := managedPostgresRollbackServingKey(ref.WorkID)
	rows, err := repository.readExact(ctx, view.Work.ReadRevision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	stored, err := decode[storedManagedPostgresRollbackServing](
		managedPostgresRollbackServingKind,
		rows[0],
		key,
		view.Work.ReadRevision,
	)
	if err != nil || rows[0].Version != 1 || rows[0].ModRevision != checkpoint.Revision ||
		AttemptRef(stored.Attempt) != ref ||
		stored.Observation != observed ||
		!stored.RecordedAt.Equal(checkpoint.Record.RecordedAt) ||
		evidence(rows[0].Value, *attempt.Result) != *attempt.Result {
		return zero, conflict("Managed PostgreSQL rollback serving recovery replay differs from the accepted readback")
	}
	return executionplan.ManagedPostgresRollbackServingReceipt{
		Revision: checkpoint.Revision,
		Proof:    *attempt.Result,
	}, nil
}
