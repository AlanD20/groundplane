package backingchange

import (
	"context"
	"strconv"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const managedPostgresRollbackFencedRecoveryKind = "backing-change-managed-postgres-rollback-fenced-recovery"

type storedManagedPostgresRollbackFencedRecovery struct {
	Attempt        AttemptRef                                               `json:"attempt"`
	PreflightProof workexecution.Input                                      `json:"preflight_proof"`
	Scope          executionplan.ManagedPostgresRollbackFencedRecoveryScope `json:"scope"`
}

type PreparedManagedPostgresRollbackFencedRecovery struct {
	PreparedReceipt
	Attempt    workexecution.Attempt
	Assignment executionplan.ManagedPostgresRollbackAssignment
	Admission  executionplan.ManagedPostgresRollbackFenceAdmission
	Scope      executionplan.ManagedPostgresRollbackFencedRecoveryScope
}

func managedPostgresRollbackFencedRecoveryKey(workID string, actor workexecution.Identity) string {
	return managedPostgresRollbackStateKey(
		workID,
	) + "/fenced-recovery/" + actor.AgentID + "/" + strconv.FormatUint(
		actor.Generation,
		10,
	)
}

func (repository *Repository) PrepareManagedPostgresRollbackFencedRecovery(
	ctx context.Context,
	view workqueue.ResumeView,
	actor workexecution.Identity,
	at time.Time,
) (PreparedManagedPostgresRollbackFencedRecovery, error) {
	var zero PreparedManagedPostgresRollbackFencedRecovery
	if view.Checkpoint.Record != nil {
		return zero, conflict("Managed PostgreSQL rollback fencing recovery requires the pre-checkpoint attempt")
	}
	bound, err := repository.readManagedPostgresRollbackRecoveryAttempt(
		ctx,
		view,
		actor,
		managedPostgresRollbackFencedRecoveryAccess,
	)
	if err != nil {
		return zero, err
	}
	defer clearManagedPostgresRollbackSource(&bound.source)
	ref, revision := postgresRollbackResultRef(view), view.Work.ReadRevision
	receiptKey := managedPostgresRollbackFencedKey(ref.WorkID)
	key := managedPostgresRollbackFencedRecoveryKey(ref.WorkID, actor)
	rows, err := repository.readExact(
		ctx,
		revision,
		key,
		receiptKey,
		managedPostgresRollbackFenceActionKey(ref.WorkID, PostgresFenceRequestShutdown),
	)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	if rows[1] != nil {
		return zero, conflict("Managed PostgreSQL rollback has a fence receipt without its checkpoint")
	}
	if rows[2] == nil {
		return zero, nil
	}
	closure, err := repository.readManagedPostgresRollbackFenceClosure(ctx, ref, revision, bound, time.Time{})
	if err != nil {
		return zero, err
	}
	if !recordcodec.IsCanonicalUTC(at) || at.Before(closure.actions.ShutdownAt) {
		return zero, conflict("Managed PostgreSQL rollback fencing recovery cannot predate shutdown admission")
	}
	assignment, err := repository.managedPostgresRollbackPreflightDelivery(ctx, ref, revision, bound)
	if err != nil {
		return zero, err
	}
	guards := append(closure.grant.conditions, closure.actions.Conditions...)
	guards, err = repository.managedPostgresRollbackRecoveryConditions(ctx, view, guards)
	if err != nil {
		return zero, err
	}
	guards = append(
		guards,
		keyvalue.Condition{Key: key, ModRevision: rollbackOptionalRevision(rows[0])},
		keyvalue.Condition{Key: receiptKey},
	)
	expected := managedPostgresRollbackFencedLease(ref, actor, closure)
	expected.Scope.Recovery.AdmittedAt = at
	expected.Scope.Recovery.ExpiresAt = at.Add(managedPostgresRollbackServingRecoveryWindow)
	prepared := PreparedManagedPostgresRollbackFencedRecovery{Attempt: view.Attempt.Attempt, Assignment: assignment,
		Admission: managedPostgresRollbackFencedReadbackAdmission(closure)}
	prepared.Change.Conditions = guards
	if row := rows[0]; row != nil {
		saved, err := openManagedPostgresRollbackFencedRecovery(row, key, revision, expected)
		if err != nil || at.Before(saved.Scope.Recovery.AdmittedAt) {
			return zero, conflict("Managed PostgreSQL rollback fencing recovery cannot reopen its prior lease")
		}
		if at.Before(saved.Scope.Recovery.ExpiresAt) {
			expected, prepared.ReplayRevision = saved, row.ModRevision
		}
	}
	if prepared.ReplayRevision == 0 {
		prepared.Change, err = prepareManagedPostgresRollbackMutation(
			guards,
			key,
			managedPostgresRollbackFencedRecoveryKind,
			expected,
		)
		if err != nil {
			return zero, err
		}
	}
	prepared.Scope = expected.Scope
	prepared.Scope.Recovery.Revision = prepared.ReplayRevision
	return prepared, nil
}

func managedPostgresRollbackFencedReadbackAdmission(
	closure managedPostgresRollbackFenceClosure,
) executionplan.ManagedPostgresRollbackFenceAdmission {
	return executionplan.ManagedPostgresRollbackFenceAdmission{
		Effect:     closure.grant.record.Effect,
		Revision:   closure.grant.revision,
		AdmittedAt: closure.grant.record.RecordedAt,
		Replay:     true,
	}
}

func managedPostgresRollbackFencedLease(
	ref AttemptRef,
	actor workexecution.Identity,
	closure managedPostgresRollbackFenceClosure,
) storedManagedPostgresRollbackFencedRecovery {
	lease := storedManagedPostgresRollbackFencedRecovery{
		Attempt:        ref,
		PreflightProof: closure.grant.record.PreflightProof,
		Scope: executionplan.ManagedPostgresRollbackFencedRecoveryScope{
			Recovery: executionplan.ManagedPostgresRollbackServingRecovery{
				Actor: actor,
			}, PreflightRevision: closure.grant.record.PreflightRevision,
			GrantRevision: closure.grant.revision, DisabledRevision: closure.actions.DisabledRevision,
			ShutdownRevision: closure.actions.ShutdownRevision, ShutdownAdmittedAt: closure.actions.ShutdownAt,
		},
	}
	if takeover := closure.actions.ShutdownTakeover; takeover != nil {
		lease.Scope.Takeover = *takeover
	}
	return lease
}

func openManagedPostgresRollbackFencedRecovery(row *keyvalue.KeyValue, key string, revision int64,
	expected storedManagedPostgresRollbackFencedRecovery,
) (storedManagedPostgresRollbackFencedRecovery, error) {
	var zero storedManagedPostgresRollbackFencedRecovery
	saved, err := decode[storedManagedPostgresRollbackFencedRecovery](
		managedPostgresRollbackFencedRecoveryKind,
		row,
		key,
		revision,
	)
	expected.Scope.Recovery.AdmittedAt, expected.Scope.Recovery.ExpiresAt = saved.Scope.Recovery.AdmittedAt, saved.Scope.Recovery.ExpiresAt
	recovery := saved.Scope.Recovery
	if err != nil || row.Version <= 0 || row.ModRevision <= expected.Scope.ShutdownRevision || saved != expected ||
		!recordcodec.IsCanonicalUTC(recovery.AdmittedAt) || !recordcodec.IsCanonicalUTC(recovery.ExpiresAt) ||
		recovery.AdmittedAt.Before(
			expected.Scope.ShutdownAdmittedAt,
		) || !recovery.ExpiresAt.Equal(recovery.AdmittedAt.Add(managedPostgresRollbackServingRecoveryWindow)) {
		return zero, conflict("Managed PostgreSQL rollback fencing recovery has no exact bounded readback lease")
	}
	return saved, nil
}

func (repository *Repository) verifyManagedPostgresRollbackFencedRecovery(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	closure managedPostgresRollbackFenceClosure,
	recovery executionplan.ManagedPostgresRollbackServingRecovery,
) (keyvalue.Condition, error) {
	var zero keyvalue.Condition
	if recovery.Actor.Validate() != nil || recovery.Actor.Executor != workexecution.Agent ||
		recovery.Actor.HostID != ref.Executor.HostID ||
		recovery.Actor.Generation <= ref.Executor.Generation ||
		recovery.Revision <= closure.actions.ShutdownRevision ||
		recovery.Revision > revision {
		return zero, conflict("Managed PostgreSQL rollback fence readback lacks its exact replacement lease")
	}
	key := managedPostgresRollbackFencedRecoveryKey(ref.WorkID, recovery.Actor)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	expected := managedPostgresRollbackFencedLease(ref, recovery.Actor, closure)
	saved, err := openManagedPostgresRollbackFencedRecovery(rows[0], key, revision, expected)
	if err != nil || rows[0].ModRevision != recovery.Revision ||
		!saved.Scope.Recovery.AdmittedAt.Equal(
			recovery.AdmittedAt,
		) || !saved.Scope.Recovery.ExpiresAt.Equal(recovery.ExpiresAt) {
		return zero, conflict("Managed PostgreSQL rollback fence readback changed its admitted recovery lease")
	}
	return keyvalue.Condition{Key: key, ModRevision: recovery.Revision}, nil
}

func (repository *Repository) PrepareManagedPostgresRollbackFencedByReplacement(
	ctx context.Context,
	view workqueue.ResumeView,
	observed executionplan.ManagedPostgresRollbackFencedObservation,
	at time.Time,
) (PreparedManagedPostgresRollbackFenced, error) {
	var zero PreparedManagedPostgresRollbackFenced
	if !recordcodec.IsCanonicalUTC(at) || at.Before(observed.ObservedAt) {
		return zero, conflict("Managed PostgreSQL rollback fence readback cannot postdate publication")
	}
	bound, err := repository.readManagedPostgresRollbackRecoveryAttempt(
		ctx,
		view,
		observed.Recovery.Actor,
		managedPostgresRollbackFencedRecoveryAccess,
	)
	if err != nil {
		return zero, err
	}
	defer clearManagedPostgresRollbackSource(&bound.source)
	ref, revision := postgresRollbackResultRef(view), view.Work.ReadRevision
	closure, err := repository.readManagedPostgresRollbackFenceClosure(ctx, ref, revision, bound, time.Time{})
	if err != nil {
		return zero, err
	}
	lease, err := repository.verifyManagedPostgresRollbackFencedRecovery(ctx, ref, revision, closure, observed.Recovery)
	if err != nil {
		return zero, err
	}
	key := managedPostgresRollbackFencedKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	assignment, err := repository.managedPostgresRollbackPreflightDelivery(ctx, ref, revision, bound)
	if err != nil {
		return zero, err
	}
	guards := append(closure.grant.conditions, closure.actions.Conditions...)
	guards, err = repository.managedPostgresRollbackRecoveryConditions(ctx, view, append(guards, lease,
		keyvalue.Condition{Key: key, ModRevision: rollbackOptionalRevision(rows[0])}))
	if err != nil {
		return zero, err
	}
	if view.Checkpoint.Record != nil {
		saved, err := decode[storedManagedPostgresRollbackFenced](
			managedPostgresRollbackFencedKind,
			rows[0],
			key,
			revision,
		)
		if err != nil || saved.Observation != observed || at.Before(saved.RecordedAt) {
			return zero, conflict("Managed PostgreSQL rollback fence recovery replay changed the accepted readback")
		}
		proof, err := verifyManagedPostgresRollbackFenced(rows[0], ref, bound, assignment, closure, saved)
		if err != nil {
			return zero, err
		}
		return PreparedManagedPostgresRollbackFenced{
			PreparedReceipt: PreparedReceipt{Change: workqueue.Change{Conditions: guards},
				ReplayRevision: rows[0].ModRevision},
			Proof: proof,
		}, nil
	}
	if rows[0] != nil {
		return zero, conflict("Managed PostgreSQL rollback has a fence receipt without its checkpoint")
	}
	if err := validateManagedPostgresRollbackFenced(bound, assignment, closure, observed, at); err != nil {
		return zero, err
	}
	return prepareManagedPostgresRollbackFenced(ref, bound, closure, observed, at, guards)
}
