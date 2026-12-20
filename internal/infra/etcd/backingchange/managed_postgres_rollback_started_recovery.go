package backingchange

import (
	"context"
	"slices"
	"strconv"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const managedPostgresRollbackStartedRecoveryKind = "backing-change-managed-postgres-rollback-started-recovery"

type PreparedManagedPostgresRollbackStartedRecovery struct {
	PreparedReceipt
	Attempt    workexecution.Attempt
	Assignment executionplan.ManagedPostgresRollbackAssignment
	Admission  executionplan.ManagedPostgresRollbackEnableAdmission
	Recovery   executionplan.ManagedPostgresRollbackServingRecovery
}

func managedPostgresRollbackStartedRecoveryKey(workID string, actor workexecution.Identity) string {
	return managedPostgresRollbackStateKey(
		workID,
	) + "/started-recovery/" + actor.AgentID + "/" + strconv.FormatUint(
		actor.Generation,
		10,
	)
}

// PrepareManagedPostgresRollbackStartedRecovery allows a replacement Agent to
// verify an exact original Start grant that may already have taken effect.
func (repository *Repository) PrepareManagedPostgresRollbackStartedRecovery(
	ctx context.Context,
	view workqueue.ResumeView,
	actor workexecution.Identity,
	at time.Time,
) (PreparedManagedPostgresRollbackStartedRecovery, error) {
	var zero PreparedManagedPostgresRollbackStartedRecovery
	if view.Checkpoint.Record == nil || view.Checkpoint.Record.Sequence != 2 {
		return zero, conflict("Managed PostgreSQL rollback Start recovery requires the committed original verification")
	}
	bound, err := repository.readManagedPostgresRollbackRecoveryAttempt(
		ctx,
		view,
		actor,
		managedPostgresRollbackStartedRecoveryAccess,
	)
	if err != nil {
		return zero, err
	}
	defer clearManagedPostgresRollbackSource(&bound.source)
	ref, revision := postgresRollbackResultRef(view), view.Work.ReadRevision
	verified, err := repository.readManagedPostgresRollbackVerifiedDelivery(ctx, ref, revision, bound)
	if err != nil {
		return zero, err
	}
	grant, err := repository.readManagedPostgresRollbackEnable(ctx, ref, revision, bound, verified)
	if err != nil || grant.revision == 0 {
		return zero, err
	}
	artifact := bound.source.OriginalApplied.ComposeArtifact
	if len(artifact) == 0 || managedRollbackArtifactSHA(artifact) != verified.delivery.Original.PrimaryArtifactSHA256 {
		return zero, conflict("Managed PostgreSQL rollback Start recovery has no exact retained artifact")
	}
	if !recordcodec.IsCanonicalUTC(at) || at.Before(grant.record.RecordedAt) {
		return zero, conflict("Managed PostgreSQL rollback Start recovery cannot predate the original grant")
	}
	guards, err := repository.managedPostgresRollbackRecoveryConditions(ctx, view, grant.conditions)
	if err != nil {
		return zero, err
	}
	key := managedPostgresRollbackStartedRecoveryKey(ref.WorkID, actor)
	receiptKey := managedPostgresRollbackStartedKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key, receiptKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	if rows[1] != nil {
		return zero, conflict("Managed PostgreSQL rollback Start recovery has a receipt without its checkpoint")
	}
	lease := managedPostgresRollbackStartedLease(ref, actor, grant)
	lease.AdmittedAt, lease.ExpiresAt = at, at.Add(managedPostgresRollbackServingRecoveryWindow)
	prepared := PreparedManagedPostgresRollbackStartedRecovery{
		Attempt:    view.Attempt.Attempt,
		Assignment: verified.delivery,
	}
	guards = append(
		guards,
		keyvalue.Condition{Key: key, ModRevision: rollbackOptionalRevision(rows[0])},
		keyvalue.Condition{Key: receiptKey},
	)
	prepared.Change.Conditions = guards
	if row := rows[0]; row != nil {
		saved, err := openManagedPostgresRollbackTakeover(
			row,
			key,
			managedPostgresRollbackStartedRecoveryKind,
			revision,
			lease,
			grant.revision,
			grant.record.RecordedAt,
		)
		if err != nil || at.Before(saved.AdmittedAt) {
			return zero, conflict("Managed PostgreSQL rollback Start recovery cannot reopen its prior lease")
		}
		if at.Before(saved.ExpiresAt) {
			lease, prepared.ReplayRevision = saved, row.ModRevision
		}
	}
	if prepared.ReplayRevision == 0 {
		prepared.Change, err = prepareManagedPostgresRollbackMutation(
			guards,
			key,
			managedPostgresRollbackStartedRecoveryKind,
			lease,
		)
		if err != nil {
			return zero, err
		}
	}
	prepared.Recovery = executionplan.ManagedPostgresRollbackServingRecovery{
		Actor:      actor,
		Revision:   prepared.ReplayRevision,
		AdmittedAt: lease.AdmittedAt,
		ExpiresAt:  lease.ExpiresAt,
	}
	prepared.Admission = managedPostgresRollbackStartedReadbackAdmission(grant)
	prepared.Admission.OriginalArtifact = slices.Clone(artifact)
	return prepared, nil
}

func managedPostgresRollbackStartedReadbackAdmission(
	grant managedPostgresRollbackEnable,
) executionplan.ManagedPostgresRollbackEnableAdmission {
	return executionplan.ManagedPostgresRollbackEnableAdmission{Effect: grant.record.Effect, Revision: grant.revision,
		AdmittedAt: grant.record.RecordedAt, Replay: true, Takeover: grant.record.Takeover}
}

func managedPostgresRollbackStartedLease(
	ref AttemptRef,
	actor workexecution.Identity,
	grant managedPostgresRollbackEnable,
) storedManagedPostgresRollbackTakeover {
	return storedManagedPostgresRollbackTakeover{Attempt: ref, Actor: actor, GrantRevision: grant.revision,
		CheckpointRevision: grant.record.VerificationRevision, CheckpointProof: grant.record.VerificationProof}
}

func (repository *Repository) verifyManagedPostgresRollbackStartedRecovery(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	grant managedPostgresRollbackEnable,
	recovery executionplan.ManagedPostgresRollbackServingRecovery,
) (keyvalue.Condition, error) {
	var zero keyvalue.Condition
	if recovery.Actor.Validate() != nil || recovery.Actor.Executor != workexecution.Agent ||
		recovery.Actor.HostID != ref.Executor.HostID ||
		recovery.Actor.Generation <= ref.Executor.Generation ||
		grant.revision <= 0 ||
		recovery.Revision <= grant.revision ||
		recovery.Revision > revision {
		return zero, conflict("Managed PostgreSQL rollback Start readback lacks its exact replacement lease")
	}
	key := managedPostgresRollbackStartedRecoveryKey(ref.WorkID, recovery.Actor)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	expected := managedPostgresRollbackStartedLease(ref, recovery.Actor, grant)
	saved, err := openManagedPostgresRollbackTakeover(
		rows[0],
		key,
		managedPostgresRollbackStartedRecoveryKind,
		revision,
		expected,
		grant.revision,
		grant.record.RecordedAt,
	)
	if err != nil || rows[0].ModRevision != recovery.Revision ||
		!saved.AdmittedAt.Equal(recovery.AdmittedAt) || !saved.ExpiresAt.Equal(recovery.ExpiresAt) {
		return zero, conflict("Managed PostgreSQL rollback Start readback changed its admitted recovery lease")
	}
	return keyvalue.Condition{Key: key, ModRevision: recovery.Revision}, nil
}

func (repository *Repository) PrepareManagedPostgresRollbackStartedByReplacement(
	ctx context.Context,
	view workqueue.ResumeView,
	observed executionplan.ManagedPostgresRollbackStartedObservation,
	at time.Time,
) (PreparedManagedPostgresRollbackStarted, error) {
	var zero PreparedManagedPostgresRollbackStarted
	if !recordcodec.IsCanonicalUTC(at) || at.Before(observed.ObservedAt) {
		return zero, conflict("Managed PostgreSQL rollback Start readback cannot postdate publication")
	}
	bound, err := repository.readManagedPostgresRollbackRecoveryAttempt(
		ctx,
		view,
		observed.Recovery.Actor,
		managedPostgresRollbackStartedRecoveryAccess,
	)
	if err != nil {
		return zero, err
	}
	defer clearManagedPostgresRollbackSource(&bound.source)
	ref, revision := postgresRollbackResultRef(view), view.Work.ReadRevision
	verified, err := repository.readManagedPostgresRollbackVerifiedDelivery(ctx, ref, revision, bound)
	if err != nil {
		return zero, err
	}
	grant, err := repository.readManagedPostgresRollbackEnable(ctx, ref, revision, bound, verified)
	if err != nil {
		return zero, err
	}
	leaseGuard, err := repository.verifyManagedPostgresRollbackStartedRecovery(
		ctx,
		ref,
		revision,
		grant,
		observed.Recovery,
	)
	if err != nil {
		return zero, err
	}
	key := managedPostgresRollbackStartedKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	guards, err := repository.managedPostgresRollbackRecoveryConditions(ctx, view, append(grant.conditions,
		leaseGuard, keyvalue.Condition{Key: key, ModRevision: rollbackOptionalRevision(rows[0])}))
	if err != nil {
		return zero, err
	}
	if view.Checkpoint.Record.Sequence >= 3 {
		saved, proof, err := openManagedPostgresRollbackStarted(rows[0], key, revision, ref, bound, verified, grant)
		if err != nil || saved.Observation != observed || at.Before(saved.RecordedAt) {
			return zero, conflict("Managed PostgreSQL rollback Start recovery replay changed the accepted readback")
		}
		return PreparedManagedPostgresRollbackStarted{
			PreparedReceipt: PreparedReceipt{Change: workqueue.Change{Conditions: guards},
				ReplayRevision: rows[0].ModRevision},
			Proof: proof,
		}, nil
	}
	if rows[0] != nil {
		return zero, conflict("Managed PostgreSQL rollback has original Start evidence without its checkpoint")
	}
	if err := validateManagedPostgresRollbackStarted(view.Attempt.Attempt, verified, grant, observed, at); err != nil {
		return zero, err
	}
	return prepareManagedPostgresRollbackStarted(ref, bound, observed, at, guards)
}
