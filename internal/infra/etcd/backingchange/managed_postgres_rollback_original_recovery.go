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

const managedPostgresRollbackOriginalRecoveryKind = "backing-change-managed-postgres-rollback-original-recovery"

type PreparedManagedPostgresRollbackOriginalRecovery struct {
	PreparedReceipt
	Attempt    workexecution.Attempt
	Assignment executionplan.ManagedPostgresRollbackAssignment
	Artifact   []byte
	Recovery   executionplan.ManagedPostgresRollbackServingRecovery
}

func managedPostgresRollbackOriginalRecoveryKey(workID string, actor workexecution.Identity) string {
	return managedPostgresRollbackStateKey(
		workID,
	) + "/original-recovery/" + actor.AgentID + "/" + strconv.FormatUint(
		actor.Generation,
		10,
	)
}

func managedPostgresRollbackOriginalRecoveryLease(ref AttemptRef, actor workexecution.Identity,
	fence managedPostgresRollbackFencedDelivery,
) storedManagedPostgresRollbackTakeover {
	return storedManagedPostgresRollbackTakeover{Attempt: ref, Actor: actor,
		CheckpointRevision: fence.delivery.FenceRevision, CheckpointProof: fence.delivery.FenceProof}
}

func (repository *Repository) PrepareManagedPostgresRollbackOriginalRecovery(
	ctx context.Context,
	view workqueue.ResumeView,
	actor workexecution.Identity,
	at time.Time,
) (PreparedManagedPostgresRollbackOriginalRecovery, error) {
	var zero PreparedManagedPostgresRollbackOriginalRecovery
	if view.Checkpoint.Record == nil || view.Checkpoint.Record.Sequence != 1 {
		return zero, conflict("Managed PostgreSQL rollback original recovery requires the committed fence")
	}
	bound, err := repository.readManagedPostgresRollbackRecoveryAttempt(
		ctx,
		view,
		actor,
		managedPostgresRollbackOriginalRecoveryAccess,
	)
	if err != nil {
		return zero, err
	}
	defer clearManagedPostgresRollbackSource(&bound.source)
	ref, revision := postgresRollbackResultRef(view), view.Work.ReadRevision
	fence, err := repository.readManagedPostgresRollbackFencedDelivery(ctx, ref, revision, bound)
	if err != nil {
		return zero, err
	}
	artifact := bound.source.OriginalApplied.ComposeArtifact
	if len(artifact) == 0 || managedRollbackArtifactSHA(artifact) != fence.delivery.Original.PrimaryArtifactSHA256 {
		return zero, conflict("Managed PostgreSQL rollback original recovery has no exact retained artifact")
	}
	guards, err := repository.managedPostgresRollbackRecoveryConditions(ctx, view, fence.conditions)
	if err != nil {
		return zero, err
	}
	key := managedPostgresRollbackOriginalRecoveryKey(ref.WorkID, actor)
	lease := managedPostgresRollbackOriginalRecoveryLease(ref, actor, fence)
	write, recovery, err := repository.prepareManagedPostgresRollbackTakeoverLease(
		ctx,
		revision,
		key,
		managedPostgresRollbackOriginalRecoveryKind,
		managedPostgresRollbackEnableKey(ref.WorkID),
		managedPostgresRollbackOriginalKey(ref.WorkID),
		lease,
		fence.delivery.FenceRevision,
		fence.recordedAt,
		guards,
		at,
	)
	if err != nil {
		return zero, err
	}
	return PreparedManagedPostgresRollbackOriginalRecovery{PreparedReceipt: write, Attempt: view.Attempt.Attempt,
		Assignment: fence.delivery, Artifact: slices.Clone(artifact), Recovery: recovery}, nil
}

func (repository *Repository) verifyManagedPostgresRollbackOriginalRecovery(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	fence managedPostgresRollbackFencedDelivery,
	recovery executionplan.ManagedPostgresRollbackServingRecovery,
) (keyvalue.Condition, error) {
	var zero keyvalue.Condition
	if recovery.Actor.Validate() != nil || recovery.Actor.Executor != workexecution.Agent ||
		recovery.Actor.HostID != ref.Executor.HostID ||
		recovery.Actor.Generation <= ref.Executor.Generation ||
		recovery.Revision <= fence.delivery.FenceRevision ||
		recovery.Revision > revision {
		return zero, conflict("Managed PostgreSQL rollback original readback lacks its exact replacement lease")
	}
	key := managedPostgresRollbackOriginalRecoveryKey(ref.WorkID, recovery.Actor)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	expected := managedPostgresRollbackOriginalRecoveryLease(ref, recovery.Actor, fence)
	saved, err := openManagedPostgresRollbackTakeover(
		rows[0],
		key,
		managedPostgresRollbackOriginalRecoveryKind,
		revision,
		expected,
		fence.delivery.FenceRevision,
		fence.recordedAt,
	)
	if err != nil || rows[0].ModRevision != recovery.Revision ||
		!saved.AdmittedAt.Equal(recovery.AdmittedAt) || !saved.ExpiresAt.Equal(recovery.ExpiresAt) {
		return zero, conflict("Managed PostgreSQL rollback original readback changed its admitted recovery lease")
	}
	return keyvalue.Condition{Key: key, ModRevision: recovery.Revision}, nil
}

func (repository *Repository) PrepareManagedPostgresRollbackOriginalByReplacement(
	ctx context.Context,
	view workqueue.ResumeView,
	observed executionplan.ManagedPostgresRollbackOriginalObservation,
	at time.Time,
) (PreparedManagedPostgresRollbackOriginal, error) {
	var zero PreparedManagedPostgresRollbackOriginal
	if !recordcodec.IsCanonicalUTC(at) || at.Before(observed.ObservedAt) {
		return zero, conflict("Managed PostgreSQL rollback original readback cannot postdate publication")
	}
	bound, err := repository.readManagedPostgresRollbackRecoveryAttempt(
		ctx,
		view,
		observed.Recovery.Actor,
		managedPostgresRollbackOriginalRecoveryAccess,
	)
	if err != nil {
		return zero, err
	}
	defer clearManagedPostgresRollbackSource(&bound.source)
	ref, revision := postgresRollbackResultRef(view), view.Work.ReadRevision
	fence, err := repository.readManagedPostgresRollbackFencedDelivery(ctx, ref, revision, bound)
	if err != nil {
		return zero, err
	}
	original, err := repository.readManagedPostgresRollbackOriginal(ctx, ref, revision, bound, fence)
	if err != nil {
		return zero, err
	}
	leaseGuard, err := repository.verifyManagedPostgresRollbackOriginalRecovery(
		ctx,
		ref,
		revision,
		fence,
		observed.Recovery,
	)
	if err != nil {
		return zero, err
	}
	guards, err := repository.managedPostgresRollbackRecoveryConditions(ctx, view, append(
		fence.conditions,
		leaseGuard,
		keyvalue.Condition{Key: managedPostgresRollbackOriginalKey(ref.WorkID), ModRevision: original.revision},
	))
	if err != nil {
		return zero, err
	}
	if original.revision != 0 {
		if original.record.Observation != observed || at.Before(original.record.RecordedAt) {
			return zero, conflict("Managed PostgreSQL rollback original recovery replay changed the accepted readback")
		}
		return PreparedManagedPostgresRollbackOriginal{
			PreparedReceipt: PreparedReceipt{Change: workqueue.Change{Conditions: guards},
				ReplayRevision: original.revision},
			Proof: original.proof,
		}, nil
	}
	if err := validateManagedPostgresRollbackOriginal(view.Attempt.Attempt, fence, observed, at); err != nil {
		return zero, err
	}
	return prepareManagedPostgresRollbackOriginal(
		ref,
		bound,
		observed,
		at,
		append(guards, keyvalue.Condition{Key: managedPostgresRollbackEnableKey(ref.WorkID)}),
	)
}
