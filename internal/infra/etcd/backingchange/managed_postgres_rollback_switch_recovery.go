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

const managedPostgresRollbackSwitchRecoveryKind = "backing-change-managed-postgres-rollback-switch-recovery"

type storedManagedPostgresRollbackSwitchRecovery struct {
	Attempt          AttemptRef             `json:"attempt"`
	Actor            workexecution.Identity `json:"actor"`
	GrantRevision    int64                  `json:"grant_revision"`
	DispatchRevision int64                  `json:"dispatch_revision"`
	StartedRevision  int64                  `json:"started_revision"`
	StartedProof     workexecution.Input    `json:"started_proof"`
	AdmittedAt       time.Time              `json:"admitted_at"`
	ExpiresAt        time.Time              `json:"expires_at"`
	Converge         bool                   `json:"converge"`
}

type PreparedManagedPostgresRollbackSwitchRecovery struct {
	PreparedReceipt
	Attempt    workexecution.Attempt
	Assignment executionplan.ManagedPostgresRollbackAssignment
	Admission  executionplan.ManagedPostgresRollbackSwitchAdmission
	Recovery   executionplan.ManagedPostgresRollbackServingRecovery
	Converge   bool
}

func managedPostgresRollbackSwitchRecoveryKey(workID string, actor workexecution.Identity) string {
	return managedPostgresRollbackStateKey(
		workID,
	) + "/switch-recovery/" + actor.AgentID + "/" + strconv.FormatUint(
		actor.Generation,
		10,
	)
}

// PrepareManagedPostgresRollbackSwitchRecovery authorizes readback and
// conditional convergence of the exact already-dispatched reverse route.
func (repository *Repository) PrepareManagedPostgresRollbackSwitchRecovery(
	ctx context.Context,
	view workqueue.ResumeView,
	actor workexecution.Identity,
	at time.Time,
) (PreparedManagedPostgresRollbackSwitchRecovery, error) {
	var zero PreparedManagedPostgresRollbackSwitchRecovery
	if view.Checkpoint.Record == nil || view.Checkpoint.Record.Sequence != 3 {
		return zero, conflict("Managed PostgreSQL rollback switch recovery requires the committed original Start")
	}
	bound, err := repository.readManagedPostgresRollbackRecoveryAttempt(
		ctx,
		view,
		actor,
		managedPostgresRollbackSwitchRecoveryAccess,
	)
	if err != nil {
		return zero, err
	}
	defer clearManagedPostgresRollbackSource(&bound.source)
	ref, revision := postgresRollbackResultRef(view), view.Work.ReadRevision
	started, authorization, err := repository.readManagedPostgresRollbackSwitchPhase(ctx, ref, revision, bound)
	if err != nil || authorization.dispatchRevision == 0 {
		return zero, err
	}
	artifact := bound.source.OriginalApplied.ComposeArtifact
	if len(artifact) == 0 || managedRollbackArtifactSHA(artifact) != started.delivery.Original.PrimaryArtifactSHA256 {
		return zero, conflict("Managed PostgreSQL rollback switch recovery has no exact retained artifact")
	}
	if !recordcodec.IsCanonicalUTC(at) || at.Before(authorization.dispatch.RecordedAt) {
		return zero, conflict("Managed PostgreSQL rollback switch recovery cannot predate activation")
	}
	guards, err := repository.managedPostgresRollbackRecoveryConditions(ctx, view, authorization.conditions)
	if err != nil {
		return zero, err
	}
	key := managedPostgresRollbackSwitchRecoveryKey(ref.WorkID, actor)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	lease := managedPostgresRollbackSwitchLease(ref, actor, authorization)
	lease.AdmittedAt, lease.ExpiresAt = at, at.Add(managedPostgresRollbackServingRecoveryWindow)
	prepared := PreparedManagedPostgresRollbackSwitchRecovery{
		Attempt:    view.Attempt.Attempt,
		Assignment: started.delivery,
	}
	guards = append(guards, keyvalue.Condition{Key: key, ModRevision: rollbackOptionalRevision(rows[0])})
	prepared.Change.Conditions = guards
	if row := rows[0]; row != nil {
		saved, err := openManagedPostgresRollbackSwitchRecovery(
			row,
			key,
			revision,
			lease,
			authorization.dispatch.RecordedAt,
		)
		if err != nil || at.Before(saved.AdmittedAt) {
			return zero, conflict("Managed PostgreSQL rollback switch recovery cannot reopen its prior lease")
		}
		if at.Before(saved.ExpiresAt) {
			lease, prepared.ReplayRevision = saved, row.ModRevision
		}
	}
	if prepared.ReplayRevision == 0 {
		prepared.Change, err = prepareManagedPostgresRollbackMutation(
			guards,
			key,
			managedPostgresRollbackSwitchRecoveryKind,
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
	prepared.Admission = managedPostgresRollbackSwitchReadbackAdmission(authorization)
	prepared.Admission.OriginalArtifact = slices.Clone(artifact)
	prepared.Converge = lease.Converge
	return prepared, nil
}

func managedPostgresRollbackSwitchReadbackAdmission(
	authorization managedPostgresRollbackSwitchAuthorization,
) executionplan.ManagedPostgresRollbackSwitchAdmission {
	return executionplan.ManagedPostgresRollbackSwitchAdmission{Effect: authorization.grant.Effect,
		Revision: authorization.grantRevision, AdmittedAt: authorization.grant.RecordedAt, DispatchRevision: authorization.dispatchRevision,
		Replay: true, Takeover: authorization.dispatch.Takeover}
}

func managedPostgresRollbackSwitchLease(ref AttemptRef, actor workexecution.Identity,
	authorization managedPostgresRollbackSwitchAuthorization,
) storedManagedPostgresRollbackSwitchRecovery {
	return storedManagedPostgresRollbackSwitchRecovery{
		Attempt:          ref,
		Actor:            actor,
		GrantRevision:    authorization.grantRevision,
		DispatchRevision: authorization.dispatchRevision,
		StartedRevision:  authorization.grant.StartedRevision,
		StartedProof:     authorization.grant.StartedProof,
		Converge:         true,
	}
}

func openManagedPostgresRollbackSwitchRecovery(row *keyvalue.KeyValue, key string, revision int64,
	expected storedManagedPostgresRollbackSwitchRecovery, dispatchedAt time.Time,
) (storedManagedPostgresRollbackSwitchRecovery, error) {
	var zero storedManagedPostgresRollbackSwitchRecovery
	saved, err := decode[storedManagedPostgresRollbackSwitchRecovery](
		managedPostgresRollbackSwitchRecoveryKind,
		row,
		key,
		revision,
	)
	expected.AdmittedAt, expected.ExpiresAt = saved.AdmittedAt, saved.ExpiresAt
	if err != nil || row.Version <= 0 || row.ModRevision <= expected.DispatchRevision || saved != expected ||
		!recordcodec.IsCanonicalUTC(saved.AdmittedAt) || !recordcodec.IsCanonicalUTC(saved.ExpiresAt) ||
		saved.AdmittedAt.Before(
			dispatchedAt,
		) || !saved.ExpiresAt.Equal(saved.AdmittedAt.Add(managedPostgresRollbackServingRecoveryWindow)) {
		return zero, conflict("Managed PostgreSQL rollback switch recovery has no exact bounded readback lease")
	}
	return saved, nil
}

func (repository *Repository) verifyManagedPostgresRollbackSwitchRecovery(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	authorization managedPostgresRollbackSwitchAuthorization,
	recovery executionplan.ManagedPostgresRollbackServingRecovery,
) (keyvalue.Condition, error) {
	var zero keyvalue.Condition
	if recovery.Actor.Validate() != nil || recovery.Actor.Executor != workexecution.Agent ||
		recovery.Actor.HostID != ref.Executor.HostID ||
		recovery.Actor.Generation <= ref.Executor.Generation ||
		authorization.dispatchRevision <= 0 ||
		recovery.Revision <= authorization.dispatchRevision ||
		recovery.Revision > revision {
		return zero, conflict("Managed PostgreSQL rollback switch readback lacks its exact replacement lease")
	}
	key := managedPostgresRollbackSwitchRecoveryKey(ref.WorkID, recovery.Actor)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	expected := managedPostgresRollbackSwitchLease(ref, recovery.Actor, authorization)
	saved, err := openManagedPostgresRollbackSwitchRecovery(
		rows[0],
		key,
		revision,
		expected,
		authorization.dispatch.RecordedAt,
	)
	if err != nil || rows[0].ModRevision != recovery.Revision ||
		!saved.AdmittedAt.Equal(recovery.AdmittedAt) || !saved.ExpiresAt.Equal(recovery.ExpiresAt) {
		return zero, conflict("Managed PostgreSQL rollback switch readback changed its admitted recovery lease")
	}
	return keyvalue.Condition{Key: key, ModRevision: recovery.Revision}, nil
}

func (repository *Repository) PrepareManagedPostgresRollbackSwitchedByReplacement(
	ctx context.Context,
	view workqueue.ResumeView,
	observed executionplan.ManagedPostgresRollbackSwitchObservation,
	at time.Time,
) (PreparedManagedPostgresRollbackSwitched, error) {
	var zero PreparedManagedPostgresRollbackSwitched
	if !recordcodec.IsCanonicalUTC(at) || at.Before(observed.ObservedAt) {
		return zero, conflict("Managed PostgreSQL rollback switch readback cannot postdate publication")
	}
	bound, err := repository.readManagedPostgresRollbackRecoveryAttempt(
		ctx,
		view,
		observed.Recovery.Actor,
		managedPostgresRollbackSwitchRecoveryAccess,
	)
	if err != nil {
		return zero, err
	}
	defer clearManagedPostgresRollbackSource(&bound.source)
	ref, revision := postgresRollbackResultRef(view), view.Work.ReadRevision
	started, authorization, err := repository.readManagedPostgresRollbackSwitchPhase(ctx, ref, revision, bound)
	if err != nil {
		return zero, err
	}
	leaseGuard, err := repository.verifyManagedPostgresRollbackSwitchRecovery(
		ctx,
		ref,
		revision,
		authorization,
		observed.Recovery,
	)
	if err != nil {
		return zero, err
	}
	guards, err := repository.managedPostgresRollbackRecoveryConditions(
		ctx,
		view,
		append(authorization.conditions, leaseGuard),
	)
	if err != nil {
		return zero, err
	}
	if view.Checkpoint.Record.Sequence >= 4 {
		key := managedPostgresRollbackSwitchedKey(ref.WorkID)
		rows, err := repository.readExact(ctx, revision, key)
		if err != nil {
			return zero, err
		}
		defer keyvalue.ClearValues(rows)
		saved, proof, err := openManagedPostgresRollbackSwitched(
			rows[0],
			key,
			revision,
			ref,
			bound,
			started,
			authorization,
		)
		if err != nil || saved.Observation != observed || at.Before(saved.RecordedAt) {
			return zero, conflict("Managed PostgreSQL rollback switch recovery replay changed the accepted readback")
		}
		return PreparedManagedPostgresRollbackSwitched{
			PreparedReceipt: PreparedReceipt{Change: workqueue.Change{Conditions: guards},
				ReplayRevision: rows[0].ModRevision},
			Proof: proof,
		}, nil
	}
	if err := validateManagedPostgresRollbackSwitched(view, started, authorization, observed, at); err != nil {
		return zero, err
	}
	return prepareManagedPostgresRollbackSwitched(ref, bound, observed, at, guards)
}
