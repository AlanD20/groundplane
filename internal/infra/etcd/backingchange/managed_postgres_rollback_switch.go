package backingchange

import (
	"context"
	"slices"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const (
	managedPostgresRollbackSwitchKind   = "backing-change-managed-postgres-rollback-switch"
	managedPostgresRollbackDispatchKind = "backing-change-managed-postgres-rollback-switch-dispatch"
)

type storedManagedPostgresRollbackSwitch struct {
	Attempt         AttemptRef            `json:"attempt"`
	Effect          change.RollbackEffect `json:"effect"`
	StartedRevision int64                 `json:"started_revision"`
	StartedProof    workexecution.Input   `json:"started_proof"`
	RecordedAt      time.Time             `json:"recorded_at"`
}

type storedManagedPostgresRollbackSwitchDispatch struct {
	Attempt       AttemptRef                                                `json:"attempt"`
	GrantRevision int64                                                     `json:"grant_revision"`
	Effect        change.RollbackEffect                                     `json:"effect"`
	RecordedAt    time.Time                                                 `json:"recorded_at"`
	Takeover      *executionplan.ManagedPostgresRollbackSwitchTakeoverScope `json:"takeover,omitempty"`
}

type managedPostgresRollbackSwitchAuthorization struct {
	grant            storedManagedPostgresRollbackSwitch
	grantRevision    int64
	dispatch         storedManagedPostgresRollbackSwitchDispatch
	dispatchRevision int64
	conditions       []keyvalue.Condition
}

type PreparedManagedPostgresRollbackSwitch struct {
	PreparedPostgresRollbackFenceGrant
	DispatchRevision int64
	Assignment       executionplan.ManagedPostgresRollbackAssignment
	Artifact         []byte
}

func managedPostgresRollbackSwitchKey(workID string) string {
	return managedPostgresRollbackStateKey(workID) + "/switch-to-original-grant"
}

func managedPostgresRollbackSwitchDispatchKey(workID string) string {
	return managedPostgresRollbackStateKey(workID) + "/switch-to-original-dispatch"
}

// PrepareManagedPostgresRollbackSwitch reserves the reviewed transition and
// provides retained bytes for readiness checks. Activation has its own one-time
// admission so a preflight failure cannot consume the route mutation.
func (repository *Repository) PrepareManagedPostgresRollbackSwitch(
	ctx context.Context,
	ref AttemptRef,
	revision, startedRevision int64,
	startedProof workexecution.Input,
	at time.Time,
) (PreparedManagedPostgresRollbackSwitch, error) {
	var zero PreparedManagedPostgresRollbackSwitch
	bound, err := repository.readManagedPostgresRollbackAssignment(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	defer clearManagedPostgresRollbackSource(&bound.source)
	started, authorization, err := repository.readManagedPostgresRollbackSwitchPhase(ctx, ref, revision, bound)
	if err != nil {
		return zero, err
	}
	if !liveManagedPostgresRollbackCheckpoint(bound.view, 3, at) || startedRevision <= 0 ||
		startedRevision != started.delivery.StartedRevision || startedProof != started.delivery.StartedProof || at.Before(authorization.grant.RecordedAt) {
		return zero, conflict("Managed PostgreSQL rollback switch differs from the original Start receipt")
	}
	artifact := bound.source.OriginalApplied.ComposeArtifact
	if len(artifact) == 0 || managedRollbackArtifactSHA(artifact) != started.delivery.Original.PrimaryArtifactSHA256 {
		return zero, conflict("Managed PostgreSQL rollback switch has no exact retained artifact")
	}
	prepared := PreparedManagedPostgresRollbackSwitch{
		PreparedPostgresRollbackFenceGrant: PreparedPostgresRollbackFenceGrant{
			Change: workqueue.Change{Conditions: authorization.conditions}, Effect: authorization.grant.Effect,
			ReplayRevision: authorization.grantRevision, RecordedAt: authorization.grant.RecordedAt,
		},
		DispatchRevision: authorization.dispatchRevision,
		Assignment:       started.delivery,
	}
	if prepared.ReplayRevision == 0 {
		authorization.grant.RecordedAt = at
		prepared.RecordedAt = at
		prepared.Change, err = prepareManagedPostgresRollbackMutation(prepared.Change.Conditions,
			managedPostgresRollbackSwitchKey(ref.WorkID), managedPostgresRollbackSwitchKind, authorization.grant)
		if err != nil {
			return zero, err
		}
	}
	prepared.Artifact = slices.Clone(artifact)
	return prepared, nil
}

// PrepareManagedPostgresRollbackSwitchDispatch consumes the exclusive route
// activation only after the Agent's fresh physical checks. A replay returns
// the same durable revision for readback, never another activation.
func (repository *Repository) PrepareManagedPostgresRollbackSwitchDispatch(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	request executionplan.ManagedPostgresRollbackSwitchDispatch,
	at time.Time,
) (PreparedReceipt, error) {
	var zero PreparedReceipt
	bound, err := repository.readManagedPostgresRollbackAssignment(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	defer clearManagedPostgresRollbackSource(&bound.source)
	_, authorization, err := repository.readManagedPostgresRollbackSwitchPhase(ctx, ref, revision, bound)
	if err != nil {
		return zero, err
	}
	grant := authorization.grant
	if !liveManagedPostgresRollbackCheckpoint(bound.view, 3, at) || authorization.grantRevision <= 0 ||
		request.GrantRevision != authorization.grantRevision || request.StartedRevision != grant.StartedRevision ||
		request.StartedProof != grant.StartedProof || at.Before(grant.RecordedAt) || at.Before(authorization.dispatch.RecordedAt) {
		return zero, conflict(
			"Managed PostgreSQL rollback activation requires its exact reservation and started primary",
		)
	}
	if authorization.dispatchRevision != 0 {
		return PreparedReceipt{
			Change:         workqueue.Change{Conditions: authorization.conditions},
			ReplayRevision: authorization.dispatchRevision,
		}, nil
	}
	record := storedManagedPostgresRollbackSwitchDispatch{
		Attempt:       ref,
		GrantRevision: authorization.grantRevision,
		Effect:        grant.Effect,
		RecordedAt:    at,
	}
	write, err := prepareManagedPostgresRollbackMutation(authorization.conditions,
		managedPostgresRollbackSwitchDispatchKey(ref.WorkID), managedPostgresRollbackDispatchKind, record)
	if err != nil {
		return zero, err
	}
	return PreparedReceipt{Change: write}, nil
}

func (repository *Repository) readManagedPostgresRollbackSwitchPhase(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	bound managedPostgresRollbackAssignment,
) (managedPostgresRollbackStartedDelivery, managedPostgresRollbackSwitchAuthorization, error) {
	var noStart managedPostgresRollbackStartedDelivery
	var noAuthorization managedPostgresRollbackSwitchAuthorization
	verified, err := repository.readManagedPostgresRollbackVerifiedDelivery(ctx, ref, revision, bound)
	if err != nil {
		return noStart, noAuthorization, err
	}
	started, err := repository.readManagedPostgresRollbackStartedDelivery(ctx, ref, revision, bound, verified)
	if err != nil {
		return noStart, noAuthorization, err
	}
	authorization, err := repository.readManagedPostgresRollbackSwitchAuthorization(ctx, ref, revision, bound, started)
	return started, authorization, err
}

func (repository *Repository) readManagedPostgresRollbackSwitchAuthorization(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	bound managedPostgresRollbackAssignment,
	started managedPostgresRollbackStartedDelivery,
) (managedPostgresRollbackSwitchAuthorization, error) {
	var zero managedPostgresRollbackSwitchAuthorization
	effect, err := executionplan.ManagedPostgresRollbackSwitchEffect(started.delivery)
	if err != nil {
		return zero, err
	}
	grantKey, dispatchKey, receiptKey := managedPostgresRollbackSwitchKey(
		ref.WorkID,
	), managedPostgresRollbackSwitchDispatchKey(
		ref.WorkID,
	), managedPostgresRollbackSwitchedKey(
		ref.WorkID,
	)
	rows, err := repository.readExact(ctx, revision, grantKey, dispatchKey, receiptKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	grant := storedManagedPostgresRollbackSwitch{Attempt: ref, Effect: effect,
		StartedRevision: started.delivery.StartedRevision, StartedProof: started.delivery.StartedProof}
	grantRevision, dispatchRevision := rollbackOptionalRevision(rows[0]), rollbackOptionalRevision(rows[1])
	if row := rows[0]; row != nil {
		stored, err := decode[storedManagedPostgresRollbackSwitch](
			managedPostgresRollbackSwitchKind,
			row,
			grantKey,
			revision,
		)
		if err != nil || row.Version != 1 || row.ModRevision <= grant.StartedRevision ||
			!validManagedPostgresRollbackSwitchTime(bound.view, stored.RecordedAt, started.recordedAt) {
			return zero, conflict(
				"Managed PostgreSQL rollback switch reservation is inconsistent with its original Start",
			)
		}
		grant.RecordedAt = stored.RecordedAt
		if stored != grant {
			return zero, conflict("Managed PostgreSQL rollback switch reservation has a different reviewed transition")
		}
	}
	conditions := append(
		started.conditions,
		keyvalue.Condition{Key: grantKey, ModRevision: grantRevision},
		keyvalue.Condition{
			Key:         dispatchKey,
			ModRevision: dispatchRevision,
		},
		keyvalue.Condition{Key: receiptKey, ModRevision: rollbackOptionalRevision(rows[2])},
	)
	authorization := managedPostgresRollbackSwitchAuthorization{grant: grant, grantRevision: grantRevision,
		dispatchRevision: dispatchRevision, conditions: conditions}
	if row := rows[1]; row != nil {
		dispatch, err := decode[storedManagedPostgresRollbackSwitchDispatch](
			managedPostgresRollbackDispatchKind,
			row,
			dispatchKey,
			revision,
		)
		if err != nil || row.Version != 1 || row.ModRevision <= grantRevision || dispatch.Attempt != ref ||
			dispatch.GrantRevision != grantRevision || dispatch.Effect != effect {
			return zero, conflict("Managed PostgreSQL rollback switch activation has no exact prior reservation")
		}
		authorization.dispatch = dispatch
		if dispatch.Takeover != nil {
			guard, err := repository.verifyManagedPostgresRollbackSwitchTakeoverDispatch(
				ctx,
				ref,
				revision,
				bound.view.Attempt.Attempt,
				started,
				authorization,
			)
			if err != nil {
				return zero, err
			}
			authorization.conditions = append(authorization.conditions, guard)
			if grantRevision == 0 {
				authorization.grantRevision = dispatch.Takeover.Recovery.Revision
				authorization.grant.RecordedAt = dispatch.Takeover.Recovery.AdmittedAt
			}
		} else if grantRevision == 0 || !validManagedPostgresRollbackSwitchTime(bound.view, dispatch.RecordedAt, grant.RecordedAt) {
			return zero, conflict("Managed PostgreSQL rollback switch activation has no exact prior reservation")
		}
	}
	if rows[2] != nil &&
		(bound.view.Checkpoint.Record == nil || bound.view.Checkpoint.Record.Sequence < 4 || dispatchRevision == 0) {
		return zero, conflict("Managed PostgreSQL rollback switch readback has no exact checkpoint and activation")
	}
	return authorization, nil
}

func validManagedPostgresRollbackSwitchTime(view workqueue.ResumeView, at, after time.Time) bool {
	return recordcodec.IsCanonicalUTC(at) && !at.Before(after) && at.Before(view.Attempt.Attempt.Deadline) &&
		at.Before(view.Work.Task.Task.Deadline)
}

func prepareManagedPostgresRollbackMutation(
	conditions []keyvalue.Condition,
	key, kind string,
	record any,
) (workqueue.Change, error) {
	raw, err := encode(kind, record)
	if err != nil {
		return workqueue.Change{}, err
	}
	write := workqueue.Change{
		Conditions: conditions,
		Mutations:  []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}},
	}
	if err := validatePostgresRollbackCheckpointBounds(write.Conditions, write.Mutations); err != nil {
		clear(raw)
		return workqueue.Change{}, err
	}
	return write, nil
}
