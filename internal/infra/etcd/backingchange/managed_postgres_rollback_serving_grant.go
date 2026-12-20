package backingchange

import (
	"context"
	"slices"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const (
	managedPostgresRollbackServingGrantKind    = "backing-change-managed-postgres-rollback-serving-grant"
	managedPostgresRollbackServingDispatchKind = "backing-change-managed-postgres-rollback-serving-dispatch"
)

type storedManagedPostgresRollbackServingGrant struct {
	Attempt        AttemptRef            `json:"attempt"`
	Effect         change.RollbackEffect `json:"effect"`
	SwitchRevision int64                 `json:"switch_revision"`
	SwitchProof    workexecution.Input   `json:"switch_proof"`
	RecordedAt     time.Time             `json:"recorded_at"`
}

type storedManagedPostgresRollbackServingDispatch struct {
	Attempt       AttemptRef                                                `json:"attempt"`
	GrantRevision int64                                                     `json:"grant_revision"`
	Before        executionplan.ManagedPostgresRollbackServingReadback      `json:"before"`
	RecordedAt    time.Time                                                 `json:"recorded_at"`
	Takeover      *executionplan.ManagedPostgresRollbackPolicyTakeoverScope `json:"takeover,omitempty"`
}

type managedPostgresRollbackServingAuthorization struct {
	grant            storedManagedPostgresRollbackServingGrant
	grantRevision    int64
	dispatch         storedManagedPostgresRollbackServingDispatch
	dispatchRevision int64
	conditions       []keyvalue.Condition
}

type PreparedManagedPostgresRollbackServingGrant struct {
	PreparedPostgresRollbackFenceGrant
	DispatchRevision int64
	Before           *executionplan.ManagedPostgresRollbackServingReadback
	Assignment       executionplan.ManagedPostgresRollbackAssignment
	Artifact         []byte
}

func managedPostgresRollbackServingGrantKey(workID string) string {
	return managedPostgresRollbackStateKey(workID) + "/serving-grant"
}

func managedPostgresRollbackServingDispatchKey(workID string) string {
	return managedPostgresRollbackStateKey(workID) + "/serving-dispatch"
}

// PrepareManagedPostgresRollbackServing reserves verification and the reviewed
// policy. It provides exact retained bytes without authorizing a Docker update.
func (repository *Repository) PrepareManagedPostgresRollbackServing(
	ctx context.Context,
	ref AttemptRef,
	revision, switchRevision int64,
	switchProof workexecution.Input,
	at time.Time,
) (PreparedManagedPostgresRollbackServingGrant, error) {
	var zero PreparedManagedPostgresRollbackServingGrant
	bound, err := repository.readManagedPostgresRollbackAssignment(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	defer clearManagedPostgresRollbackSource(&bound.source)
	switched, authorization, err := repository.readManagedPostgresRollbackServingPhase(ctx, ref, revision, bound)
	if err != nil {
		return zero, err
	}
	if !liveManagedPostgresRollbackCheckpoint(bound.view, 4, at) || switchRevision <= 0 ||
		switchRevision != switched.delivery.SwitchRevision || switchProof != switched.delivery.SwitchProof || at.Before(authorization.grant.RecordedAt) {
		return zero, conflict("Managed PostgreSQL rollback serving reservation requires its committed reverse switch")
	}
	artifact := bound.source.OriginalApplied.ComposeArtifact
	if len(artifact) == 0 || managedRollbackArtifactSHA(artifact) != switched.delivery.Original.PrimaryArtifactSHA256 {
		return zero, conflict("Managed PostgreSQL rollback serving reservation has no exact retained artifact")
	}
	prepared := PreparedManagedPostgresRollbackServingGrant{
		PreparedPostgresRollbackFenceGrant: PreparedPostgresRollbackFenceGrant{
			Change: workqueue.Change{Conditions: authorization.conditions}, Effect: authorization.grant.Effect,
			ReplayRevision: authorization.grantRevision, RecordedAt: authorization.grant.RecordedAt,
		},
		DispatchRevision: authorization.dispatchRevision,
		Assignment:       switched.delivery,
	}
	if authorization.dispatchRevision > 0 {
		prepared.Before = &authorization.dispatch.Before
	}
	if prepared.ReplayRevision == 0 {
		authorization.grant.RecordedAt = at
		prepared.RecordedAt = at
		prepared.Change, err = prepareManagedPostgresRollbackMutation(
			prepared.Change.Conditions,
			managedPostgresRollbackServingGrantKey(
				ref.WorkID,
			),
			managedPostgresRollbackServingGrantKind,
			authorization.grant,
		)
		if err != nil {
			return zero, err
		}
	}
	prepared.Artifact = slices.Clone(artifact)
	return prepared, nil
}

// PrepareManagedPostgresRollbackServingDispatch admits one restart-policy
// operation after fresh readback through the stable listener. Existing
// authority can only be reopened with the same observed database process.
func (repository *Repository) PrepareManagedPostgresRollbackServingDispatch(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	request executionplan.ManagedPostgresRollbackServingDispatch,
	at time.Time,
) (PreparedReceipt, error) {
	var zero PreparedReceipt
	bound, err := repository.readManagedPostgresRollbackAssignment(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	defer clearManagedPostgresRollbackSource(&bound.source)
	switched, authorization, err := repository.readManagedPostgresRollbackServingPhase(ctx, ref, revision, bound)
	if err != nil {
		return zero, err
	}
	grant := authorization.grant
	if !liveManagedPostgresRollbackCheckpoint(bound.view, 4, at) || authorization.grantRevision <= 0 ||
		request.GrantRevision != authorization.grantRevision || request.SwitchRevision != grant.SwitchRevision ||
		request.SwitchProof != grant.SwitchProof || at.Before(authorization.dispatch.RecordedAt) {
		return zero, conflict("Managed PostgreSQL rollback serving dispatch differs from its grant and route")
	}
	if authorization.dispatchRevision != 0 {
		if request.Before != authorization.dispatch.Before {
			return zero, conflict(
				"Managed PostgreSQL rollback serving dispatch replay differs from its first serving observation",
			)
		}
		return PreparedReceipt{
			Change:         workqueue.Change{Conditions: authorization.conditions},
			ReplayRevision: authorization.dispatchRevision,
		}, nil
	}
	if err := validateManagedPostgresRollbackServingBefore(bound.view, switched, authorization, request.Before, at); err != nil {
		return zero, err
	}
	stored := storedManagedPostgresRollbackServingDispatch{
		Attempt:       ref,
		GrantRevision: authorization.grantRevision,
		Before:        request.Before,
		RecordedAt:    at,
	}
	write, err := prepareManagedPostgresRollbackMutation(authorization.conditions,
		managedPostgresRollbackServingDispatchKey(ref.WorkID), managedPostgresRollbackServingDispatchKind, stored)
	if err != nil {
		return zero, err
	}
	return PreparedReceipt{Change: write}, nil
}

func (repository *Repository) readManagedPostgresRollbackServingPhase(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	bound managedPostgresRollbackAssignment,
) (managedPostgresRollbackSwitchedDelivery, managedPostgresRollbackServingAuthorization, error) {
	var noSwitch managedPostgresRollbackSwitchedDelivery
	var noAuthorization managedPostgresRollbackServingAuthorization
	verified, err := repository.readManagedPostgresRollbackVerifiedDelivery(ctx, ref, revision, bound)
	if err != nil {
		return noSwitch, noAuthorization, err
	}
	started, err := repository.readManagedPostgresRollbackStartedDelivery(ctx, ref, revision, bound, verified)
	if err != nil {
		return noSwitch, noAuthorization, err
	}
	switched, err := repository.readManagedPostgresRollbackSwitchedDelivery(ctx, ref, revision, bound, started)
	if err != nil {
		return noSwitch, noAuthorization, err
	}
	authorization, err := repository.readManagedPostgresRollbackServingAuthorization(
		ctx,
		ref,
		revision,
		bound,
		switched,
	)
	return switched, authorization, err
}

func (repository *Repository) readManagedPostgresRollbackServingAuthorization(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	bound managedPostgresRollbackAssignment,
	switched managedPostgresRollbackSwitchedDelivery,
) (managedPostgresRollbackServingAuthorization, error) {
	var zero managedPostgresRollbackServingAuthorization
	effect, err := executionplan.ManagedPostgresRollbackServingEffect(switched.delivery)
	if err != nil {
		return zero, err
	}
	grantKey, dispatchKey, receiptKey := managedPostgresRollbackServingGrantKey(
		ref.WorkID,
	), managedPostgresRollbackServingDispatchKey(
		ref.WorkID,
	), managedPostgresRollbackServingKey(
		ref.WorkID,
	)
	rows, err := repository.readExact(ctx, revision, grantKey, dispatchKey, receiptKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	loaded := managedPostgresRollbackServingAuthorization{
		grant: storedManagedPostgresRollbackServingGrant{Attempt: ref, Effect: effect,
			SwitchRevision: switched.delivery.SwitchRevision, SwitchProof: switched.delivery.SwitchProof},
		grantRevision:    rollbackOptionalRevision(rows[0]),
		dispatchRevision: rollbackOptionalRevision(rows[1]),
	}
	guards := append(
		switched.conditions,
		keyvalue.Condition{Key: grantKey, ModRevision: loaded.grantRevision},
		keyvalue.Condition{
			Key:         dispatchKey,
			ModRevision: loaded.dispatchRevision,
		},
		keyvalue.Condition{Key: receiptKey, ModRevision: rollbackOptionalRevision(rows[2])},
	)
	if row := rows[0]; row != nil {
		stored, err := decode[storedManagedPostgresRollbackServingGrant](
			managedPostgresRollbackServingGrantKind,
			row,
			grantKey,
			revision,
		)
		if err != nil || row.Version != 1 || row.ModRevision <= loaded.grant.SwitchRevision ||
			!validManagedPostgresRollbackSwitchTime(bound.view, stored.RecordedAt, switched.recordedAt) {
			return zero, conflict(
				"Managed PostgreSQL rollback serving reservation is inconsistent with its reverse switch",
			)
		}
		loaded.grant.RecordedAt = stored.RecordedAt
		if stored != loaded.grant {
			return zero, conflict("Managed PostgreSQL rollback serving reservation has a different reviewed effect")
		}
	}
	if row := rows[1]; row != nil {
		stored, err := decode[storedManagedPostgresRollbackServingDispatch](
			managedPostgresRollbackServingDispatchKind,
			row,
			dispatchKey,
			revision,
		)
		if err != nil || row.Version != 1 || row.ModRevision <= loaded.grantRevision ||
			stored.Attempt != ref || stored.GrantRevision != loaded.grantRevision {
			return zero, conflict("Managed PostgreSQL rollback policy dispatch has no exact serving reservation")
		}
		if stored.Takeover != nil {
			guard, err := repository.verifyManagedPostgresRollbackPolicyTakeoverDispatch(
				ctx,
				ref,
				revision,
				row.ModRevision,
				bound,
				switched,
				loaded,
				stored,
			)
			if err != nil {
				return zero, err
			}
			guards = append(guards, guard)
			if loaded.grantRevision == 0 {
				loaded.grantRevision = stored.Takeover.Recovery.Revision
				loaded.grant.RecordedAt = stored.Takeover.Recovery.AdmittedAt
			}
		} else {
			if loaded.grantRevision == 0 {
				return zero, conflict("Managed PostgreSQL rollback policy dispatch has no exact serving reservation")
			}
			if err := validateManagedPostgresRollbackServingBefore(bound.view, switched, loaded, stored.Before, stored.RecordedAt); err != nil {
				return zero, err
			}
		}
		loaded.dispatch = stored
	}
	if rows[2] != nil &&
		(bound.view.Checkpoint.Record == nil || bound.view.Checkpoint.Record.Sequence != 5 || loaded.dispatchRevision == 0) {
		return zero, conflict("Managed PostgreSQL rollback serving readback has no exact checkpoint and dispatch")
	}
	loaded.conditions = guards
	return loaded, nil
}

func validateManagedPostgresRollbackServingBefore(
	view workqueue.ResumeView,
	switched managedPostgresRollbackSwitchedDelivery,
	authorization managedPostgresRollbackServingAuthorization,
	before executionplan.ManagedPostgresRollbackServingReadback,
	recordedAt time.Time,
) error {
	if !validManagedPostgresRollbackSwitchTime(view, recordedAt, before.ObservedAt) ||
		before.ObservedAt.Before(authorization.grant.RecordedAt) ||
		recordedAt.Sub(before.ObservedAt) > postgresRollbackPreflightAge {
		return conflict(
			"Managed PostgreSQL rollback policy dispatch requires a fresh observation through the switched listener",
		)
	}
	return executionplan.ValidateManagedPostgresRollbackServingBefore(
		view.Attempt.Attempt,
		switched.delivery,
		executionplan.ManagedPostgresRollbackServingAdmission{
			Effect:     authorization.grant.Effect,
			Revision:   authorization.grantRevision,
			AdmittedAt: authorization.grant.RecordedAt,
		},
		before,
	)
}
