package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const (
	postgresReplicationStandbyRemovalKind = "postgres-replication-standby-removal"
	postgresReplicationStandbyRemovedKind = "postgres-replication-standby-removed"
)

type storedPostgresReplicationStandbyRemoval struct {
	Forward          AttemptRef             `json:"forward"`
	Actor            workexecution.Identity `json:"actor"`
	ExecutorRevision int64                  `json:"executor_revision"`
	CustodyRevision  int64                  `json:"custody_revision"`
	CustodyEvidence  workexecution.Input    `json:"custody_evidence"`
	AdmittedAt       time.Time              `json:"admitted_at"`
	ExpiresAt        time.Time              `json:"expires_at"`
}

type storedPostgresReplicationStandbyRemoved struct {
	Forward          AttemptRef                               `json:"forward"`
	ExecutorRevision int64                                    `json:"executor_revision"`
	GrantEvidence    workexecution.Input                      `json:"grant_evidence"`
	Removed          change.PostgresReplicationStandbyRemoved `json:"removed"`
	RecordedAt       time.Time                                `json:"recorded_at"`
}

type InterruptedPostgresReplicationStandbyRemoval struct {
	InterruptedPostgresReplicationStandby
	CustodyRevision           int64
	CustodyObservation        change.PostgresReplicationStandbyRecoveryObservation
	CustodyEvidence           workexecution.Input
	RemovalGrant              change.PostgresReplicationStandbyRemovalGrant
	RemovalGrantEvidence      workexecution.Input
	RemovalRetryPrior         change.PostgresReplicationStandbyRemovalGrant
	RemovalRetryPriorEvidence workexecution.Input
	Removed                   change.PostgresReplicationStandbyRemoved
	RemovedRevision           int64
	RemovedEvidence           workexecution.Input
	removedRecordedAt         time.Time
	originalRemovalGrant      change.PostgresReplicationStandbyRemovalGrant
	originalRemovalEvidence   workexecution.Input
	custody                   interruptedStandbyCustody
}

type interruptedStandbyCustody struct {
	Observation change.PostgresReplicationStandbyRecoveryObservation
	Revision    int64
	Evidence    workexecution.Input
	RecordedAt  time.Time
}

type PreparedInterruptedPostgresReplicationStandbyRemoval struct {
	Change         workqueue.Change
	Grant          change.PostgresReplicationStandbyRemovalGrant
	GrantEvidence  workexecution.Input
	ReplayRevision int64
}

type PreparedInterruptedPostgresReplicationStandbyRemoved struct {
	Change         workqueue.Change
	Removed        change.PostgresReplicationStandbyRemoved
	Evidence       workexecution.Input
	ReplayRevision int64
}

func postgresReplicationStandbyRemovalKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-standby-removal"
}

func postgresReplicationStandbyRemovedKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-standby-removed"
}

func (repository *Repository) bindInterruptedPostgresReplicationStandbyRemovalGuards(ctx context.Context,
	workID string, revision int64, scope *InterruptedPostgresReplicationStandby,
) error {
	keys := []string{postgresReplicationStandbyRemovalKey(workID), postgresReplicationStandbyRemovedKey(workID),
		postgresReplicationStandbyRemovalRetryHeadKey(workID)}
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(rows)
	if (rows[1] != nil || rows[2] != nil) && rows[0] == nil {
		return invalidPostgresReplicationStandbyRemoval()
	}
	scope.StandbyRemovalClaimed = rows[0] != nil
	guards := make([]keyvalue.Condition, len(keys))
	for i, key := range keys {
		guards[i].Key = key
		if rows[i] != nil {
			guards[i].ModRevision = rows[i].ModRevision
		}
	}
	scope.Conditions, err = joinPostgresReplicationStandbyConditions(scope.Conditions, guards)
	return err
}

// ReadInterruptedPostgresReplicationStandbyRemoval pins the one exact
// candidate history and immutable evidence of a non-running lifecycle state.
func (repository *Repository) ReadInterruptedPostgresReplicationStandbyRemoval(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity, at time.Time,
) (InterruptedPostgresReplicationStandbyRemoval, error) {
	var zero InterruptedPostgresReplicationStandbyRemoval
	standby, err := repository.ReadInterruptedPostgresReplicationStandby(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	return repository.readInterruptedStandbyRemoval(ctx, ref, revision, standby, at)
}

func (repository *Repository) readInterruptedStandbyRemoval(ctx context.Context, ref AttemptRef,
	revision int64, standby InterruptedPostgresReplicationStandby, at time.Time,
) (InterruptedPostgresReplicationStandbyRemoval, error) {
	var zero InterruptedPostgresReplicationStandbyRemoval
	actor := standby.Replacement
	grantKey, removedKey := postgresReplicationStandbyRemovalKey(
		ref.WorkID,
	), postgresReplicationStandbyRemovedKey(
		ref.WorkID,
	)
	rows, err := repository.readExact(ctx, revision, grantKey, removedKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	result := InterruptedPostgresReplicationStandbyRemoval{InterruptedPostgresReplicationStandby: standby}
	custodyActor := actor
	var saved storedPostgresReplicationStandbyRemoval
	if row := rows[0]; row != nil {
		saved, err = openInterruptedStandbyRemovalGrant(ref, revision, standby, row, at)
		if err != nil {
			return zero, err
		}
		custodyActor = saved.Actor
	}
	if err := repository.readInterruptedStandbyCustody(ctx, ref, revision, &result, custodyActor, at); err != nil {
		return zero, err
	}
	result.CustodyRevision = result.custody.Revision
	result.CustodyObservation, result.CustodyEvidence = result.custody.Observation, result.custody.Evidence
	if row := rows[0]; row != nil {
		grant := change.PostgresReplicationStandbyRemovalGrant{Observation: result.custody.Observation,
			CustodyRevision: saved.CustodyRevision, Actor: saved.Actor, Revision: row.ModRevision,
			AdmittedAt: saved.AdmittedAt, ExpiresAt: saved.ExpiresAt, Replay: true}
		if result.CustodyRevision != saved.CustodyRevision || result.custody.Evidence != saved.CustodyEvidence ||
			result.custody.RecordedAt.After(saved.AdmittedAt) ||
			grant.Validate(
				standby.Forward,
				standby.Create,
				standby.Created,
				standby.CreatedRevision,
				standby.Launch,
				standby.LaunchRevision,
				actor,
			) != nil {
			return zero, invalidPostgresReplicationStandbyRemoval()
		}
		result.RemovalGrant, result.RemovalGrantEvidence = grant, evidence(row.Value, standby.Cutover.Plan)
		result.originalRemovalGrant, result.originalRemovalEvidence = grant, result.RemovalGrantEvidence
		if err := repository.readInterruptedStandbyRemovalRetry(ctx, ref, revision, &result, at); err != nil {
			return zero, err
		}
	}
	if row := rows[1]; row != nil {
		if err := openInterruptedStandbyRemoved(ref, revision, &result, row, at); err != nil {
			return zero, err
		}
	}
	return result, nil
}

func openInterruptedStandbyRemovalGrant(ref AttemptRef, revision int64, standby InterruptedPostgresReplicationStandby,
	row *keyvalue.KeyValue, at time.Time,
) (storedPostgresReplicationStandbyRemoval, error) {
	var zero storedPostgresReplicationStandbyRemoval
	saved, err := decode[storedPostgresReplicationStandbyRemoval](postgresReplicationStandbyRemovalKind,
		row, postgresReplicationStandbyRemovalKey(ref.WorkID), revision)
	if err != nil || row.Version != 1 || saved.Forward != ref || saved.CustodyRevision >= row.ModRevision ||
		!validBridgeRetirementActor(ref.Executor, standby.Replacement, saved.Actor) ||
		!validPostgresReplicationSlotRetirementSession(
			standby.InterruptedPostgresReplicationSlot,
			saved.Actor,
			saved.ExecutorRevision,
			row.ModRevision,
		) ||
		saved.AdmittedAt.After(at) || saved.Actor != standby.Replacement && at.Before(saved.ExpiresAt) ||
		!saved.ExpiresAt.Equal(saved.AdmittedAt.Add(change.PostgresReplicationStandbyRemovalWindow)) {
		return zero, invalidPostgresReplicationStandbyRemoval()
	}
	return saved, nil
}

func (repository *Repository) readInterruptedStandbyCustody(ctx context.Context, ref AttemptRef, revision int64,
	scope *InterruptedPostgresReplicationStandbyRemoval, custodian workexecution.Identity, at time.Time,
) error {
	if scope.StandbyStopClaimed {
		stopped, err := repository.readInterruptedPostgresReplicationStandbyStop(
			ctx,
			ref,
			revision,
			scope.InterruptedPostgresReplicationStandby,
			at,
		)
		if err != nil {
			return err
		}
		if stopped.StoppedRevision == 0 {
			return invalidPostgresReplicationStandbyRemoval()
		}
		scope.custody = interruptedStandbyCustody{
			Observation: stopped.Stopped.Observation,
			Revision:    stopped.StoppedRevision,
			Evidence:    stopped.StoppedEvidence,
			RecordedAt:  stopped.stoppedRecordedAt,
		}
		scope.Conditions = stopped.Conditions
		return nil
	}
	if custodian == scope.Replacement {
		scope.custody = interruptedStandbyCustody{
			Observation: scope.RecoveryObservation,
			Revision:    scope.RecoveryObservationRevision,
			Evidence:    scope.RecoveryObservationEvidence,
			RecordedAt:  scope.recoveryObservationRecordedAt,
		}
	} else {
		key := postgresReplicationStandbyRecoveryObservationKey(ref.WorkID, custodian)
		rows, err := repository.readExact(ctx, revision, key)
		if err != nil {
			return err
		}
		defer keyvalue.ClearValues(rows)
		row := rows[0]
		if row == nil {
			return invalidPostgresReplicationStandbyRemoval()
		}
		saved, err := openInterruptedPostgresReplicationStandbyObservation(ref, revision, scope.InterruptedPostgresReplicationStandby, custodian, row, at)
		if err != nil {
			return err
		}
		scope.custody = interruptedStandbyCustody{Observation: saved.Observation, Revision: row.ModRevision,
			Evidence: evidence(row.Value, scope.Cutover.Plan), RecordedAt: saved.RecordedAt}
		scope.Conditions, err = joinPostgresReplicationStandbyConditions(scope.Conditions, []keyvalue.Condition{{Key: key, ModRevision: row.ModRevision}})
		if err != nil {
			return err
		}
	}
	if scope.custody.Revision <= max(scope.Create.Revision, scope.CreatedRevision, scope.LaunchRevision) ||
		scope.custody.Evidence.Validate() != nil {
		return invalidPostgresReplicationStandbyRemoval()
	}
	switch scope.custody.Observation.State {
	case change.PostgresReplicationStandbyCreated,
		change.PostgresReplicationStandbyExited,
		change.PostgresReplicationStandbyAbsent:
		return nil
	default:
		return invalidPostgresReplicationStandbyRemoval()
	}
}

func openInterruptedStandbyRemoved(
	ref AttemptRef,
	revision int64,
	scope *InterruptedPostgresReplicationStandbyRemoval,
	row *keyvalue.KeyValue,
	at time.Time,
) error {
	saved, err := decode[storedPostgresReplicationStandbyRemoved](postgresReplicationStandbyRemovedKind,
		row, postgresReplicationStandbyRemovedKey(ref.WorkID), revision)
	if err != nil || row.Version != 1 || scope.RemovalGrant.Revision == 0 ||
		row.ModRevision <= scope.RemovalGrant.Revision ||
		saved.Forward != ref ||
		saved.GrantEvidence != scope.RemovalGrantEvidence ||
		!validBridgeRetirementActor(ref.Executor, scope.Replacement, saved.Removed.Actor) ||
		saved.Removed.Actor != scope.RemovalGrant.Actor && saved.ExecutorRevision <= scope.RemovalGrant.Revision ||
		!validPostgresReplicationSlotRetirementSession(
			scope.InterruptedPostgresReplicationSlot,
			saved.Removed.Actor,
			saved.ExecutorRevision,
			row.ModRevision,
		) ||
		saved.RecordedAt.After(
			at,
		) ||
		!validInterruptedStandbyRemoved(*scope, saved.Removed, saved.Removed.Actor, saved.RecordedAt) {
		return invalidPostgresReplicationStandbyRemoval()
	}
	scope.Removed, scope.RemovedRevision, scope.RemovedEvidence = saved.Removed, row.ModRevision, evidence(
		row.Value,
		scope.Cutover.Plan,
	)
	scope.removedRecordedAt = saved.RecordedAt
	return nil
}

func (repository *Repository) PrepareInterruptedPostgresReplicationStandbyRemoval(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity, custodyRevision int64, at time.Time,
) (PreparedInterruptedPostgresReplicationStandbyRemoval, error) {
	var zero PreparedInterruptedPostgresReplicationStandbyRemoval
	scope, err := repository.ReadInterruptedPostgresReplicationStandbyRemoval(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	if custodyRevision != scope.CustodyRevision {
		return zero, invalidPostgresReplicationStandbyRemoval()
	}
	result := PreparedInterruptedPostgresReplicationStandbyRemoval{
		Change: workqueue.Change{Conditions: scope.Conditions},
	}
	if scope.RemovalGrant.Revision > 0 {
		result.Grant, result.GrantEvidence, result.ReplayRevision = scope.RemovalGrant, scope.RemovalGrantEvidence, scope.RemovalGrant.Revision
		return result, nil
	}
	grant := change.PostgresReplicationStandbyRemovalGrant{Observation: scope.custody.Observation,
		CustodyRevision: custodyRevision, Actor: actor, AdmittedAt: at, ExpiresAt: at.Add(change.PostgresReplicationStandbyRemovalWindow)}
	prospective := grant
	prospective.Revision = revision + 1
	if prospective.Validate(
		scope.Forward,
		scope.Create,
		scope.Created,
		scope.CreatedRevision,
		scope.Launch,
		scope.LaunchRevision,
		actor,
	) != nil {
		return zero, invalidPostgresReplicationStandbyRemoval()
	}
	raw, err := encode(
		postgresReplicationStandbyRemovalKind,
		storedPostgresReplicationStandbyRemoval{Forward: ref, Actor: actor,
			ExecutorRevision: scope.executorRevision, CustodyRevision: custodyRevision, CustodyEvidence: scope.custody.Evidence,
			AdmittedAt: at, ExpiresAt: grant.ExpiresAt},
	)
	if err != nil {
		return zero, err
	}
	result.Grant, result.GrantEvidence = grant, evidence(raw, scope.Cutover.Plan)
	result.Change.Mutations = []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: postgresReplicationStandbyRemovalKey(ref.WorkID), Value: raw},
	}
	return result, nil
}

// PrepareInterruptedPostgresReplicationStandbyRemoved records positive
// absence without releasing any storage, network, or workload claims.
func (repository *Repository) PrepareInterruptedPostgresReplicationStandbyRemoved(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	removed change.PostgresReplicationStandbyRemoved,
	at time.Time,
) (PreparedInterruptedPostgresReplicationStandbyRemoved, error) {
	var zero PreparedInterruptedPostgresReplicationStandbyRemoved
	scope, err := repository.ReadInterruptedPostgresReplicationStandbyRemoval(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	result := PreparedInterruptedPostgresReplicationStandbyRemoved{
		Change: workqueue.Change{Conditions: scope.Conditions},
	}
	if scope.RemovedRevision > 0 {
		if removed.Actor != actor || removed.Actor != scope.Removed.Actor ||
			removed.GrantRevision != scope.Removed.GrantRevision ||
			!removed.Observation.Equal(scope.Removed.Observation) {
			return zero, invalidPostgresReplicationStandbyRemoval()
		}
		result.Removed, result.Evidence, result.ReplayRevision = scope.Removed, scope.RemovedEvidence, scope.RemovedRevision
		return result, nil
	}
	if scope.RemovalGrant.Revision == 0 || !validInterruptedStandbyRemoved(scope, removed, actor, at) {
		return zero, invalidPostgresReplicationStandbyRemoval()
	}
	raw, err := encode(
		postgresReplicationStandbyRemovedKind,
		storedPostgresReplicationStandbyRemoved{Forward: ref,
			ExecutorRevision: scope.executorRevision, GrantEvidence: scope.RemovalGrantEvidence, Removed: removed, RecordedAt: at},
	)
	if err != nil {
		return zero, err
	}
	result.Removed, result.Evidence = removed, evidence(raw, scope.Cutover.Plan)
	result.Change.Mutations = []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: postgresReplicationStandbyRemovedKey(ref.WorkID), Value: raw},
	}
	return result, nil
}

func validInterruptedStandbyRemoved(scope InterruptedPostgresReplicationStandbyRemoval,
	removed change.PostgresReplicationStandbyRemoved, actor workexecution.Identity, at time.Time,
) bool {
	return removed.Validate(
		scope.RemovalGrant,
		scope.Forward,
		scope.Create,
		scope.Created,
		scope.CreatedRevision,
		scope.Launch,
		scope.LaunchRevision,
		actor,
	) == nil &&
		freshPostgresReplicationStandbyObservation(removed.Observation.ObservedAt, scope.RemovalGrant.AdmittedAt, at)
}

func invalidPostgresReplicationStandbyRemoval() error {
	return conflict("PostgreSQL standby removal requires exact non-running candidate custody and positive absence")
}
