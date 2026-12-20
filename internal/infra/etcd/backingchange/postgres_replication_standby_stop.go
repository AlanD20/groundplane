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
	postgresReplicationStandbyStopKind    = "postgres-replication-standby-stop"
	postgresReplicationStandbyStoppedKind = "postgres-replication-standby-stopped"
)

type storedPostgresReplicationStandbyStop struct {
	Forward             AttemptRef             `json:"forward"`
	Actor               workexecution.Identity `json:"actor"`
	ExecutorRevision    int64                  `json:"executor_revision"`
	ObservationRevision int64                  `json:"observation_revision"`
	ObservationEvidence workexecution.Input    `json:"observation_evidence"`
	AdmittedAt          time.Time              `json:"admitted_at"`
	ExpiresAt           time.Time              `json:"expires_at"`
}

type storedPostgresReplicationStandbyStopped struct {
	Forward          AttemptRef                               `json:"forward"`
	ExecutorRevision int64                                    `json:"executor_revision"`
	GrantEvidence    workexecution.Input                      `json:"grant_evidence"`
	Stopped          change.PostgresReplicationStandbyStopped `json:"stopped"`
	RecordedAt       time.Time                                `json:"recorded_at"`
}

type InterruptedPostgresReplicationStandbyStop struct {
	InterruptedPostgresReplicationStandby
	StopGrant                 change.PostgresReplicationStandbyStopGrant
	StopGrantEvidence         workexecution.Input
	StopObservationEvidence   workexecution.Input
	StopRetryPrior            change.PostgresReplicationStandbyStopGrant
	StopRetryPriorEvidence    workexecution.Input
	originalStopGrantRevision int64
	originalStopGrantEvidence workexecution.Input
	Stopped                   change.PostgresReplicationStandbyStopped
	StoppedRevision           int64
	StoppedEvidence           workexecution.Input
	stoppedRecordedAt         time.Time
}

type PreparedInterruptedPostgresReplicationStandbyStop struct {
	Change         workqueue.Change
	Grant          change.PostgresReplicationStandbyStopGrant
	GrantEvidence  workexecution.Input
	ReplayRevision int64
}

type PreparedInterruptedPostgresReplicationStandbyStopped struct {
	Change         workqueue.Change
	Stopped        change.PostgresReplicationStandbyStopped
	Evidence       workexecution.Input
	ReplayRevision int64
}

func postgresReplicationStandbyStopKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-standby-stop"
}

func postgresReplicationStandbyStoppedKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-standby-stopped"
}

func (repository *Repository) bindInterruptedPostgresReplicationStandbyStopGuards(ctx context.Context, workID string,
	revision int64, scope *InterruptedPostgresReplicationStandby,
) error {
	keys := []string{
		postgresReplicationStandbyStopKey(workID),
		postgresReplicationStandbyStoppedKey(workID),
		postgresReplicationStandbyStopRetryHeadKey(workID),
	}
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(rows)
	if (rows[1] != nil || rows[2] != nil) && rows[0] == nil {
		return invalidPostgresReplicationStandbyStop()
	}
	scope.StandbyStopClaimed = rows[0] != nil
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

// ReadInterruptedPostgresReplicationStandbyStop binds Stop to the original
// admitted launch and the exact durable observation of the running standby.
// Existing grants are available for readback only, including after replacement.
func (repository *Repository) ReadInterruptedPostgresReplicationStandbyStop(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	at time.Time,
) (InterruptedPostgresReplicationStandbyStop, error) {
	standby, err := repository.ReadInterruptedPostgresReplicationStandby(ctx, ref, revision, actor, at)
	if err != nil {
		return InterruptedPostgresReplicationStandbyStop{}, err
	}
	return repository.readInterruptedPostgresReplicationStandbyStop(ctx, ref, revision, standby, at)
}

func (repository *Repository) readInterruptedPostgresReplicationStandbyStop(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	standby InterruptedPostgresReplicationStandby,
	at time.Time,
) (InterruptedPostgresReplicationStandbyStop, error) {
	var zero InterruptedPostgresReplicationStandbyStop
	grantKey, stoppedKey := postgresReplicationStandbyStopKey(
		ref.WorkID,
	), postgresReplicationStandbyStoppedKey(
		ref.WorkID,
	)
	rows, err := repository.readExact(ctx, revision, grantKey, stoppedKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	result := InterruptedPostgresReplicationStandbyStop{InterruptedPostgresReplicationStandby: standby}
	guards := []keyvalue.Condition{{Key: grantKey}, {Key: stoppedKey}}
	if row := rows[0]; row != nil {
		if err := repository.openInterruptedStandbyStopGrant(ctx, ref, revision, &result, row, at); err != nil {
			return zero, err
		}
		guards[0].ModRevision = row.ModRevision
		if err := repository.readInterruptedStandbyStopRetry(ctx, ref, revision, &result, at); err != nil {
			return zero, err
		}
	} else if standby.StandbyRemovalClaimed || standby.RecoveryObservationRevision == 0 ||
		standby.RecoveryObservation.State != change.PostgresReplicationStandbyRunning {
		return zero, invalidPostgresReplicationStandbyStop()
	}
	if row := rows[1]; row != nil {
		if err := openInterruptedStandbyStopped(ref, revision, &result, row, at); err != nil {
			return zero, err
		}
		guards[1].ModRevision = row.ModRevision
	}
	result.Conditions, err = joinPostgresReplicationStandbyConditions(result.Conditions, guards)
	return result, err
}

func (repository *Repository) openInterruptedStandbyStopGrant(ctx context.Context, ref AttemptRef, revision int64,
	scope *InterruptedPostgresReplicationStandbyStop, row *keyvalue.KeyValue, at time.Time,
) error {
	saved, err := decode[storedPostgresReplicationStandbyStop](
		postgresReplicationStandbyStopKind,
		row,
		postgresReplicationStandbyStopKey(ref.WorkID),
		revision,
	)
	if err != nil || row.Version != 1 || saved.Forward != ref || saved.ObservationRevision >= row.ModRevision ||
		!validBridgeRetirementActor(ref.Executor, scope.Replacement, saved.Actor) ||
		!validPostgresReplicationSlotRetirementSession(
			scope.InterruptedPostgresReplicationSlot,
			saved.Actor,
			saved.ExecutorRevision,
			row.ModRevision,
		) ||
		saved.AdmittedAt.After(at) || saved.Actor != scope.Replacement && at.Before(saved.ExpiresAt) ||
		!saved.ExpiresAt.Equal(saved.AdmittedAt.Add(change.PostgresReplicationStandbyStopWindow)) {
		return invalidPostgresReplicationStandbyStop()
	}
	key := postgresReplicationStandbyRecoveryObservationKey(ref.WorkID, saved.Actor)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(rows)
	observationRow := rows[0]
	if observationRow == nil || observationRow.ModRevision != saved.ObservationRevision ||
		evidence(observationRow.Value, scope.Cutover.Plan) != saved.ObservationEvidence {
		return invalidPostgresReplicationStandbyStop()
	}
	observed, err := openInterruptedPostgresReplicationStandbyObservation(
		ref,
		revision,
		scope.InterruptedPostgresReplicationStandby,
		saved.Actor,
		observationRow,
		saved.AdmittedAt,
	)
	if err != nil || observed.ExecutorRevision > saved.ExecutorRevision {
		return invalidPostgresReplicationStandbyStop()
	}
	grant := change.PostgresReplicationStandbyStopGrant{
		Observation:         observed.Observation,
		ObservationRevision: saved.ObservationRevision,
		Actor:               saved.Actor,
		Revision:            row.ModRevision,
		AdmittedAt:          saved.AdmittedAt,
		ExpiresAt:           saved.ExpiresAt,
		Replay:              true,
	}
	if grant.Validate(
		scope.Forward,
		scope.Create,
		scope.Created,
		scope.CreatedRevision,
		scope.Launch,
		scope.LaunchRevision,
		scope.Replacement,
	) != nil {
		return invalidPostgresReplicationStandbyStop()
	}
	scope.StopGrant, scope.StopGrantEvidence = grant, evidence(row.Value, scope.Cutover.Plan)
	scope.originalStopGrantRevision, scope.originalStopGrantEvidence = grant.Revision, scope.StopGrantEvidence
	scope.StopObservationEvidence = saved.ObservationEvidence
	scope.Conditions, err = joinPostgresReplicationStandbyConditions(
		scope.Conditions,
		[]keyvalue.Condition{{Key: key, ModRevision: observationRow.ModRevision}},
	)
	return err
}

func openInterruptedStandbyStopped(ref AttemptRef, revision int64, scope *InterruptedPostgresReplicationStandbyStop,
	row *keyvalue.KeyValue, at time.Time,
) error {
	saved, err := decode[storedPostgresReplicationStandbyStopped](
		postgresReplicationStandbyStoppedKind,
		row,
		postgresReplicationStandbyStoppedKey(ref.WorkID),
		revision,
	)
	if err != nil || row.Version != 1 || scope.StopGrant.Revision == 0 || row.ModRevision <= scope.StopGrant.Revision ||
		saved.Forward != ref || saved.GrantEvidence != scope.StopGrantEvidence ||
		!validBridgeRetirementActor(ref.Executor, scope.Replacement, saved.Stopped.Actor) ||
		!validPostgresReplicationSlotRetirementSession(
			scope.InterruptedPostgresReplicationSlot,
			saved.Stopped.Actor,
			saved.ExecutorRevision,
			row.ModRevision,
		) ||
		saved.RecordedAt.After(
			at,
		) || !validInterruptedStandbyStopped(*scope, saved.Stopped, saved.Stopped.Actor, saved.RecordedAt) {
		return invalidPostgresReplicationStandbyStop()
	}
	scope.Stopped, scope.StoppedRevision, scope.StoppedEvidence = saved.Stopped, row.ModRevision, evidence(
		row.Value,
		scope.Cutover.Plan,
	)
	scope.stoppedRecordedAt = saved.RecordedAt
	return nil
}

// PrepareInterruptedPostgresReplicationStandbyStop grants one bounded dispatch.
// Exact replay exposes the original grant with Replay true and no mutations.
func (repository *Repository) PrepareInterruptedPostgresReplicationStandbyStop(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	observationRevision int64,
	at time.Time,
) (PreparedInterruptedPostgresReplicationStandbyStop, error) {
	var zero PreparedInterruptedPostgresReplicationStandbyStop
	scope, err := repository.ReadInterruptedPostgresReplicationStandbyStop(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	result := PreparedInterruptedPostgresReplicationStandbyStop{Change: workqueue.Change{Conditions: scope.Conditions}}
	if scope.StopGrant.Revision > 0 {
		if observationRevision != scope.StopGrant.ObservationRevision {
			return zero, invalidPostgresReplicationStandbyStop()
		}
		result.Grant, result.GrantEvidence, result.ReplayRevision = scope.StopGrant, scope.StopGrantEvidence, scope.StopGrant.Revision
		return result, nil
	}
	grant := change.PostgresReplicationStandbyStopGrant{
		Observation:         scope.RecoveryObservation,
		ObservationRevision: scope.RecoveryObservationRevision,
		Actor:               actor,
		AdmittedAt:          at,
		ExpiresAt:           at.Add(change.PostgresReplicationStandbyStopWindow),
	}
	// The real grant revision is assigned by the transaction that creates its row.
	prospective := grant
	prospective.Revision = revision + 1
	if observationRevision != scope.RecoveryObservationRevision ||
		prospective.Validate(
			scope.Forward,
			scope.Create,
			scope.Created,
			scope.CreatedRevision,
			scope.Launch,
			scope.LaunchRevision,
			actor,
		) != nil ||
		len(scope.Conditions) > keyvalue.MaximumDirectPostgresRestoreOperationsPerArm {
		return zero, invalidPostgresReplicationStandbyStop()
	}
	raw, err := encode(
		postgresReplicationStandbyStopKind,
		storedPostgresReplicationStandbyStop{Forward: ref, Actor: actor,
			ExecutorRevision: scope.executorRevision, ObservationRevision: observationRevision, ObservationEvidence: scope.RecoveryObservationEvidence,
			AdmittedAt: at, ExpiresAt: grant.ExpiresAt},
	)
	if err != nil {
		return zero, err
	}
	result.Grant, result.GrantEvidence = grant, evidence(raw, scope.Cutover.Plan)
	result.Change.Mutations = []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: postgresReplicationStandbyStopKey(ref.WorkID), Value: raw},
	}
	return result, nil
}

// PrepareInterruptedPostgresReplicationStandbyStopped records the exact process
// exit. Its receipt authorizes no deletion or settlement on its own.
func (repository *Repository) PrepareInterruptedPostgresReplicationStandbyStopped(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	stopped change.PostgresReplicationStandbyStopped,
	at time.Time,
) (PreparedInterruptedPostgresReplicationStandbyStopped, error) {
	var zero PreparedInterruptedPostgresReplicationStandbyStopped
	scope, err := repository.ReadInterruptedPostgresReplicationStandbyStop(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	result := PreparedInterruptedPostgresReplicationStandbyStopped{
		Change: workqueue.Change{Conditions: scope.Conditions},
	}
	if scope.StoppedRevision > 0 {
		if stopped.Actor != actor || stopped.Actor != scope.Stopped.Actor ||
			stopped.GrantRevision != scope.Stopped.GrantRevision ||
			!stopped.Observation.Equal(scope.Stopped.Observation) {
			return zero, invalidPostgresReplicationStandbyStop()
		}
		result.Stopped, result.Evidence, result.ReplayRevision = scope.Stopped, scope.StoppedEvidence, scope.StoppedRevision
		return result, nil
	}
	if scope.StopGrant.Revision == 0 || !validInterruptedStandbyStopped(scope, stopped, actor, at) ||
		len(scope.Conditions) > keyvalue.MaximumDirectPostgresRestoreOperationsPerArm {
		return zero, invalidPostgresReplicationStandbyStop()
	}
	raw, err := encode(postgresReplicationStandbyStoppedKind, storedPostgresReplicationStandbyStopped{Forward: ref,
		GrantEvidence: scope.StopGrantEvidence, ExecutorRevision: scope.executorRevision, Stopped: stopped, RecordedAt: at})
	if err != nil {
		return zero, err
	}
	result.Stopped, result.Evidence = stopped, evidence(raw, scope.Cutover.Plan)
	result.Change.Mutations = []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: postgresReplicationStandbyStoppedKey(ref.WorkID), Value: raw},
	}
	return result, nil
}

func validInterruptedStandbyStopped(
	scope InterruptedPostgresReplicationStandbyStop,
	stopped change.PostgresReplicationStandbyStopped,
	actor workexecution.Identity,
	at time.Time,
) bool {
	return stopped.Validate(
		scope.StopGrant,
		scope.Forward,
		scope.Create,
		scope.Created,
		scope.CreatedRevision,
		scope.Launch,
		scope.LaunchRevision,
		actor,
	) == nil &&
		freshPostgresReplicationStandbyObservation(stopped.Observation.ObservedAt, scope.StopGrant.AdmittedAt, at)
}

func invalidPostgresReplicationStandbyStop() error {
	return conflict(
		"PostgreSQL private standby stop requires its exact running private standby and an unambiguous exit readback",
	)
}
