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
	postgresReplicationSeedStopKind    = "postgres-replication-seed-stop"
	postgresReplicationSeedStoppedKind = "postgres-replication-seed-stopped"
)

type storedPostgresReplicationSeedStop struct {
	Forward             AttemptRef             `json:"forward"`
	Actor               workexecution.Identity `json:"actor"`
	ExecutorRevision    int64                  `json:"executor_revision"`
	ObservationRevision int64                  `json:"observation_revision"`
	ObservationEvidence workexecution.Input    `json:"observation_evidence"`
	AdmittedAt          time.Time              `json:"admitted_at"`
	ExpiresAt           time.Time              `json:"expires_at"`
}

type storedPostgresReplicationSeedStopped struct {
	Forward          AttemptRef                            `json:"forward"`
	ExecutorRevision int64                                 `json:"executor_revision"`
	GrantEvidence    workexecution.Input                   `json:"grant_evidence"`
	Stopped          change.PostgresReplicationSeedStopped `json:"stopped"`
	RecordedAt       time.Time                             `json:"recorded_at"`
}

type InterruptedPostgresReplicationSeedStop struct {
	InterruptedPostgresReplicationSeed
	Grant             change.PostgresReplicationSeedStopGrant
	GrantEvidence     workexecution.Input
	Stopped           change.PostgresReplicationSeedStopped
	StoppedRevision   int64
	StoppedEvidence   workexecution.Input
	stoppedRecordedAt time.Time
}

type PreparedInterruptedPostgresReplicationSeedStop struct {
	Change         workqueue.Change
	Grant          change.PostgresReplicationSeedStopGrant
	GrantEvidence  workexecution.Input
	ReplayRevision int64
}

type PreparedInterruptedPostgresReplicationSeedStopped struct {
	Change         workqueue.Change
	Stopped        change.PostgresReplicationSeedStopped
	Evidence       workexecution.Input
	ReplayRevision int64
}

func postgresReplicationSeedStopKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-seed-stop"
}

func postgresReplicationSeedStoppedKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-seed-stopped"
}

// ReadInterruptedPostgresReplicationSeedStop binds Stop to the original
// admitted launch and the exact durable observation of the running helper.
// Existing grants are available for readback only, including after replacement.
func (repository *Repository) ReadInterruptedPostgresReplicationSeedStop(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	at time.Time,
) (InterruptedPostgresReplicationSeedStop, error) {
	seed, err := repository.ReadInterruptedPostgresReplicationSeed(ctx, ref, revision, actor, at)
	if err != nil {
		return InterruptedPostgresReplicationSeedStop{}, err
	}
	return repository.readInterruptedPostgresReplicationSeedStop(ctx, ref, revision, seed, at)
}

func (repository *Repository) readInterruptedPostgresReplicationSeedStop(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	seed InterruptedPostgresReplicationSeed,
	at time.Time,
) (InterruptedPostgresReplicationSeedStop, error) {
	var zero InterruptedPostgresReplicationSeedStop
	if seed.SeedReceiptRevision != 0 {
		return zero, invalidPostgresReplicationSeedStop()
	}
	grantKey, stoppedKey := postgresReplicationSeedStopKey(ref.WorkID), postgresReplicationSeedStoppedKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, grantKey, stoppedKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	result := InterruptedPostgresReplicationSeedStop{InterruptedPostgresReplicationSeed: seed}
	guards := []keyvalue.Condition{{Key: grantKey}, {Key: stoppedKey}}
	if row := rows[0]; row != nil {
		if err := repository.openInterruptedSeedStopGrant(ctx, ref, revision, &result, row, at); err != nil {
			return zero, err
		}
		guards[0].ModRevision = row.ModRevision
	} else if seed.RemovalClaimed || seed.ObservationRevision == 0 || seed.Observation.State != change.PostgresReplicationSeedRunning {
		return zero, invalidPostgresReplicationSeedStop()
	}
	if row := rows[1]; row != nil {
		if err := openInterruptedSeedStopped(ref, revision, &result, row, at); err != nil {
			return zero, err
		}
		guards[1].ModRevision = row.ModRevision
	}
	result.Conditions, err = result.joinReplicationCleanupConditions(result.Conditions, guards)
	return result, err
}

func (repository *Repository) openInterruptedSeedStopGrant(ctx context.Context, ref AttemptRef, revision int64,
	scope *InterruptedPostgresReplicationSeedStop, row *keyvalue.KeyValue, at time.Time,
) error {
	saved, err := decode[storedPostgresReplicationSeedStop](
		postgresReplicationSeedStopKind,
		row,
		postgresReplicationSeedStopKey(ref.WorkID),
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
		!saved.ExpiresAt.Equal(saved.AdmittedAt.Add(change.PostgresReplicationSeedStopWindow)) {
		return invalidPostgresReplicationSeedStop()
	}
	key := postgresReplicationSeedRecoveryObservationKey(ref.WorkID, saved.Actor)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(rows)
	observationRow := rows[0]
	if observationRow == nil || observationRow.ModRevision != saved.ObservationRevision ||
		evidence(observationRow.Value, scope.Cutover.Plan) != saved.ObservationEvidence {
		return invalidPostgresReplicationSeedStop()
	}
	observed, err := openInterruptedPostgresReplicationSeedObservation(
		ref,
		revision,
		scope.InterruptedPostgresReplicationSeed,
		saved.Actor,
		observationRow,
		saved.AdmittedAt,
	)
	if err != nil || observed.ExecutorRevision > saved.ExecutorRevision {
		return invalidPostgresReplicationSeedStop()
	}
	grant := change.PostgresReplicationSeedStopGrant{
		Observation:         observed.Observation,
		ObservationRevision: saved.ObservationRevision,
		Actor:               saved.Actor,
		Revision:            row.ModRevision,
		AdmittedAt:          saved.AdmittedAt,
		ExpiresAt:           saved.ExpiresAt,
		Replay:              true,
	}
	if grant.Validate(scope.Forward, scope.Launch, scope.LaunchRevision, scope.Replacement) != nil {
		return invalidPostgresReplicationSeedStop()
	}
	scope.Grant, scope.GrantEvidence = grant, evidence(row.Value, scope.Cutover.Plan)
	scope.Conditions, err = scope.joinReplicationCleanupConditions(
		scope.Conditions,
		[]keyvalue.Condition{{Key: key, ModRevision: observationRow.ModRevision}},
	)
	return err
}

func openInterruptedSeedStopped(ref AttemptRef, revision int64, scope *InterruptedPostgresReplicationSeedStop,
	row *keyvalue.KeyValue, at time.Time,
) error {
	saved, err := decode[storedPostgresReplicationSeedStopped](
		postgresReplicationSeedStoppedKind,
		row,
		postgresReplicationSeedStoppedKey(ref.WorkID),
		revision,
	)
	if err != nil || row.Version != 1 || scope.Grant.Revision == 0 || row.ModRevision <= scope.Grant.Revision ||
		saved.Forward != ref || saved.GrantEvidence != scope.GrantEvidence ||
		!validBridgeRetirementActor(ref.Executor, scope.Replacement, saved.Stopped.Actor) ||
		!validPostgresReplicationSlotRetirementSession(
			scope.InterruptedPostgresReplicationSlot,
			saved.Stopped.Actor,
			saved.ExecutorRevision,
			row.ModRevision,
		) ||
		saved.RecordedAt.After(
			at,
		) || !validInterruptedSeedStopped(*scope, saved.Stopped, saved.Stopped.Actor, saved.RecordedAt) {
		return invalidPostgresReplicationSeedStop()
	}
	scope.Stopped, scope.StoppedRevision, scope.StoppedEvidence = saved.Stopped, row.ModRevision, evidence(
		row.Value,
		scope.Cutover.Plan,
	)
	scope.stoppedRecordedAt = saved.RecordedAt
	return nil
}

// PrepareInterruptedPostgresReplicationSeedStop grants one bounded dispatch.
// Exact replay exposes the original grant with Replay true and no mutations.
func (repository *Repository) PrepareInterruptedPostgresReplicationSeedStop(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	observationRevision int64,
	at time.Time,
) (PreparedInterruptedPostgresReplicationSeedStop, error) {
	var zero PreparedInterruptedPostgresReplicationSeedStop
	scope, err := repository.ReadInterruptedPostgresReplicationSeedStop(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	result := PreparedInterruptedPostgresReplicationSeedStop{Change: workqueue.Change{Conditions: scope.Conditions}}
	if scope.Grant.Revision > 0 {
		if observationRevision != scope.Grant.ObservationRevision {
			return zero, invalidPostgresReplicationSeedStop()
		}
		result.Grant, result.GrantEvidence, result.ReplayRevision = scope.Grant, scope.GrantEvidence, scope.Grant.Revision
		return result, nil
	}
	grant := change.PostgresReplicationSeedStopGrant{
		Observation:         scope.Observation,
		ObservationRevision: scope.ObservationRevision,
		Actor:               actor,
		AdmittedAt:          at,
		ExpiresAt:           at.Add(change.PostgresReplicationSeedStopWindow),
	}
	// The real grant revision is assigned by the transaction that creates its row.
	prospective := grant
	prospective.Revision = revision + 1
	if observationRevision != scope.ObservationRevision ||
		prospective.Validate(scope.Forward, scope.Launch, scope.LaunchRevision, actor) != nil ||
		len(scope.Conditions)+1 > scope.replicationCleanupGuardLimit() {
		return zero, invalidPostgresReplicationSeedStop()
	}
	raw, err := encode(postgresReplicationSeedStopKind, storedPostgresReplicationSeedStop{Forward: ref, Actor: actor,
		ExecutorRevision: scope.executorRevision, ObservationRevision: observationRevision, ObservationEvidence: scope.ObservationEvidence,
		AdmittedAt: at, ExpiresAt: grant.ExpiresAt})
	if err != nil {
		return zero, err
	}
	result.Grant, result.GrantEvidence = grant, evidence(raw, scope.Cutover.Plan)
	result.Change.Mutations = []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: postgresReplicationSeedStopKey(ref.WorkID), Value: raw},
	}
	return result, nil
}

// PrepareInterruptedPostgresReplicationSeedStopped records the exact process
// exit. Its receipt authorizes no deletion or settlement on its own.
func (repository *Repository) PrepareInterruptedPostgresReplicationSeedStopped(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	stopped change.PostgresReplicationSeedStopped,
	at time.Time,
) (PreparedInterruptedPostgresReplicationSeedStopped, error) {
	var zero PreparedInterruptedPostgresReplicationSeedStopped
	scope, err := repository.ReadInterruptedPostgresReplicationSeedStop(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	result := PreparedInterruptedPostgresReplicationSeedStopped{Change: workqueue.Change{Conditions: scope.Conditions}}
	if scope.StoppedRevision > 0 {
		if stopped.Actor != actor || stopped.Actor != scope.Stopped.Actor ||
			stopped.GrantRevision != scope.Stopped.GrantRevision ||
			!stopped.Observation.Equal(scope.Stopped.Observation) {
			return zero, invalidPostgresReplicationSeedStop()
		}
		result.Stopped, result.Evidence, result.ReplayRevision = scope.Stopped, scope.StoppedEvidence, scope.StoppedRevision
		return result, nil
	}
	if scope.Grant.Revision == 0 || !validInterruptedSeedStopped(scope, stopped, actor, at) ||
		len(scope.Conditions)+1 > scope.replicationCleanupGuardLimit() {
		return zero, invalidPostgresReplicationSeedStop()
	}
	raw, err := encode(postgresReplicationSeedStoppedKind, storedPostgresReplicationSeedStopped{Forward: ref,
		GrantEvidence: scope.GrantEvidence, ExecutorRevision: scope.executorRevision, Stopped: stopped, RecordedAt: at})
	if err != nil {
		return zero, err
	}
	result.Stopped, result.Evidence = stopped, evidence(raw, scope.Cutover.Plan)
	result.Change.Mutations = []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: postgresReplicationSeedStoppedKey(ref.WorkID), Value: raw},
	}
	return result, nil
}

func validInterruptedSeedStopped(
	scope InterruptedPostgresReplicationSeedStop,
	stopped change.PostgresReplicationSeedStopped,
	actor workexecution.Identity,
	at time.Time,
) bool {
	return stopped.Validate(scope.Grant, scope.Forward, scope.Launch, scope.LaunchRevision, actor) == nil &&
		freshPostgresReplicationStandbyObservation(stopped.Observation.ObservedAt, scope.Grant.AdmittedAt, at)
}

func invalidPostgresReplicationSeedStop() error {
	return conflict("PostgreSQL Seed stop requires its exact running helper and an unambiguous exit readback")
}
