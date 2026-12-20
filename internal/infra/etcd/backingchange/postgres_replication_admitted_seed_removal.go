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
	postgresReplicationAdmittedSeedRemovalKind = "postgres-replication-admitted-seed-removal"
	postgresReplicationAdmittedSeedRemovedKind = "postgres-replication-admitted-seed-removed"
)

type storedPostgresReplicationAdmittedSeedRemoval struct {
	Forward          AttemptRef             `json:"forward"`
	Actor            workexecution.Identity `json:"actor"`
	ExecutorRevision int64                  `json:"executor_revision"`
	CustodyRevision  int64                  `json:"custody_revision"`
	CustodyEvidence  workexecution.Input    `json:"custody_evidence"`
	AdmittedAt       time.Time              `json:"admitted_at"`
	ExpiresAt        time.Time              `json:"expires_at"`
}

type storedPostgresReplicationAdmittedSeedRemoved struct {
	Forward          AttemptRef                                    `json:"forward"`
	ExecutorRevision int64                                         `json:"executor_revision"`
	GrantEvidence    workexecution.Input                           `json:"grant_evidence"`
	Removed          change.PostgresReplicationAdmittedSeedRemoved `json:"removed"`
	RecordedAt       time.Time                                     `json:"recorded_at"`
}

type InterruptedPostgresReplicationAdmittedSeedRemoval struct {
	InterruptedPostgresReplicationSeed
	CustodyRevision   int64
	Grant             change.PostgresReplicationAdmittedSeedRemovalGrant
	GrantEvidence     workexecution.Input
	Removed           change.PostgresReplicationAdmittedSeedRemoved
	RemovedRevision   int64
	RemovedEvidence   workexecution.Input
	removedRecordedAt time.Time
	custody           interruptedAdmittedSeedCustody
}

type interruptedAdmittedSeedCustody struct {
	Observation change.PostgresReplicationSeedObservation
	Revision    int64
	Evidence    workexecution.Input
	RecordedAt  time.Time
}

type PreparedInterruptedPostgresReplicationAdmittedSeedRemoval struct {
	Change         workqueue.Change
	Grant          change.PostgresReplicationAdmittedSeedRemovalGrant
	GrantEvidence  workexecution.Input
	ReplayRevision int64
}

type PreparedInterruptedPostgresReplicationAdmittedSeedRemoved struct {
	Change         workqueue.Change
	Removed        change.PostgresReplicationAdmittedSeedRemoved
	Evidence       workexecution.Input
	ReplayRevision int64
}

func postgresReplicationAdmittedSeedRemovalKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-admitted-seed-removal"
}

func postgresReplicationAdmittedSeedRemovedKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-admitted-seed-removed"
}

// ReadInterruptedPostgresReplicationAdmittedSeedRemoval pins the one exact
// helper launch and an immutable proof that it is absent or not running.
func (repository *Repository) ReadInterruptedPostgresReplicationAdmittedSeedRemoval(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity, at time.Time,
) (InterruptedPostgresReplicationAdmittedSeedRemoval, error) {
	var zero InterruptedPostgresReplicationAdmittedSeedRemoval
	seed, err := repository.ReadInterruptedPostgresReplicationSeed(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	return repository.readInterruptedAdmittedSeedRemoval(ctx, ref, revision, seed, at)
}

func (repository *Repository) readInterruptedAdmittedSeedRemoval(ctx context.Context, ref AttemptRef,
	revision int64, seed InterruptedPostgresReplicationSeed, at time.Time,
) (InterruptedPostgresReplicationAdmittedSeedRemoval, error) {
	var zero InterruptedPostgresReplicationAdmittedSeedRemoval
	actor := seed.Replacement
	grantKey, removedKey := postgresReplicationAdmittedSeedRemovalKey(
		ref.WorkID,
	), postgresReplicationAdmittedSeedRemovedKey(
		ref.WorkID,
	)
	rows, err := repository.readExact(ctx, revision, grantKey, removedKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	result := InterruptedPostgresReplicationAdmittedSeedRemoval{InterruptedPostgresReplicationSeed: seed}
	custodyActor := actor
	var saved storedPostgresReplicationAdmittedSeedRemoval
	if row := rows[0]; row != nil {
		saved, err = openInterruptedAdmittedSeedRemovalGrant(ref, revision, seed, row, at)
		if err != nil {
			return zero, err
		}
		custodyActor = saved.Actor
	}
	if err := repository.readInterruptedAdmittedSeedCustody(ctx, ref, revision, &result, custodyActor, at); err != nil {
		return zero, err
	}
	result.CustodyRevision = result.custody.Revision
	if row := rows[0]; row != nil {
		grant := change.PostgresReplicationAdmittedSeedRemovalGrant{Observation: result.custody.Observation,
			CustodyRevision: saved.CustodyRevision, Actor: saved.Actor, Revision: row.ModRevision,
			AdmittedAt: saved.AdmittedAt, ExpiresAt: saved.ExpiresAt, Replay: true}
		if result.CustodyRevision != saved.CustodyRevision || result.custody.Evidence != saved.CustodyEvidence ||
			result.custody.RecordedAt.After(saved.AdmittedAt) ||
			grant.Validate(seed.Forward, seed.Launch, seed.LaunchRevision, actor) != nil {
			return zero, invalidPostgresReplicationAdmittedSeedRemoval()
		}
		result.Grant, result.GrantEvidence = grant, evidence(row.Value, seed.Cutover.Plan)
	}
	if row := rows[1]; row != nil {
		if err := openInterruptedAdmittedSeedRemoved(ref, revision, &result, row, at); err != nil {
			return zero, err
		}
	}
	return result, nil
}

func openInterruptedAdmittedSeedRemovalGrant(ref AttemptRef, revision int64, seed InterruptedPostgresReplicationSeed,
	row *keyvalue.KeyValue, at time.Time,
) (storedPostgresReplicationAdmittedSeedRemoval, error) {
	var zero storedPostgresReplicationAdmittedSeedRemoval
	saved, err := decode[storedPostgresReplicationAdmittedSeedRemoval](postgresReplicationAdmittedSeedRemovalKind,
		row, postgresReplicationAdmittedSeedRemovalKey(ref.WorkID), revision)
	if err != nil || row.Version != 1 || saved.Forward != ref || saved.CustodyRevision >= row.ModRevision ||
		!validBridgeRetirementActor(ref.Executor, seed.Replacement, saved.Actor) ||
		!validPostgresReplicationSlotRetirementSession(
			seed.InterruptedPostgresReplicationSlot,
			saved.Actor,
			saved.ExecutorRevision,
			row.ModRevision,
		) ||
		saved.AdmittedAt.After(at) || saved.Actor != seed.Replacement && at.Before(saved.ExpiresAt) ||
		!saved.ExpiresAt.Equal(saved.AdmittedAt.Add(change.PostgresReplicationAdmittedSeedRemovalWindow)) {
		return zero, invalidPostgresReplicationAdmittedSeedRemoval()
	}
	return saved, nil
}

func (repository *Repository) readInterruptedAdmittedSeedCustody(ctx context.Context, ref AttemptRef, revision int64,
	scope *InterruptedPostgresReplicationAdmittedSeedRemoval, custodian workexecution.Identity, at time.Time,
) error {
	if scope.StopClaimed {
		stopped, err := repository.readInterruptedPostgresReplicationSeedStop(
			ctx,
			ref,
			revision,
			scope.InterruptedPostgresReplicationSeed,
			at,
		)
		if err != nil {
			return err
		}
		if stopped.StoppedRevision == 0 {
			return invalidPostgresReplicationAdmittedSeedRemoval()
		}
		scope.custody = interruptedAdmittedSeedCustody{
			Observation: stopped.Stopped.Observation,
			Revision:    stopped.StoppedRevision,
			Evidence:    stopped.StoppedEvidence,
			RecordedAt:  stopped.stoppedRecordedAt,
		}
		scope.Conditions = stopped.Conditions
		return nil
	}
	if custodian == scope.Replacement {
		scope.custody = interruptedAdmittedSeedCustody{
			Observation: scope.Observation,
			Revision:    scope.ObservationRevision,
			Evidence:    scope.ObservationEvidence,
			RecordedAt:  scope.ObservationRecordedAt,
		}
	} else {
		key := postgresReplicationSeedRecoveryObservationKey(ref.WorkID, custodian)
		rows, err := repository.readExact(ctx, revision, key)
		if err != nil {
			return err
		}
		defer keyvalue.ClearValues(rows)
		row := rows[0]
		if row == nil {
			return invalidPostgresReplicationAdmittedSeedRemoval()
		}
		saved, err := openInterruptedPostgresReplicationSeedObservation(ref, revision, scope.InterruptedPostgresReplicationSeed, custodian, row, at)
		if err != nil {
			return err
		}
		scope.custody = interruptedAdmittedSeedCustody{Observation: saved.Observation, Revision: row.ModRevision,
			Evidence: evidence(row.Value, scope.Cutover.Plan), RecordedAt: saved.RecordedAt}
		scope.Conditions, err = scope.joinReplicationCleanupConditions(scope.Conditions, []keyvalue.Condition{{Key: key, ModRevision: row.ModRevision}})
		if err != nil {
			return err
		}
	}
	if scope.custody.Revision <= max(scope.LaunchRevision, scope.SeedReceiptRevision) ||
		scope.custody.Evidence.Validate() != nil {
		return invalidPostgresReplicationAdmittedSeedRemoval()
	}
	switch scope.custody.Observation.State {
	case change.PostgresReplicationSeedCreated,
		change.PostgresReplicationSeedExited,
		change.PostgresReplicationSeedAbsent:
		return nil
	default:
		return invalidPostgresReplicationAdmittedSeedRemoval()
	}
}

func openInterruptedAdmittedSeedRemoved(
	ref AttemptRef,
	revision int64,
	scope *InterruptedPostgresReplicationAdmittedSeedRemoval,
	row *keyvalue.KeyValue,
	at time.Time,
) error {
	saved, err := decode[storedPostgresReplicationAdmittedSeedRemoved](postgresReplicationAdmittedSeedRemovedKind,
		row, postgresReplicationAdmittedSeedRemovedKey(ref.WorkID), revision)
	if err != nil || row.Version != 1 || scope.Grant.Revision == 0 || row.ModRevision <= scope.Grant.Revision ||
		saved.Forward != ref || saved.GrantEvidence != scope.GrantEvidence ||
		!validBridgeRetirementActor(ref.Executor, scope.Replacement, saved.Removed.Actor) ||
		!validPostgresReplicationSlotRetirementSession(
			scope.InterruptedPostgresReplicationSlot,
			saved.Removed.Actor,
			saved.ExecutorRevision,
			row.ModRevision,
		) ||
		saved.RecordedAt.After(
			at,
		) || !validInterruptedAdmittedSeedRemoved(*scope, saved.Removed, saved.Removed.Actor, saved.RecordedAt) {
		return invalidPostgresReplicationAdmittedSeedRemoval()
	}
	scope.Removed, scope.RemovedRevision, scope.RemovedEvidence = saved.Removed, row.ModRevision, evidence(
		row.Value,
		scope.Cutover.Plan,
	)
	scope.removedRecordedAt = saved.RecordedAt
	return nil
}

func (repository *Repository) PrepareInterruptedPostgresReplicationAdmittedSeedRemoval(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity, custodyRevision int64, at time.Time,
) (PreparedInterruptedPostgresReplicationAdmittedSeedRemoval, error) {
	var zero PreparedInterruptedPostgresReplicationAdmittedSeedRemoval
	scope, err := repository.ReadInterruptedPostgresReplicationAdmittedSeedRemoval(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	if custodyRevision != scope.CustodyRevision {
		return zero, invalidPostgresReplicationAdmittedSeedRemoval()
	}
	result := PreparedInterruptedPostgresReplicationAdmittedSeedRemoval{
		Change: workqueue.Change{Conditions: scope.Conditions},
	}
	if scope.Grant.Revision > 0 {
		result.Grant, result.GrantEvidence, result.ReplayRevision = scope.Grant, scope.GrantEvidence, scope.Grant.Revision
		return result, nil
	}
	grant := change.PostgresReplicationAdmittedSeedRemovalGrant{Observation: scope.custody.Observation,
		CustodyRevision: custodyRevision, Actor: actor, AdmittedAt: at, ExpiresAt: at.Add(change.PostgresReplicationAdmittedSeedRemovalWindow)}
	prospective := grant
	prospective.Revision = revision + 1
	if prospective.Validate(scope.Forward, scope.Launch, scope.LaunchRevision, actor) != nil ||
		len(scope.Conditions)+1 > scope.replicationCleanupGuardLimit() {
		return zero, invalidPostgresReplicationAdmittedSeedRemoval()
	}
	raw, err := encode(
		postgresReplicationAdmittedSeedRemovalKind,
		storedPostgresReplicationAdmittedSeedRemoval{Forward: ref, Actor: actor,
			ExecutorRevision: scope.executorRevision, CustodyRevision: custodyRevision, CustodyEvidence: scope.custody.Evidence,
			AdmittedAt: at, ExpiresAt: grant.ExpiresAt},
	)
	if err != nil {
		return zero, err
	}
	result.Grant, result.GrantEvidence = grant, evidence(raw, scope.Cutover.Plan)
	result.Change.Mutations = []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: postgresReplicationAdmittedSeedRemovalKey(ref.WorkID), Value: raw},
	}
	return result, nil
}

// PrepareInterruptedPostgresReplicationAdmittedSeedRemoved records positive
// absence without releasing the Slot or any storage or network claims.
func (repository *Repository) PrepareInterruptedPostgresReplicationAdmittedSeedRemoved(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	removed change.PostgresReplicationAdmittedSeedRemoved,
	at time.Time,
) (PreparedInterruptedPostgresReplicationAdmittedSeedRemoved, error) {
	var zero PreparedInterruptedPostgresReplicationAdmittedSeedRemoved
	scope, err := repository.ReadInterruptedPostgresReplicationAdmittedSeedRemoval(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	result := PreparedInterruptedPostgresReplicationAdmittedSeedRemoved{
		Change: workqueue.Change{Conditions: scope.Conditions},
	}
	if scope.RemovedRevision > 0 {
		if removed.Actor != actor || removed.Actor != scope.Removed.Actor ||
			removed.GrantRevision != scope.Removed.GrantRevision ||
			!removed.Observation.Equal(scope.Removed.Observation) {
			return zero, invalidPostgresReplicationAdmittedSeedRemoval()
		}
		result.Removed, result.Evidence, result.ReplayRevision = scope.Removed, scope.RemovedEvidence, scope.RemovedRevision
		return result, nil
	}
	if scope.Grant.Revision == 0 || !validInterruptedAdmittedSeedRemoved(scope, removed, actor, at) ||
		len(scope.Conditions)+1 > scope.replicationCleanupGuardLimit() {
		return zero, invalidPostgresReplicationAdmittedSeedRemoval()
	}
	raw, err := encode(
		postgresReplicationAdmittedSeedRemovedKind,
		storedPostgresReplicationAdmittedSeedRemoved{Forward: ref,
			ExecutorRevision: scope.executorRevision, GrantEvidence: scope.GrantEvidence, Removed: removed, RecordedAt: at},
	)
	if err != nil {
		return zero, err
	}
	result.Removed, result.Evidence = removed, evidence(raw, scope.Cutover.Plan)
	result.Change.Mutations = []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: postgresReplicationAdmittedSeedRemovedKey(ref.WorkID), Value: raw},
	}
	return result, nil
}

func validInterruptedAdmittedSeedRemoved(scope InterruptedPostgresReplicationAdmittedSeedRemoval,
	removed change.PostgresReplicationAdmittedSeedRemoved, actor workexecution.Identity, at time.Time,
) bool {
	return removed.Validate(scope.Grant, scope.Forward, scope.Launch, scope.LaunchRevision, actor) == nil &&
		freshPostgresReplicationStandbyObservation(removed.Observation.ObservedAt, scope.Grant.AdmittedAt, at)
}

func invalidPostgresReplicationAdmittedSeedRemoval() error {
	return conflict("PostgreSQL Seed removal requires exact non-running helper custody and positive absence")
}
