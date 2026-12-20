package backingchange

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const managedMissingNeverStartedKind = "managed-postgres-missing-primary-never-started"

type storedManagedMissingNeverStarted struct {
	Attempt          AttemptRef                            `json:"attempt"`
	Replacement      workexecution.Identity                `json:"replacement"`
	PriorAbsence     workexecution.Input                   `json:"prior_absence"`
	GrantRevision    int64                                 `json:"grant_revision"`
	DispatchRevision int64                                 `json:"dispatch_revision"`
	AdmittedAt       time.Time                             `json:"admitted_at"`
	Deadline         time.Time                             `json:"deadline"`
	Candidate        executionplan.DormantBackingCandidate `json:"candidate"`
	ObservedAt       time.Time                             `json:"observed_at"`
	RecordedAt       time.Time                             `json:"recorded_at"`
}

func managedMissingNeverStartedKey(ref AttemptRef) string {
	return StateKey(ref.WorkID) + "/postgres-enable/never-started/" + ref.AttemptID
}

// PrepareInterruptedManagedPostgresNeverStarted records only a positive
// post-deadline readback of the exact dispatch's dormant candidate. The
// existing dormant cleanup lane separately authorizes and rechecks removal.
func (repository *Repository) PrepareInterruptedManagedPostgresNeverStarted(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	report executionplan.InterruptedManagedPostgresStartScope,
	candidate executionplan.DormantBackingCandidate,
	observedAt, at time.Time,
) (PreparedReceipt, error) {
	var zero PreparedReceipt
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	plan, attempt := loaded.state.Plan, loaded.view.Attempt.Attempt
	if plan.PriorAbsence == nil || report.PriorAbsence != *plan.PriorAbsence ||
		report.Fence != (executionplan.PostgresRollbackFencedRuntime{}) ||
		!workexecution.SameAssignment(report.Forward, attempt) ||
		report.Forward.StartedAt == nil ||
		attempt.StartedAt == nil ||
		!report.Forward.StartedAt.Equal(*attempt.StartedAt) ||
		observedAt.Before(attempt.Deadline) ||
		observedAt.After(at) ||
		!recordcodec.IsCanonicalUTC(observedAt) ||
		!recordcodec.IsCanonicalUTC(at) {
		return zero, conflict(
			"Managed PostgreSQL dormant readback requires the exact missing-primary dispatch after its original deadline",
		)
	}
	expected := storedManagedMissingNeverStarted{
		Attempt:          ref,
		Replacement:      report.Replacement,
		PriorAbsence:     report.PriorAbsence,
		GrantRevision:    report.GrantRevision,
		DispatchRevision: report.DispatchRevision,
		AdmittedAt:       report.AdmittedAt,
		Deadline:         attempt.Deadline,
		Candidate:        candidate,
		ObservedAt:       observedAt,
		RecordedAt:       at,
	}
	saved, guard, err := repository.readManagedMissingNeverStarted(ctx, ref, revision, report.DispatchRevision)
	if err != nil {
		return zero, err
	}
	if guard.ModRevision > 0 {
		expected.RecordedAt = saved.RecordedAt
		executor, err := repository.readInterruptedManagedEndpointExecutor(ctx, ref, loaded, report.Replacement)
		if err != nil || saved != expected || at.Before(saved.RecordedAt) {
			return zero, conflict("Managed PostgreSQL dormant readback differs from the original committed observation")
		}
		guards := append(loaded.guards(ref), executor, guard)
		return PreparedReceipt{Change: workqueue.Change{Conditions: guards}, ReplayRevision: guard.ModRevision}, nil
	}
	scope, err := repository.readInterruptedManagedPostgresStart(ctx, ref, loaded, report.Replacement)
	if err != nil {
		return zero, err
	}
	defer clearInterruptedPostgresServingInputs(scope.Inputs)
	if scope.DispatchRevision == 0 || scope.GrantRevision != report.GrantRevision ||
		scope.DispatchRevision != report.DispatchRevision ||
		!scope.AdmittedAt.Equal(report.AdmittedAt) ||
		scope.Candidate != candidate ||
		at.Sub(observedAt) > postgresRollbackPreflightAge {
		return zero, conflict(
			"Managed PostgreSQL dormant readback is stale or differs from its consumed candidate Start",
		)
	}
	raw, err := encode(managedMissingNeverStartedKind, expected)
	if err != nil {
		return zero, err
	}
	return PreparedReceipt{Change: workqueue.Change{Conditions: scope.Conditions,
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: guard.Key, Value: raw}}}}, nil
}

func (repository *Repository) readManagedMissingNeverStartedGuard(
	ctx context.Context,
	ref AttemptRef,
	revision, dispatchRevision int64,
) (keyvalue.Condition, bool, error) {
	_, guard, err := repository.readManagedMissingNeverStarted(ctx, ref, revision, dispatchRevision)
	return guard, guard.ModRevision > 0, err
}

func (repository *Repository) readManagedMissingNeverStarted(
	ctx context.Context,
	ref AttemptRef,
	revision, dispatchRevision int64,
) (storedManagedMissingNeverStarted, keyvalue.Condition, error) {
	var zero storedManagedMissingNeverStarted
	key, startKey := managedMissingNeverStartedKey(ref), postgresCandidateStartKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key, startKey)
	if err != nil {
		return zero, keyvalue.Condition{}, err
	}
	defer keyvalue.ClearValues(rows)
	if rows[0] == nil {
		return zero, keyvalue.Condition{Key: key}, nil
	}
	saved, err := decode[storedManagedMissingNeverStarted](managedMissingNeverStartedKind, rows[0], key, revision)
	if err != nil || rows[0].Version != 1 || saved.Attempt != ref || saved.PriorAbsence.Validate() != nil ||
		saved.Replacement.Validate() != nil || saved.Replacement.Executor != workexecution.Agent || saved.Replacement.HostID != ref.Executor.HostID ||
		saved.Replacement.Generation <= ref.Executor.Generation ||
		!recordcodec.IsCanonicalUTC(
			saved.Deadline,
		) || !recordcodec.IsCanonicalUTC(saved.ObservedAt) || !recordcodec.IsCanonicalUTC(saved.RecordedAt) ||
		saved.ObservedAt.Before(
			saved.Deadline,
		) || saved.ObservedAt.After(saved.RecordedAt) || saved.RecordedAt.Sub(saved.ObservedAt) > postgresRollbackPreflightAge ||
		saved.DispatchRevision <= saved.GrantRevision || saved.DispatchRevision >= rows[0].ModRevision ||
		dispatchRevision > 0 && saved.DispatchRevision != dispatchRevision {
		return zero, keyvalue.Condition{}, conflict(
			"Managed PostgreSQL dormant terminal evidence changed after observation",
		)
	}
	dispatch, err := decode[storedPostgresCandidateStart](postgresCandidateStartKind, rows[1], startKey, revision)
	if err != nil || rows[1].Version != 1 || rows[1].ModRevision != saved.DispatchRevision || dispatch.Attempt != ref ||
		dispatch.Request != (PostgresCandidateStartRequest{GrantRevision: saved.GrantRevision, Candidate: saved.Candidate}) ||
		!dispatch.AdmittedAt.Equal(saved.AdmittedAt) || !saved.AdmittedAt.Before(saved.Deadline) {
		return zero, keyvalue.Condition{}, conflict(
			"Managed PostgreSQL dormant terminal evidence lost its consumed candidate Start",
		)
	}
	return saved, keyvalue.Condition{Key: key, ModRevision: rows[0].ModRevision}, nil
}
