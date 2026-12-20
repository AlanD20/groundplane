package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const (
	postgresOriginalRecoveryPolicyGrantKind   = "postgres-interrupted-restore-original-policy-grant"
	postgresOriginalRecoveryPolicyReceiptKind = "postgres-interrupted-restore-original-policy-receipt"
)

type PostgresOriginalRecoveryPolicyRequest struct {
	RunningRevision int64                                        `json:"running_revision"`
	Original        executionplan.PostgresRollbackStartedRuntime `json:"original"`
	CandidateAbsent bool                                         `json:"candidate_absent"`
	ObservedAt      time.Time                                    `json:"observed_at"`
}

type PostgresOriginalRecoveryPolicyReport struct {
	PostgresOriginalRecoveryPolicyRequest
	ActionRevision int64                `json:"action_revision"`
	Policy         change.RestartPolicy `json:"policy"`
}

type PreparedPostgresOriginalRecoveryPolicy struct {
	PreparedPostgresOriginalRecoveryInspection
	Policy     change.RestartPolicy
	RecordedAt time.Time
	ExpiresAt  time.Time
}

type storedPostgresOriginalRecoveryPolicy struct {
	Attempt    AttemptRef                           `json:"attempt"`
	Executor   workexecution.Identity               `json:"executor"`
	Process    [16]byte                             `json:"process"`
	Report     PostgresOriginalRecoveryPolicyReport `json:"report"`
	RecordedAt time.Time                            `json:"recorded_at"`
}

func postgresOriginalRecoveryPolicyKeys(ref AttemptRef) (string, string) {
	prefix := StateKey(ref.WorkID) + "/interrupted-original-recovery/" + ref.AttemptID
	return prefix + "/restart-policy", prefix + "/restart-policy-receipt"
}

// PrepareInterruptedPostgresOriginalRecoveryPolicy authorizes one restoration
// of the previously approved restart policy, after exact serving readback.
// An originally disabled policy requires no mutation.
func (repository *Repository) PrepareInterruptedPostgresOriginalRecoveryPolicy(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
	request PostgresOriginalRecoveryPolicyRequest,
	at time.Time,
) (PreparedPostgresOriginalRecoveryPolicy, error) {
	return repository.prepareOriginalRecoveryPolicy(ctx, ref, revision, replacement,
		PostgresOriginalRecoveryPolicyReport{PostgresOriginalRecoveryPolicyRequest: request}, at)
}

func (repository *Repository) PrepareInterruptedPostgresOriginalRecoveryPolicyReport(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
	report PostgresOriginalRecoveryPolicyReport,
	at time.Time,
) (PreparedPostgresOriginalRecoveryPolicy, error) {
	if report.ActionRevision <= 0 {
		return PreparedPostgresOriginalRecoveryPolicy{}, conflict(
			"PostgreSQL policy readback must name its committed action",
		)
	}
	return repository.prepareOriginalRecoveryPolicy(ctx, ref, revision, replacement, report, at)
}

func (repository *Repository) prepareOriginalRecoveryPolicy(ctx context.Context, ref AttemptRef, revision int64,
	replacement workexecution.Identity, report PostgresOriginalRecoveryPolicyReport, at time.Time,
) (PreparedPostgresOriginalRecoveryPolicy, error) {
	var zero PreparedPostgresOriginalRecoveryPolicy
	scope, err := repository.ReadInterruptedPostgresOriginalRecovery(ctx, ref, revision, replacement)
	if err != nil {
		return zero, err
	}
	defer clearInterruptedPostgresServingInputs(scope.Inputs)
	if postgresRestartOriginallyDisabled(scope.Original.Target) {
		return zero, conflict("PostgreSQL original restart policy was already disabled")
	}
	running, runningRev, guards, err := repository.readOriginalRecoveryRunning(ctx, ref, revision, scope)
	if err != nil {
		return zero, err
	}
	if !matchesOriginalRecoveryPolicyObservation(
		report.PostgresOriginalRecoveryPolicyRequest,
		running,
		runningRev,
		at,
	) {
		return zero, conflict(
			"PostgreSQL original restart policy requires the same serving original and excluded candidate",
		)
	}
	actionKey, receiptKey := postgresOriginalRecoveryPolicyKeys(ref)
	rows, err := repository.readExact(ctx, revision, actionKey, receiptKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	policy := scope.Original.Target.RestartPolicy
	request := storedPostgresOriginalRecoveryPolicy{
		Attempt:    ref,
		Executor:   replacement,
		Process:    scope.process,
		Report:     report,
		RecordedAt: at.UTC(),
	}
	key, kind := actionKey, postgresOriginalRecoveryPolicyGrantKind
	if report.ActionRevision == 0 {
		request.Report.Policy = policy
		if rows[1] != nil {
			return zero, conflict("PostgreSQL original policy action already has readback")
		}
		guards = append(guards, keyvalue.Condition{Key: receiptKey})
	} else {
		action, err := decode[storedPostgresOriginalRecoveryPolicy](postgresOriginalRecoveryPolicyGrantKind, rows[0], actionKey, revision)
		if err != nil || rows[0].Version != 1 || rows[0].ModRevision <= runningRev || rows[0].ModRevision != report.ActionRevision ||
			action.Attempt != ref || action.Report.Original != report.Original || action.Report.Policy != policy || report.Policy != policy ||
			action.Report.ActionRevision != 0 || !matchesOriginalRecoveryPolicyObservation(action.Report.PostgresOriginalRecoveryPolicyRequest,
			running, runningRev, action.RecordedAt) || report.ObservedAt.Before(action.RecordedAt) {
			return zero, conflict("PostgreSQL original policy readback differs from its single exact action")
		}
		key, kind = receiptKey, postgresOriginalRecoveryPolicyReceiptKind
		guards = append(guards, keyvalue.Condition{Key: actionKey, ModRevision: rows[0].ModRevision})
	}
	return prepareOriginalRecoveryPolicyRecord(rows, key, kind, revision, guards, request, at)
}

func prepareOriginalRecoveryPolicyRecord(
	rows []*keyvalue.KeyValue,
	key, kind string,
	revision int64,
	guards []keyvalue.Condition,
	expected storedPostgresOriginalRecoveryPolicy,
	at time.Time,
) (PreparedPostgresOriginalRecoveryPolicy, error) {
	prepared := PreparedPostgresOriginalRecoveryPolicy{
		Policy:     expected.Report.Policy,
		RecordedAt: at.UTC(),
		ExpiresAt:  at.UTC().Add(postgresRollbackPreflightAge),
	}
	for _, row := range rows {
		if row == nil || row.Key != key {
			continue
		}
		saved, err := decode[storedPostgresOriginalRecoveryPolicy](kind, row, key, revision)
		expected.RecordedAt = saved.RecordedAt
		if err != nil || row.Version != 1 || saved != expected || at.Before(saved.RecordedAt) {
			return PreparedPostgresOriginalRecoveryPolicy{}, conflict(
				"PostgreSQL original policy replay differs from its committed evidence",
			)
		}
		prepared.RecordedAt, prepared.ReplayRevision = saved.RecordedAt, row.ModRevision
		prepared.ExpiresAt = saved.RecordedAt.Add(postgresRollbackPreflightAge)
		prepared.Change.Conditions = append(guards, keyvalue.Condition{Key: key, ModRevision: row.ModRevision})
		return prepared, nil
	}
	if at.Sub(expected.Report.ObservedAt) > postgresRollbackPreflightAge {
		return PreparedPostgresOriginalRecoveryPolicy{}, conflict("PostgreSQL original policy readback must be fresh")
	}
	raw, err := encode(kind, expected)
	if err != nil {
		return PreparedPostgresOriginalRecoveryPolicy{}, err
	}
	prepared.Change = workqueue.Change{Conditions: append(guards, keyvalue.Condition{Key: key}),
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}}
	return prepared, nil
}

func (repository *Repository) readOriginalRecoveryRunning(ctx context.Context, ref AttemptRef, revision int64,
	scope InterruptedPostgresOriginalRecoveryScope,
) (storedPostgresOriginalRunning, int64, []keyvalue.Condition, error) {
	var zero storedPostgresOriginalRunning
	grant, grantRev, guards, err := repository.readOriginalRecoveryRestart(ctx, ref, revision, scope)
	if err != nil {
		return zero, 0, nil, err
	}
	key := postgresOriginalRecoveryRunningKey(ref)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, 0, nil, err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	saved, err := decode[storedPostgresOriginalRunning](postgresOriginalRecoveryRunningKind, row, key, revision)
	if err != nil || row.Version != 1 || row.ModRevision <= grantRev || saved.Attempt != ref ||
		saved.Plan != scope.Forward.Input ||
		saved.Observer.Validate() != nil ||
		saved.Observer.HostID != ref.Executor.HostID ||
		saved.Observer.Generation < grant.Replacement.Generation ||
		saved.Observer.Generation > scope.Replacement.Generation ||
		saved.ObserverProcess == [16]byte{} ||
		!matchesOriginalRecoveryRunning(scope, grant, grantRev, saved.Report, saved.RecordedAt) ||
		saved.RecordedAt.Sub(saved.Report.ObservedAt) > postgresRollbackPreflightAge {
		return zero, 0, nil, conflict("PostgreSQL original recovery does not have exact serving evidence")
	}
	return saved, row.ModRevision, append(guards, keyvalue.Condition{Key: key, ModRevision: row.ModRevision}), nil
}

func matchesOriginalRecoveryPolicyObservation(
	request PostgresOriginalRecoveryPolicyRequest,
	running storedPostgresOriginalRunning,
	runningRevision int64,
	at time.Time,
) bool {
	return request.RunningRevision == runningRevision && request.Original == running.Report.Original &&
		request.CandidateAbsent &&
		recordcodec.IsCanonicalUTC(request.ObservedAt) &&
		recordcodec.IsCanonicalUTC(at.UTC()) &&
		!request.ObservedAt.Before(running.RecordedAt) &&
		!request.ObservedAt.After(at)
}

func (repository *Repository) readOriginalRecoveryFinalPolicy(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	scope InterruptedPostgresOriginalRecoveryScope,
	running storedPostgresOriginalRunning,
	runningRevision int64,
	at time.Time,
) (int64, []keyvalue.Condition, error) {
	actionKey, resultKey := postgresOriginalRecoveryPolicyKeys(ref)
	values, err := repository.readExact(ctx, revision, actionKey, resultKey)
	if err != nil {
		return 0, nil, err
	}
	defer keyvalue.ClearValues(values)
	if postgresRestartOriginallyDisabled(scope.Original.Target) {
		if values[0] != nil || values[1] != nil {
			return 0, nil, conflict("PostgreSQL original had no approved policy action")
		}
		return 0, []keyvalue.Condition{{Key: actionKey}, {Key: resultKey}}, nil
	}
	action, err := decode[storedPostgresOriginalRecoveryPolicy](
		postgresOriginalRecoveryPolicyGrantKind,
		values[0],
		actionKey,
		revision,
	)
	if err != nil || values[0].Version != 1 || values[0].ModRevision <= runningRevision || action.Attempt != ref ||
		action.Report.ActionRevision != 0 || action.Report.Policy != scope.Original.Target.RestartPolicy ||
		!matchesOriginalRecoveryPolicyObservation(
			action.Report.PostgresOriginalRecoveryPolicyRequest,
			running,
			runningRevision,
			action.RecordedAt,
		) {
		return 0, nil, conflict("PostgreSQL original restoral lacks its approved restart policy action")
	}
	result, err := decode[storedPostgresOriginalRecoveryPolicy](
		postgresOriginalRecoveryPolicyReceiptKind,
		values[1],
		resultKey,
		revision,
	)
	if err != nil || values[1].Version != 1 || values[1].ModRevision <= values[0].ModRevision ||
		result.Attempt != ref ||
		result.Report.ActionRevision != values[0].ModRevision ||
		result.Report.Policy != action.Report.Policy ||
		result.RecordedAt.After(at) ||
		result.Report.ObservedAt.Before(action.RecordedAt) ||
		!matchesOriginalRecoveryPolicyObservation(
			result.Report.PostgresOriginalRecoveryPolicyRequest,
			running,
			runningRevision,
			result.RecordedAt,
		) {
		return 0, nil, conflict("PostgreSQL original restoral lacks exact approved restart policy readback")
	}
	return values[1].ModRevision, []keyvalue.Condition{{Key: actionKey, ModRevision: values[0].ModRevision},
		{Key: resultKey, ModRevision: values[1].ModRevision}}, nil
}
