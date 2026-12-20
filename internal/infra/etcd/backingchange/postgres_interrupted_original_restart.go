package backingchange

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresOriginalRecoveryRestartKind = "postgres-interrupted-restore-original-start-grant"

func postgresOriginalRecoveryRestartKey(ref AttemptRef) string {
	return StateKey(ref.WorkID) + "/interrupted-original-recovery/" + ref.AttemptID + "/start-original"
}

// PostgresOriginalRestartRequest independently rechecks original identity,
// configuration and storage after permanent candidate retirement.
type PostgresOriginalRestartRequest struct {
	RetiredRevision        int64                `json:"retired_revision"`
	Original               PostgresFencePresent `json:"original"`
	OriginalArtifactSHA256 string               `json:"original_artifact_sha256"`
	CandidateAbsent        bool                 `json:"candidate_absent"`
	ObservedAt             time.Time            `json:"observed_at"`
}

type storedPostgresOriginalRestart struct {
	Attempt            AttemptRef                     `json:"attempt"`
	Replacement        workexecution.Identity         `json:"replacement"`
	ReplacementProcess [16]byte                       `json:"replacement_process"`
	Plan               workexecution.Input            `json:"plan"`
	FinishedRetirement workexecution.Input            `json:"finished_retirement"`
	Request            PostgresOriginalRestartRequest `json:"request"`
	RecordedAt         time.Time                      `json:"recorded_at"`
	ExpiresAt          time.Time                      `json:"expires_at"`
}

type PreparedPostgresOriginalRestart struct {
	Change         workqueue.Change
	RecordedAt     time.Time
	ExpiresAt      time.Time
	ReplayRevision int64
}

// PrepareInterruptedPostgresOriginalRestart admits a single Start of the
// reviewed original, with restart policy still off. A replay conveys the old
// grant for readback only, including after the dispatch window closes.
func (repository *Repository) PrepareInterruptedPostgresOriginalRestart(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
	request PostgresOriginalRestartRequest,
	at time.Time,
) (PreparedPostgresOriginalRestart, error) {
	var zero PreparedPostgresOriginalRestart
	scope, err := repository.ReadInterruptedPostgresOriginalRecovery(ctx, ref, revision, replacement)
	if err != nil {
		return zero, err
	}
	defer clearInterruptedPostgresServingInputs(scope.Inputs)
	retired, retiredRevision, proof, guards, err := repository.readOriginalRecoveryRetired(ctx, ref, revision, scope)
	if err != nil {
		return zero, err
	}
	if !matchesOriginalRestartRequest(scope, retired, retiredRevision, request, at) {
		return zero, conflict(
			"PostgreSQL original restart requires exact stopped original and permanent candidate absence",
		)
	}
	key, runningKey := postgresOriginalRecoveryRestartKey(ref), postgresOriginalRecoveryRunningKey(ref)
	rows, err := repository.readExact(ctx, revision, key, runningKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	expected := storedPostgresOriginalRestart{Attempt: ref, Replacement: replacement, ReplacementProcess: scope.process,
		Plan: scope.Forward.Input, FinishedRetirement: proof, Request: request, RecordedAt: at.UTC(),
		ExpiresAt: at.UTC().Add(postgresRollbackPreflightAge)}
	guards = append(guards, keyvalue.Condition{Key: runningKey})
	if rows[1] != nil {
		return zero, conflict("PostgreSQL original restart already has a running receipt")
	}
	if row := rows[0]; row != nil {
		saved, err := openOriginalRecoveryRestart(row, key, revision, scope, retired, retiredRevision, proof)
		expected.RecordedAt, expected.ExpiresAt = saved.RecordedAt, saved.ExpiresAt
		if err != nil || saved != expected || at.Before(saved.RecordedAt) {
			return zero, conflict("PostgreSQL original start replay differs from the original authenticated grant")
		}
		return PreparedPostgresOriginalRestart{
			RecordedAt:     saved.RecordedAt,
			ExpiresAt:      saved.ExpiresAt,
			ReplayRevision: row.ModRevision,
			Change: workqueue.Change{
				Conditions: append(guards, keyvalue.Condition{Key: key, ModRevision: row.ModRevision}),
			},
		}, nil
	}
	if at.Sub(request.ObservedAt) > postgresRollbackPreflightAge {
		return zero, conflict("PostgreSQL original restart requires fresh stopped and absence readback")
	}
	raw, err := encode(postgresOriginalRecoveryRestartKind, expected)
	if err != nil {
		return zero, err
	}
	return PreparedPostgresOriginalRestart{RecordedAt: expected.RecordedAt, ExpiresAt: expected.ExpiresAt,
		Change: workqueue.Change{Conditions: append(guards, keyvalue.Condition{Key: key}),
			Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}}}, nil
}

func (repository *Repository) readOriginalRecoveryRetired(ctx context.Context, ref AttemptRef, revision int64,
	scope InterruptedPostgresOriginalRecoveryScope,
) (storedPostgresOriginalRecoveryRetired, int64, workexecution.Input, []keyvalue.Condition, error) {
	var zero storedPostgresOriginalRecoveryRetired
	grant, grantRevision, guards, err := repository.readOriginalRecoveryRetirement(ctx, ref, revision, scope)
	if err != nil {
		return zero, 0, workexecution.Input{}, nil, err
	}
	key := postgresOriginalRecoveryRetiredKey(ref)
	values, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, 0, workexecution.Input{}, nil, err
	}
	defer keyvalue.ClearValues(values)
	row := values[0]
	saved, err := decode[storedPostgresOriginalRecoveryRetired](postgresOriginalRecoveryRetiredKind, row, key, revision)
	if err != nil || row.Version != 1 || row.ModRevision <= grantRevision || saved.Attempt != ref ||
		saved.Replacement.Validate() != nil || saved.Replacement.HostID != ref.Executor.HostID ||
		saved.Replacement.Generation < grant.Replacement.Generation || saved.Replacement.Generation > scope.Replacement.Generation ||
		saved.ReplacementProcess == [16]byte{} || saved.Plan != scope.Forward.Input || saved.GrantRevision != grantRevision ||
		!recordcodec.IsCanonicalUTC(
			saved.RecordedAt,
		) || !matchesOriginalRecoveryRetired(scope, saved.Readback, grant, grantRevision, saved.RecordedAt) ||
		saved.RecordedAt.Sub(saved.Readback.Candidate.ObservedAt) > postgresRollbackPreflightAge {
		return zero, 0, workexecution.Input{}, nil, conflict(
			"PostgreSQL original restart has no exact durable candidate exclusion proof",
		)
	}
	return saved, row.ModRevision, evidence(
			row.Value,
			saved.Plan,
		), append(
			guards,
			keyvalue.Condition{Key: key, ModRevision: row.ModRevision},
		), nil
}

func openOriginalRecoveryRestart(
	row *keyvalue.KeyValue,
	key string,
	revision int64,
	scope InterruptedPostgresOriginalRecoveryScope,
	retired storedPostgresOriginalRecoveryRetired,
	retiredRevision int64,
	proof workexecution.Input,
) (storedPostgresOriginalRestart, error) {
	var zero storedPostgresOriginalRestart
	saved, err := decode[storedPostgresOriginalRestart](postgresOriginalRecoveryRestartKind, row, key, revision)
	if err != nil || row.Version != 1 || row.ModRevision <= retiredRevision ||
		saved.Attempt.TaskID != scope.Forward.TaskID ||
		saved.Attempt.WorkID != scope.Forward.WorkItemID ||
		saved.Attempt.AttemptID != scope.Forward.ID ||
		saved.Attempt.Executor != scope.Forward.Executor ||
		saved.Plan != scope.Forward.Input ||
		saved.FinishedRetirement != proof ||
		saved.Replacement.Validate() != nil ||
		saved.Replacement.HostID != scope.Replacement.HostID ||
		saved.Replacement.Generation < retired.Replacement.Generation ||
		saved.Replacement.Generation > scope.Replacement.Generation ||
		saved.ReplacementProcess == [16]byte{} ||
		!saved.ExpiresAt.Equal(saved.RecordedAt.Add(postgresRollbackPreflightAge)) ||
		!matchesOriginalRestartRequest(scope, retired, retiredRevision, saved.Request, saved.RecordedAt) ||
		saved.RecordedAt.Sub(saved.Request.ObservedAt) > postgresRollbackPreflightAge {
		return zero, conflict("PostgreSQL original start authority differs from its first grant and retired candidate")
	}
	return saved, nil
}

func matchesOriginalRestartRequest(
	scope InterruptedPostgresOriginalRecoveryScope,
	retired storedPostgresOriginalRecoveryRetired,
	retiredRevision int64,
	request PostgresOriginalRestartRequest,
	at time.Time,
) bool {
	return request.RetiredRevision == retiredRevision && request.Original == scope.FencedOriginal &&
		request.CandidateAbsent && request.OriginalArtifactSHA256 == scope.Original.AppliedArtifactSHA256 &&
		recordcodec.IsCanonicalUTC(request.ObservedAt) && recordcodec.IsCanonicalUTC(at.UTC()) &&
		!request.ObservedAt.Before(retired.RecordedAt) && !request.ObservedAt.After(at)
}
