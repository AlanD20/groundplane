package backingchange

import (
	"context"
	"strconv"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresOriginalRecoveryInspectionKind = "postgres-interrupted-restore-original-inspection"

func postgresOriginalRecoveryInspectionKey(ref AttemptRef, replacement workexecution.Identity) string {
	return StateKey(ref.WorkID) + "/interrupted-original-recovery/" + ref.AttemptID + "/inspection/" +
		strconv.FormatUint(replacement.Generation, 10)
}

// InterruptedPostgresOriginalRecoveryObservation is physical readback only.
// The Candidate must have a proven never-started Docker generation with no
// serving endpoint. Original must still be the same clean, restart-off exit.
type InterruptedPostgresOriginalRecoveryObservation struct {
	FenceRevision           int64                                 `json:"fence_revision"`
	EnableGrantRevision     int64                                 `json:"enable_grant_revision"`
	StartDispatchRevision   int64                                 `json:"start_dispatch_revision"`
	FinalDataRevision       int64                                 `json:"final_data_revision"`
	DispatchAdmittedAt      time.Time                             `json:"dispatch_admitted_at"`
	Original                PostgresFencePresent                  `json:"original"`
	Candidate               executionplan.DormantBackingCandidate `json:"candidate"`
	CandidateNeverStarted   bool                                  `json:"candidate_never_started"`
	CandidateRestartPolicy  string                                `json:"candidate_restart_policy"`
	CandidateEndpointAbsent bool                                  `json:"candidate_endpoint_absent"`
	ObservedAt              time.Time                             `json:"observed_at"`
}

type storedPostgresOriginalRecoveryInspection struct {
	Attempt            AttemptRef                                     `json:"attempt"`
	Replacement        workexecution.Identity                         `json:"replacement"`
	ReplacementProcess [16]byte                                       `json:"replacement_process"`
	Plan               workexecution.Input                            `json:"plan"`
	Observation        InterruptedPostgresOriginalRecoveryObservation `json:"observation"`
	RecordedAt         time.Time                                      `json:"recorded_at"`
}

type PreparedPostgresOriginalRecoveryInspection struct {
	Change         workqueue.Change
	ReplayRevision int64
}

// PrepareInterruptedPostgresOriginalRecoveryInspection records the fresh exact
// stopped pair without dispatching a Docker call. It does not grant original
// restart. A later stage must prove permanent candidate exclusion first.
func (repository *Repository) PrepareInterruptedPostgresOriginalRecoveryInspection(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
	observation InterruptedPostgresOriginalRecoveryObservation,
	at time.Time,
) (PreparedPostgresOriginalRecoveryInspection, error) {
	var zero PreparedPostgresOriginalRecoveryInspection
	scope, err := repository.ReadInterruptedPostgresOriginalRecovery(ctx, ref, revision, replacement)
	if err != nil {
		return zero, err
	}
	defer clearInterruptedPostgresServingInputs(scope.Inputs)
	if !recordcodec.IsCanonicalUTC(at.UTC()) ||
		!matchesInterruptedPostgresOriginalRecoveryObservation(scope, observation) ||
		observation.ObservedAt.After(at) {
		return zero, conflict(
			"PostgreSQL original recovery does not match the retained stopped original and never-started candidate",
		)
	}
	key := postgresOriginalRecoveryInspectionKey(ref, replacement)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	expected := storedPostgresOriginalRecoveryInspection{
		Attempt:            ref,
		Replacement:        replacement,
		ReplacementProcess: scope.process,
		Plan:               scope.Forward.Input,
		Observation:        observation,
		RecordedAt:         at.UTC(),
	}
	guard := keyvalue.Condition{Key: key}
	if row := rows[0]; row != nil {
		saved, err := decode[storedPostgresOriginalRecoveryInspection](
			postgresOriginalRecoveryInspectionKind,
			row,
			key,
			revision,
		)
		expected.RecordedAt = saved.RecordedAt
		if err != nil || row.Version != 1 || row.ModRevision <= scope.StartDispatchRevision || saved != expected ||
			!recordcodec.IsCanonicalUTC(saved.RecordedAt) || at.Before(saved.RecordedAt) ||
			saved.RecordedAt.Before(
				observation.ObservedAt,
			) || saved.RecordedAt.Sub(observation.ObservedAt) > postgresRollbackPreflightAge {
			return zero, conflict("PostgreSQL original recovery replay differs from its first physical inspection")
		}
		guard.ModRevision = row.ModRevision
		return PreparedPostgresOriginalRecoveryInspection{ReplayRevision: row.ModRevision,
			Change: workqueue.Change{Conditions: append(scope.Conditions, guard)}}, nil
	}
	if at.Sub(observation.ObservedAt) > postgresRollbackPreflightAge {
		return zero, conflict("PostgreSQL original recovery requires a fresh physical inspection")
	}
	raw, err := encode(postgresOriginalRecoveryInspectionKind, expected)
	if err != nil {
		return zero, err
	}
	return PreparedPostgresOriginalRecoveryInspection{
		Change: workqueue.Change{Conditions: append(scope.Conditions, guard),
			Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}},
	}, nil
}

func matchesInterruptedPostgresOriginalRecoveryObservation(scope InterruptedPostgresOriginalRecoveryScope,
	observation InterruptedPostgresOriginalRecoveryObservation,
) bool {
	return observation.FenceRevision == scope.FenceRevision &&
		observation.FinalDataRevision == scope.FinalDataRevision &&
		observation.EnableGrantRevision == scope.EnableGrantRevision &&
		observation.DispatchAdmittedAt == scope.DispatchAdmittedAt &&
		observation.StartDispatchRevision == scope.StartDispatchRevision &&
		observation.Original == scope.FencedOriginal &&
		observation.Candidate == scope.Candidate &&
		observation.CandidateNeverStarted &&
		(observation.CandidateRestartPolicy == "no" || observation.CandidateRestartPolicy == "unless-stopped") &&
		observation.CandidateEndpointAbsent &&
		recordcodec.IsCanonicalUTC(observation.ObservedAt) &&
		!observation.ObservedAt.Before(scope.DispatchAdmittedAt)
}
