package backingchange

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresOriginalRecoveryRetirementGrantKind = "postgres-interrupted-restore-original-retirement-grant"

func postgresOriginalRecoveryRetirementGrantKey(ref AttemptRef) string {
	return StateKey(ref.WorkID) + "/interrupted-original-recovery/" + ref.AttemptID + "/retire-candidate"
}

type storedPostgresOriginalRecoveryRetirementGrant struct {
	Attempt            AttemptRef             `json:"attempt"`
	Replacement        workexecution.Identity `json:"replacement"`
	ReplacementProcess [16]byte               `json:"replacement_process"`
	Plan               workexecution.Input    `json:"plan"`
	InspectionRevision int64                  `json:"inspection_revision"`
	InspectionProof    workexecution.Input    `json:"inspection_proof"`
	RecordedAt         time.Time              `json:"recorded_at"`
}

type PreparedPostgresOriginalRecoveryRetirement struct {
	Change             workqueue.Change
	GrantedTo          workexecution.Identity
	InspectionRevision int64
	RecordedAt         time.Time
	ReplayRevision     int64
	Observation        InterruptedPostgresOriginalRecoveryObservation
}

// PrepareInterruptedPostgresOriginalRecoveryRetirement admits only one
// candidate retirement from a fresh current-process inspection. The Agent
// rechecks both physical runtimes before deleting an exact never-started
// candidate. Replay is inspection only. Starting either runtime is excluded.
func (repository *Repository) PrepareInterruptedPostgresOriginalRecoveryRetirement(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
	inspectionRevision int64,
	at time.Time,
) (PreparedPostgresOriginalRecoveryRetirement, error) {
	var zero PreparedPostgresOriginalRecoveryRetirement
	scope, err := repository.ReadInterruptedPostgresOriginalRecovery(ctx, ref, revision, replacement)
	if err != nil {
		return zero, err
	}
	defer clearInterruptedPostgresServingInputs(scope.Inputs)
	inspection, inspected, proof, inspectionGuard, err := repository.readOriginalRecoveryInspection(
		ctx,
		ref,
		revision,
		scope,
		replacement,
	)
	if err != nil {
		return zero, err
	}
	if inspected != inspectionRevision || at.Before(inspection.RecordedAt) || !recordcodec.IsCanonicalUTC(at.UTC()) ||
		inspection.ReplacementProcess != scope.process {
		return zero, conflict(
			"PostgreSQL candidate retirement requires the current process's exact physical inspection",
		)
	}
	key, receiptKey := postgresOriginalRecoveryRetirementGrantKey(ref), postgresOriginalRecoveryRetiredKey(ref)
	rows, err := repository.readExact(ctx, revision, key, receiptKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	if rows[1] != nil {
		return zero, conflict("PostgreSQL candidate retirement already has committed exclusive storage evidence")
	}
	guards := append(scope.Conditions, inspectionGuard, keyvalue.Condition{Key: receiptKey})
	expected := storedPostgresOriginalRecoveryRetirementGrant{Attempt: ref, Replacement: replacement,
		ReplacementProcess: scope.process, Plan: scope.Forward.Input, InspectionRevision: inspected,
		InspectionProof: proof, RecordedAt: at.UTC()}
	if row := rows[0]; row != nil {
		saved, err := decode[storedPostgresOriginalRecoveryRetirementGrant](
			postgresOriginalRecoveryRetirementGrantKind,
			row,
			key,
			revision,
		)
		expected.RecordedAt = saved.RecordedAt
		if err != nil || row.Version != 1 || row.ModRevision <= inspectionRevision || saved != expected ||
			!recordcodec.IsCanonicalUTC(saved.RecordedAt) || at.Before(saved.RecordedAt) ||
			!freshOriginalRecoveryRetirementInspection(inspection, saved.RecordedAt) {
			return zero, conflict("PostgreSQL candidate retirement replay belongs to a different process or inspection")
		}
		return PreparedPostgresOriginalRecoveryRetirement{
			GrantedTo:          saved.Replacement,
			InspectionRevision: saved.InspectionRevision,
			Observation:        inspection.Observation,
			RecordedAt:         saved.RecordedAt,
			ReplayRevision:     row.ModRevision,
			Change: workqueue.Change{
				Conditions: append(guards, keyvalue.Condition{Key: key, ModRevision: row.ModRevision}),
			},
		}, nil
	}
	if !freshOriginalRecoveryRetirementInspection(inspection, at) {
		return zero, conflict("PostgreSQL candidate retirement requires a fresh clean stopped pair")
	}
	raw, err := encode(postgresOriginalRecoveryRetirementGrantKind, expected)
	if err != nil {
		return zero, err
	}
	return PreparedPostgresOriginalRecoveryRetirement{
		GrantedTo:          expected.Replacement,
		InspectionRevision: expected.InspectionRevision,
		Observation:        inspection.Observation,
		RecordedAt:         expected.RecordedAt,
		Change: workqueue.Change{Conditions: append(guards, keyvalue.Condition{Key: key}),
			Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}},
	}, nil
}

func (repository *Repository) readOriginalRecoveryInspection(ctx context.Context, ref AttemptRef, revision int64,
	scope InterruptedPostgresOriginalRecoveryScope, inspector workexecution.Identity,
) (storedPostgresOriginalRecoveryInspection, int64, workexecution.Input, keyvalue.Condition, error) {
	var zero storedPostgresOriginalRecoveryInspection
	key := postgresOriginalRecoveryInspectionKey(ref, inspector)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, 0, workexecution.Input{}, keyvalue.Condition{}, err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	saved, err := decode[storedPostgresOriginalRecoveryInspection](
		postgresOriginalRecoveryInspectionKind,
		row,
		key,
		revision,
	)
	if err != nil || row.Version != 1 || row.ModRevision <= scope.StartDispatchRevision || saved.Attempt != ref ||
		saved.Replacement != inspector || saved.ReplacementProcess == [16]byte{} || saved.Plan != scope.Forward.Input ||
		!recordcodec.IsCanonicalUTC(saved.RecordedAt) ||
		!matchesInterruptedPostgresOriginalRecoveryObservation(scope, saved.Observation) ||
		saved.RecordedAt.Before(
			saved.Observation.ObservedAt,
		) || saved.RecordedAt.Sub(saved.Observation.ObservedAt) > postgresRollbackPreflightAge {
		return zero, 0, workexecution.Input{}, keyvalue.Condition{}, conflict(
			"PostgreSQL candidate retirement lacks exact retained inspection",
		)
	}
	return saved, row.ModRevision, evidence(
			row.Value,
			saved.Plan,
		), keyvalue.Condition{
			Key:         key,
			ModRevision: row.ModRevision,
		}, nil
}

func freshOriginalRecoveryRetirementInspection(inspection storedPostgresOriginalRecoveryInspection, at time.Time) bool {
	return !at.Before(inspection.RecordedAt) &&
		at.Sub(inspection.Observation.ObservedAt) <= postgresRollbackPreflightAge
}
