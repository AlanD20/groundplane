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

const (
	postgresLogicalCleanupGrantKind = "backing-instance-postgres-logical-cleanup-grant"
	postgresLogicalCleanupHeadKind  = "backing-instance-postgres-logical-cleanup-head"
)

type storedPostgresLogicalCleanupGrant struct {
	Binding             postgresLogicalInterruptionBinding `json:"binding"`
	ObservationRevision int64                              `json:"observation_revision"`
	ObservationEvidence workexecution.Input                `json:"observation_evidence"`
	AdmittedAt          time.Time                          `json:"admitted_at"`
	ExpiresAt           time.Time                          `json:"expires_at"`
}

type storedPostgresLogicalCleanupHead struct {
	Actor workexecution.Identity `json:"actor"`
}

type PreparedInterruptedPostgresLogicalCleanup struct {
	Change         workqueue.Change
	Grant          executionplan.InterruptedPostgresLogicalCleanupGrant
	ReplayRevision int64
}

func postgresLogicalCleanupGrantKey(ref AttemptRef, actor workexecution.Identity) string {
	return StateKey(
		ref.WorkID,
	) + "/interrupted-postgres-logical/" + ref.AttemptID + "/cleanup/" + strconv.FormatUint(
		actor.Generation,
		10,
	)
}

func postgresLogicalCleanupHeadKey(ref AttemptRef) string {
	return StateKey(ref.WorkID) + "/interrupted-postgres-logical/" + ref.AttemptID + "/cleanup-head"
}

func (repository *Repository) PrepareInterruptedPostgresLogicalCleanup(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	actor workexecution.Identity,
	observedRevision int64,
	at time.Time,
) (PreparedInterruptedPostgresLogicalCleanup, error) {
	var zero PreparedInterruptedPostgresLogicalCleanup
	scope, err := repository.ReadInterruptedPostgresLogicalCandidate(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	defer clear(scope.RestoreArtifact)
	defer clear(scope.RuntimeInput)
	defer clear(scope.PriorRuntime)
	if observedRevision <= scope.LaunchRevision || observedRevision != scope.ObservationRevision ||
		at.Before(scope.Observation.ObservedAt) {
		return zero, invalidPostgresLogicalInterruption()
	}
	return repository.prepareInterruptedPostgresLogicalCleanup(ctx, ref, revision, scope, at)
}

func (repository *Repository) prepareInterruptedPostgresLogicalCleanup(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	scope InterruptedPostgresLogicalCandidate,
	at time.Time,
) (PreparedInterruptedPostgresLogicalCleanup, error) {
	var zero PreparedInterruptedPostgresLogicalCleanup
	actor := scope.Replacement
	headKey, grantKey := postgresLogicalCleanupHeadKey(ref), postgresLogicalCleanupGrantKey(ref, actor)
	rows, err := repository.readExact(ctx, revision, headKey, grantKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	headRevision := int64(0)
	var priorGuard []keyvalue.Condition
	if row := rows[0]; row != nil {
		head, err := decode[storedPostgresLogicalCleanupHead](postgresLogicalCleanupHeadKind, row, headKey, revision)
		if err != nil || !validBridgeRetirementActor(ref.Executor, actor, head.Actor) ||
			row.ModRevision <= scope.LaunchRevision {
			return zero, invalidPostgresLogicalInterruption()
		}
		headRevision = row.ModRevision
		if head.Actor == actor {
			if rows[1] == nil || rows[1].ModRevision != headRevision {
				return zero, invalidPostgresLogicalInterruption()
			}
		} else {
			if err := repository.requirePreviousLogicalCleanupExpired(ctx, ref, revision, scope, head.Actor, headRevision, at); err != nil {
				return zero, err
			}
			priorGuard = []keyvalue.Condition{{Key: postgresLogicalCleanupGrantKey(ref, head.Actor), ModRevision: headRevision}}
		}
	}
	guards, err := JoinPostgresCredentialReadConditions(
		scope.Change.Conditions,
		append(priorGuard, keyvalue.Condition{Key: headKey, ModRevision: headRevision}),
	)
	if err != nil {
		return zero, err
	}
	expected := storedPostgresLogicalCleanupGrant{
		Binding: scope.binding, ObservationRevision: scope.ObservationRevision, ObservationEvidence: scope.ObservationEvidence,
		AdmittedAt: at, ExpiresAt: at.Add(executionplan.PostgresLogicalCleanupWindow),
	}
	if row := rows[1]; row != nil {
		saved, err := decode[storedPostgresLogicalCleanupGrant](
			postgresLogicalCleanupGrantKind,
			row,
			grantKey,
			revision,
		)
		expected.Binding.ExecutorRevision = saved.Binding.ExecutorRevision
		expected.AdmittedAt, expected.ExpiresAt = saved.AdmittedAt, saved.ExpiresAt
		grant := logicalCleanupGrant(scope.Observation, saved, row.ModRevision, true)
		if err != nil || row.Version != 1 || row.ModRevision != headRevision || saved != expected ||
			saved.Binding.ExecutorRevision <= 0 || saved.Binding.ExecutorRevision > scope.binding.ExecutorRevision ||
			saved.AdmittedAt.After(at) || grant.Validate() != nil {
			return zero, invalidPostgresLogicalInterruption()
		}
		guards, err = postgresReplicationStandbyGuards(guards, grantKey, row)
		return PreparedInterruptedPostgresLogicalCleanup{
			Change: workqueue.Change{Conditions: guards}, Grant: grant, ReplayRevision: row.ModRevision,
		}, err
	}
	if len(guards)+3 > keyvalue.MaximumOperations {
		return zero, invalidPostgresLogicalInterruption()
	}
	grant := logicalCleanupGrant(scope.Observation, expected, revision+1, false)
	if grant.Validate() != nil {
		return zero, invalidPostgresLogicalInterruption()
	}
	raw, err := encode(postgresLogicalCleanupGrantKind, expected)
	if err != nil {
		return zero, err
	}
	head, err := encode(postgresLogicalCleanupHeadKind, storedPostgresLogicalCleanupHead{Actor: actor})
	if err != nil {
		return zero, err
	}
	grant.Revision = 0
	return PreparedInterruptedPostgresLogicalCleanup{Grant: grant, Change: workqueue.Change{
		Conditions: append(guards, keyvalue.Condition{Key: grantKey}),
		Mutations: []keyvalue.Mutation{
			{Type: keyvalue.MutationPut, Key: grantKey, Value: raw},
			{Type: keyvalue.MutationPut, Key: headKey, Value: head},
		},
	}}, nil
}

func logicalCleanupGrant(observed executionplan.InterruptedPostgresLogicalCandidateObservation,
	saved storedPostgresLogicalCleanupGrant, revision int64, replay bool,
) executionplan.InterruptedPostgresLogicalCleanupGrant {
	return executionplan.InterruptedPostgresLogicalCleanupGrant{
		Observation:         observed,
		ObservationRevision: saved.ObservationRevision,
		Revision:            revision,
		AdmittedAt:          saved.AdmittedAt,
		ExpiresAt:           saved.ExpiresAt,
		Replay:              replay,
	}
}

func (repository *Repository) requirePreviousLogicalCleanupExpired(ctx context.Context, ref AttemptRef, revision int64,
	scope InterruptedPostgresLogicalCandidate, prior workexecution.Identity, headRevision int64, at time.Time,
) error {
	key := postgresLogicalCleanupGrantKey(ref, prior)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return err
	}
	defer keyvalue.ClearValues(rows)
	saved, err := decode[storedPostgresLogicalCleanupGrant](postgresLogicalCleanupGrantKind, rows[0], key, revision)
	if err != nil || rows[0].Version != 1 || rows[0].ModRevision != headRevision ||
		saved.Binding.Attempt != ref || saved.Binding.Replacement != prior || saved.Binding.Plan != scope.Forward.Input ||
		saved.Binding.CandidateGrantRevision != scope.CandidateGrantRevision || saved.Binding.LaunchRevision != scope.LaunchRevision ||
		saved.ObservationRevision <= scope.LaunchRevision || saved.ObservationRevision >= headRevision ||
		!recordcodec.IsCanonicalUTC(
			saved.AdmittedAt,
		) || !saved.ExpiresAt.Equal(saved.AdmittedAt.Add(executionplan.PostgresLogicalCleanupWindow)) ||
		at.Before(saved.ExpiresAt) {
		return invalidPostgresLogicalInterruption()
	}
	return nil
}
