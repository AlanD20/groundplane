package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresReplicationStandbyObservationKind = "backing-change-postgres-replication-standby-observation"

type storedPostgresReplicationStandbyObservation struct {
	Attempt                 AttemptRef                                   `json:"attempt"`
	VerifyCandidateRevision int64                                        `json:"verify_candidate_revision"`
	Observation             change.PostgresReplicationStandbyObservation `json:"observation"`
	RecordedAt              time.Time                                    `json:"recorded_at"`
}

type PreparedPostgresReplicationStandbyObservation struct {
	Change         workqueue.Change
	Observation    change.PostgresReplicationStandbyObservation
	Evidence       workexecution.Input
	RecordedAt     time.Time
	ReplayRevision int64
	preparation    PreparedPostgresReplicationStandbyPreparation
}

func postgresReplicationStandbyObservationKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-standby-observation"
}

// PreparePostgresReplicationStandbyObservation records the first proven
// startup after an exact one-use Start grant. A nil report only looks up
// immutable evidence. The caller must fence the authenticated Agent session.
func (repository *Repository) PreparePostgresReplicationStandbyObservation(
	ctx context.Context,
	ref AttemptRef,
	revision, verifyCandidateRevision int64,
	request *change.PostgresReplicationStandbyObservation,
	at time.Time,
) (PreparedPostgresReplicationStandbyObservation, error) {
	var zero PreparedPostgresReplicationStandbyObservation
	launch, err := repository.PreparePostgresReplicationStandbyLaunch(
		ctx,
		ref,
		revision,
		verifyCandidateRevision,
		nil,
		at,
	)
	if err != nil {
		return zero, err
	}
	key := postgresReplicationStandbyObservationKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	existing := rows[0]
	guards, err := postgresReplicationStandbyGuards(launch.Change.Conditions, key, existing)
	if err != nil {
		return zero, err
	}
	result := PreparedPostgresReplicationStandbyObservation{
		Change:      workqueue.Change{Conditions: guards},
		preparation: launch.preparation,
	}
	if existing != nil {
		saved, err := decode[storedPostgresReplicationStandbyObservation](
			postgresReplicationStandbyObservationKind,
			existing,
			key,
			revision,
		)
		if err != nil || existing.Version != 1 || existing.ModRevision <= launch.ReplayRevision ||
			saved.Attempt != ref ||
			saved.VerifyCandidateRevision != verifyCandidateRevision ||
			saved.RecordedAt.After(at) ||
			!validPostgresReplicationStandbyObservation(saved.Observation, launch, saved.RecordedAt) ||
			(request != nil && *request != saved.Observation) {
			return zero, invalidPostgresReplicationSlot()
		}
		result.Observation, result.RecordedAt, result.ReplayRevision = saved.Observation, saved.RecordedAt, existing.ModRevision
		result.Evidence = evidence(existing.Value, launch.Plan)
		return result, nil
	}
	if request == nil || !validPostgresReplicationStandbyObservation(*request, launch, at) {
		return zero, invalidPostgresReplicationSlot()
	}
	raw, err := encode(postgresReplicationStandbyObservationKind, storedPostgresReplicationStandbyObservation{
		Attempt: ref, VerifyCandidateRevision: verifyCandidateRevision, Observation: *request, RecordedAt: at,
	})
	if err != nil {
		return zero, err
	}
	result.Observation, result.RecordedAt = *request, at
	result.Evidence = evidence(raw, launch.Plan)
	result.Change.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}
	return result, nil
}

func validPostgresReplicationStandbyObservation(observation change.PostgresReplicationStandbyObservation,
	launch PreparedPostgresReplicationStandbyLaunch, at time.Time,
) bool {
	return observation.Validate() == nil && observation.LaunchRevision == launch.ReplayRevision &&
		observation.StartedAt.After(launch.RecordedAt) &&
		observation.StartedAt.Before(launch.RecordedAt.Add(change.PostgresReplicationStandbyDispatchWindow)) &&
		freshPostgresReplicationStandbyObservation(observation.ObservedAt, observation.StartedAt, at) &&
		observation.NetworkID == launch.Launch.NetworkID && observation.Address == launch.Launch.Address &&
		observation.EndpointID != launch.SourceEndpoint && observation.Replay.ValidateCutoff(launch.SourceFloor) == nil
}
