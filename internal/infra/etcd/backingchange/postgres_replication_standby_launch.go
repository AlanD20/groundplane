package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresReplicationStandbyLaunchKind = "backing-change-postgres-replication-standby-launch"

type storedPostgresReplicationStandbyLaunch struct {
	Attempt                 AttemptRef                              `json:"attempt"`
	VerifyCandidateRevision int64                                   `json:"verify_candidate_revision"`
	Launch                  change.PostgresReplicationStandbyLaunch `json:"launch"`
	RecordedAt              time.Time                               `json:"recorded_at"`
}

type PreparedPostgresReplicationStandbyLaunch struct {
	Change         workqueue.Change
	Launch         change.PostgresReplicationStandbyLaunch
	RecordedAt     time.Time
	ReplayRevision int64
	Plan           workexecution.Input
	SourceEndpoint string
	SourceFloor    postgres16protocol.ReplicationIdentity
	preparation    PreparedPostgresReplicationStandbyPreparation
}

func postgresReplicationStandbyLaunchKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-standby-launch"
}

// PreparePostgresReplicationStandbyLaunch prepares one exact already-created
// private standby Start. The native Controller must commit the CAS under the
// active authenticated session. A saved grant is observation-only.
func (repository *Repository) PreparePostgresReplicationStandbyLaunch(
	ctx context.Context,
	ref AttemptRef,
	revision, verifyCandidateRevision int64,
	request *change.PostgresReplicationStandbyLaunch,
	at time.Time,
) (PreparedPostgresReplicationStandbyLaunch, error) {
	var zero PreparedPostgresReplicationStandbyLaunch
	preparation, err := repository.ReadPostgresReplicationStandbyPreparation(
		ctx,
		ref,
		revision,
		verifyCandidateRevision,
		at,
	)
	if err != nil {
		return zero, err
	}
	key := postgresReplicationStandbyLaunchKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	existing := rows[0]
	guards, err := postgresReplicationStandbyGuards(preparation.Change.Conditions, key, existing)
	if err != nil {
		return zero, err
	}
	prepared := PreparedPostgresReplicationStandbyLaunch{Change: workqueue.Change{Conditions: guards},
		Plan: preparation.Preparation.Plan, SourceEndpoint: preparation.Preparation.SourceEndpointID, SourceFloor: preparation.SourceFloor,
		preparation: preparation}
	if existing != nil {
		saved, err := decode[storedPostgresReplicationStandbyLaunch](
			postgresReplicationStandbyLaunchKind,
			existing,
			key,
			revision,
		)
		if err != nil || existing.Version != 1 || existing.ModRevision <= preparation.ReplayRevision ||
			saved.Attempt != ref ||
			saved.VerifyCandidateRevision != verifyCandidateRevision ||
			saved.RecordedAt.After(at) ||
			!validPostgresReplicationStandbyLaunch(saved.Launch, preparation, saved.RecordedAt) ||
			request != nil && *request != saved.Launch {
			return zero, invalidPostgresReplicationSlot()
		}
		prepared.Launch, prepared.RecordedAt, prepared.ReplayRevision = saved.Launch, saved.RecordedAt, existing.ModRevision
		return prepared, nil
	}
	if request == nil || !validPostgresReplicationStandbyLaunch(*request, preparation, at) {
		return zero, invalidPostgresReplicationSlot()
	}
	raw, err := encode(postgresReplicationStandbyLaunchKind, storedPostgresReplicationStandbyLaunch{
		Attempt: ref, VerifyCandidateRevision: verifyCandidateRevision, Launch: *request, RecordedAt: at,
	})
	if err != nil {
		return zero, err
	}
	prepared.Change.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}
	prepared.Launch, prepared.RecordedAt = *request, at
	return prepared, nil
}

func validPostgresReplicationStandbyLaunch(
	launch change.PostgresReplicationStandbyLaunch,
	prepared PreparedPostgresReplicationStandbyPreparation,
	at time.Time,
) bool {
	private := prepared.Preparation
	return launch.ContainerID == private.ContainerID && launch.ImageID == private.ImageID &&
		launch.NetworkID == private.NetworkID &&
		launch.Address == private.StandbyAddress &&
		launch.ManifestSHA256 == prepared.Seed.ManifestSHA256 &&
		launch.SeedReceiptRevision == private.SeedReceiptRevision &&
		launch.ProtectedAccessRevision == prepared.ReplayRevision &&
		freshPostgresReplicationStandbyObservation(launch.ObservedAt, prepared.RecordedAt, at)
}
