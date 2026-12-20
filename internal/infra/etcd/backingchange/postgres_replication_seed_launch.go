package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresReplicationSeedLaunchKind = "backing-change-postgres-replication-seed-launch"

type storedPostgresReplicationSeedLaunch struct {
	Attempt                 AttemptRef                           `json:"attempt"`
	VerifyCandidateRevision int64                                `json:"verify_candidate_revision"`
	Launch                  change.PostgresReplicationSeedLaunch `json:"launch"`
	RecordedAt              time.Time                            `json:"recorded_at"`
}

type PreparedPostgresReplicationSeedLaunch struct {
	Change         workqueue.Change
	Launch         change.PostgresReplicationSeedLaunch
	RecordedAt     time.Time
	ReplayRevision int64
}

func postgresReplicationSeedLaunchKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-seed-launch"
}

// PreparePostgresReplicationSeedLaunch prepares one start of a still-created
// seed helper. The Controller must commit the returned mutation before the
// Agent dispatches. Replay only reopens the original launch for inspection.
func (repository *Repository) PreparePostgresReplicationSeedLaunch(
	ctx context.Context,
	ref AttemptRef,
	revision, verifyCandidateRevision int64,
	request *change.PostgresReplicationSeedLaunch,
	at time.Time,
) (PreparedPostgresReplicationSeedLaunch, error) {
	var zero PreparedPostgresReplicationSeedLaunch
	binding, err := repository.ReadPostgresReplicationSeedBinding(ctx, ref, revision, verifyCandidateRevision, at)
	if err != nil {
		return zero, err
	}
	key := postgresReplicationSeedLaunchKey(ref.WorkID)
	values, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(values)
	return preparePostgresReplicationSeedLaunch(ref, revision, verifyCandidateRevision, binding, values[0], request, at)
}

func preparePostgresReplicationSeedLaunch(
	ref AttemptRef,
	revision, verifyCandidateRevision int64,
	binding PostgresReplicationSeedBinding,
	existing *keyvalue.KeyValue,
	request *change.PostgresReplicationSeedLaunch,
	at time.Time,
) (PreparedPostgresReplicationSeedLaunch, error) {
	var zero PreparedPostgresReplicationSeedLaunch
	key := postgresReplicationSeedLaunchKey(ref.WorkID)
	row := keyvalue.Condition{Key: key}
	if existing != nil {
		row.ModRevision = existing.ModRevision
	}
	guards, err := keyvalue.MergeExactGuards(binding.Conditions, []keyvalue.Condition{row})
	if err != nil || len(guards)+1 > keyvalue.MaximumOperations {
		return zero, invalidPostgresReplicationSlot()
	}
	prepared := workqueue.Change{Conditions: guards}
	if existing != nil {
		saved, err := decode[storedPostgresReplicationSeedLaunch](
			postgresReplicationSeedLaunchKind,
			existing,
			key,
			revision,
		)
		if err != nil || existing.Version != 1 || existing.ModRevision <= binding.SlotReceiptRevision ||
			saved.Attempt != ref ||
			saved.VerifyCandidateRevision != verifyCandidateRevision ||
			saved.RecordedAt.After(at) ||
			!validPostgresReplicationSeedLaunch(ref, saved.Launch, binding, saved.RecordedAt) ||
			request != nil && *request != saved.Launch {
			return zero, invalidPostgresReplicationSlot()
		}
		return PreparedPostgresReplicationSeedLaunch{
			Change:         prepared,
			Launch:         saved.Launch,
			RecordedAt:     saved.RecordedAt,
			ReplayRevision: existing.ModRevision,
		}, nil
	}
	if request == nil || !validPostgresReplicationSeedLaunch(ref, *request, binding, at) {
		return zero, invalidPostgresReplicationSlot()
	}
	raw, err := encode(postgresReplicationSeedLaunchKind, storedPostgresReplicationSeedLaunch{
		Attempt: ref, VerifyCandidateRevision: verifyCandidateRevision, Launch: *request, RecordedAt: at,
	})
	if err != nil {
		return zero, err
	}
	prepared.Mutations = []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}
	return PreparedPostgresReplicationSeedLaunch{Change: prepared, Launch: *request, RecordedAt: at}, nil
}

func validPostgresReplicationSeedLaunch(
	ref AttemptRef,
	launch change.PostgresReplicationSeedLaunch,
	binding PostgresReplicationSeedBinding,
	at time.Time,
) bool {
	return launch.Validate(ref.AttemptID) == nil && launch.SlotReceiptRevision == binding.SlotReceiptRevision &&
		launch.SlotReceiptEvidence == binding.SlotReceiptEvidence && launch.CandidateInput == binding.CandidateInput &&
		launch.CandidateVolume == binding.CandidateVolume && launch.HelperContainerID != binding.Source.Target.ContainerID &&
		launch.StageStorage != binding.Source.Storage && launch.ToolRepository == binding.Tools.RepositoryDigest &&
		(launch.ToolImageID == binding.Tools.ImageID || launch.ToolImageID == binding.Tools.ManifestDigest()) &&
		backupruntime.ValidBackupRuntimeInstant(launch.ObservedAt) && backupruntime.ValidBackupRuntimeInstant(at) &&
		!launch.ObservedAt.Before(binding.SlotReceiptRecordedAt) && !launch.ObservedAt.After(at) &&
		at.Sub(launch.ObservedAt) <= postgresReplicationSlotObservationAge
}
