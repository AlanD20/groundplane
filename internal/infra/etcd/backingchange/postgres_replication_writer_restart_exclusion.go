package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresReplicationWriterRestartExclusionKind = "postgres-replication-writer-restart-exclusion"

type storedPostgresReplicationWriterRestartExclusion struct {
	Attempt       AttemptRef                                       `json:"attempt"`
	GrantEvidence workexecution.Input                              `json:"grant_evidence"`
	Observation   change.PostgresReplicationWriterRestartExclusion `json:"observation"`
	RecordedAt    time.Time                                        `json:"recorded_at"`
}

type PreparedPostgresReplicationWriterRestartExclusion struct {
	Observation    change.PostgresReplicationWriterRestartExclusion
	Grant          change.PostgresReplicationWriterFenceGrant
	Evidence       workexecution.Input
	RecordedAt     time.Time
	ReplayRevision int64
	Conditions     []keyvalue.Condition
}

func postgresReplicationWriterRestartExclusionKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-writer-restart-exclusion"
}

// CommitPostgresReplicationWriterRestartExclusion records the original's
// restart exclusion separately from the already admitted disconnect.
// A lookup or replay never creates the immutable observation.
func (repository *Repository) CommitPostgresReplicationWriterRestartExclusion(ctx context.Context,
	ref AttemptRef, revision, fenceRevision, grantRevision int64,
	observation *change.PostgresReplicationWriterRestartExclusion, at time.Time, session []keyvalue.Condition,
) (PreparedPostgresReplicationWriterRestartExclusion, error) {
	var zero PreparedPostgresReplicationWriterRestartExclusion
	if !recordcodec.IsCanonicalUTC(at) || len(session) == 0 || fenceRevision <= 0 ||
		grantRevision < 0 || observation != nil && grantRevision <= fenceRevision {
		return zero, invalidPostgresReplicationWriterFence()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	if !loaded.view.CurrentExecutor || !loaded.view.ActiveAttempt || loaded.view.ExecutorRevision <= 0 ||
		loaded.view.Work.Item.Item.Phase != workexecution.Running || loaded.view.Attempt.Attempt.FinishedAt != nil {
		return zero, invalidPostgresReplicationWriterFence()
	}
	result, grantEvidence, err := repository.readPostgresReplicationWriterRestartExclusion(
		ctx,
		ref,
		loaded,
		fenceRevision,
		at,
	)
	if err != nil {
		return zero, err
	}
	if grantRevision > 0 && result.Grant.Revision != grantRevision {
		return zero, invalidPostgresReplicationWriterFence()
	}
	if result.ReplayRevision > 0 {
		if observation != nil && result.Observation != *observation {
			return zero, invalidPostgresReplicationWriterFence()
		}
		guards, err := joinPostgresCredentialReadConditionsWithin(keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
			result.Conditions, loaded.guards(ref), session,
			[]keyvalue.Condition{{Key: workqueue.ExecutorKey(ref.Executor), ModRevision: loaded.view.ExecutorRevision}})
		if err != nil {
			return zero, err
		}
		if err := repository.confirmGrantReplay(ctx, guards, keyvalue.MaximumDirectPostgresRestoreOperationsPerArm); err != nil {
			return zero, err
		}
		result.Conditions = guards
		return result, nil
	}
	if observation == nil || !at.Before(result.Grant.ExpiresAt) || observation.ObservedAt.After(at) ||
		at.Sub(observation.ObservedAt) > postgresReplicationWriterFencePreflightAge {
		return zero, invalidPostgresReplicationWriterFence()
	}
	admission, err := repository.PreparePostgresReplicationWriterFence(ctx, ref, revision, fenceRevision, nil, nil, at)
	if err != nil {
		return zero, err
	}
	if admission.Grant != result.Grant || admission.ReplayRevision != result.Grant.Revision ||
		len(admission.Change.Mutations) != 0 {
		keyvalue.ClearMutationValues(admission.Change.Mutations)
		return zero, invalidPostgresReplicationWriterFence()
	}
	return repository.commitFreshPostgresReplicationWriterRestartExclusion(
		ctx, ref, revision, admission, result, grantEvidence, *observation, at, session,
	)
}

func (repository *Repository) commitFreshPostgresReplicationWriterRestartExclusion(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	admission PreparedPostgresReplicationWriterFence,
	pending PreparedPostgresReplicationWriterRestartExclusion,
	grantEvidence workexecution.Input,
	observation change.PostgresReplicationWriterRestartExclusion,
	at time.Time,
	session []keyvalue.Condition,
) (PreparedPostgresReplicationWriterRestartExclusion, error) {
	var zero PreparedPostgresReplicationWriterRestartExclusion
	proof, err := observation.Reference(admission.Grant)
	if err != nil {
		return zero, err
	}
	guards, err := joinPostgresCredentialReadConditionsWithin(keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		pending.Conditions, admission.Change.Conditions, session)
	if err != nil {
		return zero, err
	}
	guards, err = repository.requirePostgresReplicationProtectedSetupAbsenceWithin(
		ctx,
		revision,
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		guards,
		postgresReplicationWriterFenceObservationKey(ref.WorkID),
		postgresReplicationWriterDrainKey(
			ref.WorkID,
		),
		postgresReplicationWriterDrainObservationKey(ref.WorkID),
		postgresReplicationCutoffKey(ref.WorkID),
	)
	if err != nil {
		return zero, err
	}
	raw, err := encode(postgresReplicationWriterRestartExclusionKind, storedPostgresReplicationWriterRestartExclusion{
		Attempt: ref, GrantEvidence: grantEvidence, Observation: observation, RecordedAt: at,
	})
	if err != nil {
		return zero, err
	}
	key := postgresReplicationWriterRestartExclusionKey(ref.WorkID)
	update := workqueue.Change{Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: raw}}}
	committed, err := repository.commitRecoveredPostgresEndpointTransition(
		ctx,
		update,
		guards,
		nil,
		admission.Grant.Revision,
	)
	if err != nil {
		return zero, err
	}
	// The receipt row no longer compares as absent on post-commit delivery.
	for index := range guards {
		if guards[index].Key == key {
			guards[index].ModRevision = committed
		}
	}
	return PreparedPostgresReplicationWriterRestartExclusion{
		Observation:    observation,
		Grant:          admission.Grant,
		Evidence:       proof,
		RecordedAt:     at,
		ReplayRevision: committed,
		Conditions:     guards,
	}, nil
}
