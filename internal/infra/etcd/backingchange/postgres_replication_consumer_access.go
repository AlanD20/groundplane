package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const postgresReplicationConsumerAccessKind = "backing-change-postgres-replication-consumer-access"

func PostgresReplicationConsumerAccessKey(workID string) string {
	return StateKey(workID) + "/postgres-replication-consumer-access"
}

// PreparePostgresReplicationConsumerAccess saves the reviewed Attach and
// encrypted generation references atomically with the runtime-change Work.
func PreparePostgresReplicationConsumerAccess(item workexecution.Item, plan change.Plan,
	consumers []backupplanning.InstanceRestoreConsumer,
) (workqueue.Change, error) {
	var zero workqueue.Change
	approved, err := plan.Reference()
	if err != nil {
		return zero, err
	}
	if !matchesPostgresReplicationRuntimeItem(item, plan, approved) || item.Validate() != nil ||
		item.AttemptNumber != 0 || item.Phase != workexecution.Ready && item.Phase != workexecution.Waiting ||
		!matchesPostgresReplicationConsumers(plan, consumers) {
		return zero, invalidPostgresReplicationConsumerAccess()
	}
	value, err := encode(postgresReplicationConsumerAccessKind, consumers)
	if err != nil {
		return zero, err
	}
	key := PostgresReplicationConsumerAccessKey(item.ID)
	return workqueue.Change{Conditions: []keyvalue.Condition{{Key: StateKey(item.ID)}, {Key: key}},
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: key, Value: value}}}, nil
}

func (repository *Repository) readPostgresReplicationConsumerAccess(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	loaded snapshot,
) ([]backupplanning.InstanceRestoreConsumer, keyvalue.Condition, error) {
	publication := loaded.state.LockRevision
	if publication == 0 {
		publication = loaded.stateRevision
	}
	key := PostgresReplicationConsumerAccessKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return nil, keyvalue.Condition{}, err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	if loaded.state.Plan.Operation != change.ChangeRuntime || row == nil || row.Key != key || row.Version != 1 ||
		publication <= 0 || row.ModRevision != publication {
		return nil, keyvalue.Condition{}, invalidPostgresReplicationConsumerAccess()
	}
	consumers, err := decode[[]backupplanning.InstanceRestoreConsumer](
		postgresReplicationConsumerAccessKind,
		row,
		key,
		revision,
	)
	if err != nil || !matchesPostgresReplicationConsumers(loaded.state.Plan, consumers) {
		return nil, keyvalue.Condition{}, invalidPostgresReplicationConsumerAccess()
	}
	return consumers, keyvalue.Condition{Key: key, ModRevision: publication}, nil
}

func matchesPostgresReplicationConsumers(plan change.Plan, consumers []backupplanning.InstanceRestoreConsumer) bool {
	reference, err := InstanceConsumerReference(plan.Consumers.ID, consumers)
	return err == nil && reference == plan.Consumers && len(consumers) <= backupruntime.MaxDatabaseRestoreConsumers
}

func invalidPostgresReplicationConsumerAccess() error {
	return conflict("PostgreSQL runtime change requires the exact consumer access reviewed with its native Work")
}

// readPostgresReplicationServingCredentials selects sealed current Attach
// generations for the acknowledged final serving grant, without an archive.
func (repository *Repository) readPostgresReplicationServingCredentials(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	loaded snapshot,
	request postgrescandidateaccess.ServingRequest,
	at time.Time,
) (PostgresCandidateAccess, error) {
	var zero PostgresCandidateAccess
	pending, record := loaded.state.Cutover.Pending, loaded.view.Checkpoint.Record
	if pending == nil || pending.Step != change.VerifyServing || pending.After != request.EndpointProof ||
		loaded.stateRevision != request.GrantRevision || record == nil ||
		request.Observation.ObservedAt.Before(record.RecordedAt) || request.Observation.ObservedAt.After(at) ||
		!request.Observation.ObservedAt.Before(loaded.view.Attempt.Attempt.Deadline) {
		return zero, invalidPostgresReplicationConsumerAccess()
	}
	started, endpointGuards, err := repository.readPostgresReplicationServingEndpoint(ctx, ref, revision, loaded, at)
	if err != nil {
		return zero, err
	}
	if started != request.Observation.Candidate {
		return zero, invalidPostgresReplicationConsumerAccess()
	}
	consumers, closureGuard, err := repository.readPostgresReplicationConsumerAccess(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	grant, err := repository.preparePostgresReplicationServingGrant(
		ctx,
		ref,
		revision,
		loaded,
		started,
		closureGuard,
		endpointGuards,
		at,
	)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearMutationValues(grant.Change.Mutations)
	if grant.ReplayRevision != request.GrantRevision || grant.Effect != *pending || len(grant.Change.Mutations) != 0 {
		return zero, invalidPostgresReplicationConsumerAccess()
	}
	access, err := repository.readPostgresCandidateAccess(ctx, loaded.state.Plan, consumers, revision)
	if err != nil {
		return zero, err
	}
	access.Conditions, err = JoinPostgresCredentialReadConditions(grant.Change.Conditions, access.Conditions)
	if err != nil {
		access.Clear()
		return zero, err
	}
	access.Attempt, access.Effect, access.GrantRevision = loaded.view.Attempt.Attempt, *pending, request.GrantRevision
	return access, nil
}
