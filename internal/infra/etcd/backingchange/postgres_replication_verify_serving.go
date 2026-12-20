package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

// PreparePostgresReplicationVerifyServingGrant binds the serving probe to the
// approved runtime, the committed endpoint and the verified activated process.
func (repository *Repository) PreparePostgresReplicationVerifyServingGrant(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	at time.Time,
) (PreparedGrant, error) {
	var zero PreparedGrant
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	started, guards, err := repository.readPostgresReplicationServingEndpoint(ctx, ref, revision, loaded, at)
	if err != nil {
		return zero, err
	}
	_, accessGuard, err := repository.readPostgresReplicationConsumerAccess(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	return repository.preparePostgresReplicationServingGrant(
		ctx,
		ref,
		revision,
		loaded,
		started,
		accessGuard,
		guards,
		at,
	)
}

func (repository *Repository) preparePostgresReplicationServingGrant(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	loaded snapshot,
	started executionplan.StartedBackingPostgresCandidate,
	accessGuard keyvalue.Condition,
	guards []keyvalue.Condition,
	at time.Time,
) (PreparedGrant, error) {
	var zero PreparedGrant
	grant, err := repository.PrepareGrant(ctx, ref, revision, 6, at)
	if err != nil {
		return zero, err
	}
	generation, err := started.Prepared.Generation()
	if err != nil || grant.Effect.Step != change.VerifyServing || grant.Effect.Target != generation ||
		grant.Effect.After != loaded.state.Cutover.Receipts[4].Proof {
		keyvalue.ClearMutationValues(grant.Change.Mutations)
		return zero, invalidPostgresReplicationServingEndpoint()
	}
	grant.Change.Conditions, err = JoinPostgresCredentialReadConditions(
		grant.Change.Conditions,
		guards,
		[]keyvalue.Condition{accessGuard},
	)
	if err != nil || len(grant.Change.Conditions)+len(grant.Change.Mutations) > keyvalue.MaximumOperations {
		keyvalue.ClearMutationValues(grant.Change.Mutations)
		return zero, invalidPostgresReplicationServingEndpoint()
	}
	return grant, nil
}

func (repository *Repository) readPostgresReplicationServingEndpoint(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	loaded snapshot,
	at time.Time,
) (executionplan.StartedBackingPostgresCandidate, []keyvalue.Condition, error) {
	var zero executionplan.StartedBackingPostgresCandidate
	plan, receipts := loaded.state.Plan, loaded.state.Cutover.Receipts
	if plan.Operation != change.ChangeRuntime || len(receipts) < 5 || receipts[4].Effect.Step != change.SwitchEndpoint {
		return zero, nil, invalidPostgresReplicationServingEndpoint()
	}
	switch plan.Mode {
	case change.Managed:
		endpoint, err := repository.readManagedPostgresCommittedEndpoint(ctx, ref, revision, loaded)
		if err != nil {
			return zero, nil, err
		}
		if endpoint.report.ObservedAt.After(at) {
			return zero, nil, invalidPostgresReplicationServingEndpoint()
		}
		return endpoint.started, endpoint.guards, nil
	case change.Direct:
		active, guards, err := repository.readPostgresReplicationDirectEndpointAuthority(ctx, ref, revision, loaded, at)
		if err != nil {
			return zero, nil, err
		}
		_, _, _, endpointGuards, err := repository.readPostgresReplicationDirectEndpoint(
			ctx,
			ref,
			revision,
			loaded,
			active,
			at,
		)
		if err != nil {
			return zero, nil, err
		}
		guards, err = JoinPostgresCredentialReadConditions(guards, endpointGuards)
		return active.startedCandidate(), guards, err
	default:
		return zero, nil, invalidPostgresReplicationServingEndpoint()
	}
}

func invalidPostgresReplicationServingEndpoint() error {
	return conflict("PostgreSQL runtime change requires the exact committed serving endpoint and activated primary")
}
