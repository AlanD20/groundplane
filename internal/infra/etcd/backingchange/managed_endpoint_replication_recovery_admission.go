package backingchange

import (
	"context"
	"slices"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func managedReplicationEndpointContinuationKey(workID string) string {
	return StateKey(workID) + "/managed-endpoint/replication-continuation"
}

func readManagedReplicationEndpointContinuation(row *keyvalue.KeyValue, key string, revision int64, ref AttemptRef,
	effect change.Effect, authority workexecution.Input, candidate executionplan.StartedBackingPostgresCandidate,
	grantRevision, dispatchRevision int64, admittedAt time.Time,
) (managedEndpointContinuation, error) {
	record, err := decode[managedEndpointContinuation](managedEndpointContinuationKind, row, key, revision)
	if err != nil || !validBridgeRetirementActor(ref.Executor, record.Replacement, record.Replacement) {
		return managedEndpointContinuation{}, invalidManagedEndpointSwitch()
	}
	return openManagedEndpointContinuation(row, key, revision, ref, record.Replacement, effect, authority, candidate,
		grantRevision, dispatchRevision, admittedAt)
}

// AdmitInterruptedPostgresReplicationManagedEndpoint admits at most one
// live continuation for native Grant 5, even across Agent generations.
func (repository *Repository) AdmitInterruptedPostgresReplicationManagedEndpoint(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity, session []keyvalue.Condition,
	activationRevision int64, at time.Time,
) (InterruptedPostgresReplicationManagedEndpoint, InterruptedManagedEndpointContinuation, error) {
	var zero InterruptedPostgresReplicationManagedEndpoint
	var noContinuation InterruptedManagedEndpointContinuation
	scope, err := repository.readInterruptedPostgresReplicationManagedEndpoint(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, noContinuation, err
	}
	if scope.Endpoint.Activation.ReplayRevision != activationRevision {
		return zero, noContinuation, invalidManagedEndpointSwitch()
	}
	if scope.GrantRevision == 0 {
		granted, err := repository.commitManagedReplicationEndpointGrant(ctx, ref, scope, session, at)
		if err != nil {
			return zero, noContinuation, err
		}
		scope, err = repository.readInterruptedPostgresReplicationManagedEndpoint(ctx, ref, granted, actor, at)
		if err != nil {
			return zero, noContinuation, err
		}
		if scope.GrantRevision != granted || scope.Endpoint.Activation.ReplayRevision != activationRevision {
			return zero, noContinuation, invalidManagedEndpointSwitch()
		}
	}
	if scope.ActiveContinuation.Revision > 0 && at.Before(scope.ActiveContinuation.ExpiresAt) {
		if err := repository.ConfirmInterruptedPostgresReplicationManagedEndpointDelivery(ctx,
			scope.InterruptedPostgresReplicationManagedEndpoint, actor, session, at); err != nil {
			return zero, noContinuation, err
		}
		return scope.InterruptedPostgresReplicationManagedEndpoint, scope.ActiveContinuation, nil
	}
	committed, err := repository.commitManagedReplicationEndpointContinuation(ctx, ref, scope, actor, session, at)
	if err != nil {
		return zero, noContinuation, err
	}
	scope, err = repository.readInterruptedPostgresReplicationManagedEndpoint(ctx, ref, committed, actor, at)
	if err != nil {
		return zero, noContinuation, err
	}
	if scope.ActiveContinuation.Revision != committed ||
		scope.Endpoint.Activation.ReplayRevision != activationRevision {
		return zero, noContinuation, invalidManagedEndpointSwitch()
	}
	if err := repository.ConfirmInterruptedPostgresReplicationManagedEndpointDelivery(ctx,
		scope.InterruptedPostgresReplicationManagedEndpoint, actor, session, at); err != nil {
		return zero, noContinuation, err
	}
	return scope.InterruptedPostgresReplicationManagedEndpoint, scope.ActiveContinuation, nil
}

func (repository *Repository) ConfirmInterruptedPostgresReplicationManagedEndpointDelivery(
	ctx context.Context,
	scope InterruptedPostgresReplicationManagedEndpoint,
	actor workexecution.Identity,
	session []keyvalue.Condition,
	at time.Time,
) error {
	if !scope.dispatchAllowed || scope.ActiveContinuation.Revision <= scope.GrantRevision ||
		scope.DispatchRevision <= scope.GrantRevision ||
		scope.ContinuationActor != actor ||
		!at.Before(scope.ActiveContinuation.ExpiresAt) ||
		!slices.Equal(scope.Conditions, scope.guards) {
		return invalidManagedEndpointSwitch()
	}
	guards, err := joinPostgresCredentialReadConditionsWithin(
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm, scope.guards, session)
	if err != nil {
		return err
	}
	return repository.confirmGrantReplay(ctx, guards, keyvalue.MaximumDirectPostgresRestoreOperationsPerArm)
}

func (repository *Repository) commitManagedReplicationEndpointGrant(ctx context.Context, ref AttemptRef,
	scope managedReplicationEndpointScope, session []keyvalue.Condition, at time.Time,
) (int64, error) {
	if !scope.dispatchAllowed {
		return 0, invalidManagedEndpointSwitch()
	}
	loaded := scope.loaded
	raw, err := encode(grantKind, storedGrant{Attempt: ref, Effect: scope.Effect})
	if err != nil {
		return 0, err
	}
	defer clear(raw)
	loaded.state.Cutover = scope.Cutover
	transaction, err := loaded.prepareTransition(scope.Effect, GrantKey(ref.WorkID, 5), raw, 9, at, loaded.guards(ref))
	if err != nil {
		return 0, err
	}
	return repository.commitRecoveredPostgresEndpointTransition(
		ctx,
		transaction,
		scope.guards,
		session,
		loaded.stateRevision,
	)
}

func (repository *Repository) commitManagedReplicationEndpointContinuation(ctx context.Context, ref AttemptRef,
	scope managedReplicationEndpointScope, actor workexecution.Identity, session []keyvalue.Condition, at time.Time,
) (int64, error) {
	if !scope.dispatchAllowed ||
		scope.ActiveContinuation.Revision != 0 && at.Before(scope.ActiveContinuation.ExpiresAt) {
		return 0, invalidManagedEndpointSwitch()
	}
	continuation := managedEndpointContinuation{
		Forward: ref, Replacement: actor, Effect: scope.Effect, Authority: scope.AuthorityInput, Candidate: scope.Candidate,
		GrantRevision: scope.GrantRevision, PriorDispatchRevision: scope.DispatchRevision,
		IssuedAt: at, ExpiresAt: at.Add(managedEndpointContinuationTTL),
	}
	raw, err := encode(managedEndpointContinuationKind, continuation)
	if err != nil {
		return 0, err
	}
	transaction := workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: managedReplicationEndpointContinuationKey(ref.WorkID), Value: raw,
	}}}
	if scope.DispatchRevision == 0 {
		dispatch, err := encode(managedEndpointDispatchKind, storedManagedEndpointDispatch{
			Attempt: ref, Replacement: actor, GrantRevision: scope.GrantRevision, Effect: scope.Effect,
			Authority: scope.AuthorityInput, AdmittedAt: at,
		})
		if err != nil {
			clear(raw)
			return 0, err
		}
		transaction.Mutations = append(transaction.Mutations, keyvalue.Mutation{
			Type: keyvalue.MutationPut, Key: managedEndpointDispatchKey(ref.WorkID), Value: dispatch,
		})
	}
	return repository.commitRecoveredPostgresEndpointTransition(ctx, transaction, scope.guards, session,
		max(scope.GrantRevision, scope.ActiveContinuation.Revision))
}
