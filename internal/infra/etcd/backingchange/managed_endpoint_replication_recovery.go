package backingchange

import (
	"context"
	"slices"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

type InterruptedPostgresReplicationManagedEndpoint struct {
	InterruptedManagedEndpointInspection
	Endpoint           InterruptedPostgresReplicationEndpoint
	ActiveContinuation InterruptedManagedEndpointContinuation
	ContinuationActor  workexecution.Identity
	Effect             change.Effect
	guards             []keyvalue.Condition
	dispatchAllowed    bool
}

type managedReplicationEndpointScope struct {
	InterruptedPostgresReplicationManagedEndpoint
	loaded snapshot
	lease  managedEndpointContinuation
}

// ReadInterruptedPostgresReplicationManagedEndpoint projects the existing
// activation and exact proxy custody. It grants no host mutation.
func (repository *Repository) ReadInterruptedPostgresReplicationManagedEndpoint(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity, at time.Time,
) (InterruptedPostgresReplicationManagedEndpoint, error) {
	scope, err := repository.readInterruptedPostgresReplicationManagedEndpoint(ctx, ref, revision, actor, at)
	return scope.InterruptedPostgresReplicationManagedEndpoint, err
}

func (repository *Repository) readInterruptedPostgresReplicationManagedEndpoint(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity, at time.Time,
) (managedReplicationEndpointScope, error) {
	var zero managedReplicationEndpointScope
	interrupted, err := repository.ReadPostgresReplicationInterruption(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	if interrupted.Plan.Mode != change.Managed || interrupted.Phase != PostgresReplicationInterruptedSwitchEndpoint ||
		at.Before(interrupted.Forward.Deadline) {
		return zero, invalidManagedEndpointSwitch()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	endpoint, err := repository.ReadInterruptedPostgresReplicationEndpoint(ctx, ref, revision, actor, at)
	if err != nil {
		return zero, err
	}
	checkpoint, pending := loaded.view.Checkpoint, loaded.state.Cutover
	if checkpoint.Record == nil || loaded.view.Work.Item.Item.Phase != workexecution.Running ||
		len(pending.Receipts) != 4 ||
		checkpoint.Revision != loaded.stateRevision ||
		endpoint.Activation.ReplayRevision <= 0 {
		return zero, invalidManagedEndpointSwitch()
	}
	grantRevision := interrupted.GrantRevision
	if grantRevision == 0 {
		if checkpoint.Record.Sequence != 8 || checkpoint.Revision != endpoint.Activation.ReplayRevision ||
			pending.Pending != nil {
			return zero, invalidManagedEndpointSwitch()
		}
		pending, err = pending.Begin(loaded.state.Plan)
		if err != nil {
			return zero, err
		}
	} else if checkpoint.Record.Sequence != 9 || checkpoint.Revision != grantRevision ||
		grantRevision <= endpoint.Activation.ReplayRevision {
		return zero, invalidManagedEndpointSwitch()
	}
	authority, approved, authorityGuard, err := repository.loadManagedEndpointAuthority(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	effect, err := managedEndpointEffect(pending, authority)
	if err != nil || pending.Pending == nil || effect != *pending.Pending {
		return zero, invalidManagedEndpointSwitch()
	}
	runtime, runtimeGuards, err := repository.readPublishedPostgresReplicationRuntimeInput(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	defer clear(runtime.GetCompose().GetCanonicalYaml())
	if err := validateManagedPostgresReplicationSwitch(endpoint.Activation, runtime, authority, effect); err != nil {
		return zero, err
	}
	result := managedReplicationEndpointScope{loaded: loaded}
	result.Endpoint, result.Effect = endpoint, effect
	result.InterruptedManagedEndpointInspection = InterruptedManagedEndpointInspection{
		Forward: interrupted.Forward, Plan: loaded.state.Plan, Cutover: pending, Authority: authority,
		AuthorityInput: approved, GrantRevision: grantRevision, StartDispatch: endpoint.Start.Grant.Revision,
		Candidate: endpoint.Activation.startedCandidate(),
	}
	native, err := repository.readManagedReplicationEndpointNative(ctx, ref, revision, &result, actor, at)
	if err != nil {
		return zero, err
	}
	hostFence := workqueue.HostForwardFenceKey(ref.Executor.HostID)
	rows, err := repository.readExact(ctx, revision, hostFence)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	view := loaded.view.Work
	result.dispatchAllowed = rows[0] == nil && view.Task.Task.Stop == nil && !view.Item.Item.ForwardRevoked
	native = append(native, keyvalue.Condition{Key: hostFence, ModRevision: rollbackOptionalRevision(rows[0])})
	locks, publication, err := repository.readLocks(ctx, loaded)
	if err != nil {
		return zero, err
	}
	reservations, err := repository.readReservations(ctx, loaded, publication)
	if err != nil {
		return zero, err
	}
	bridge, err := repository.preparePostgresReplicationReviewedBridgeRelease(ctx, loaded)
	if err != nil {
		return zero, err
	}
	keyvalue.ClearMutationValues(bridge.Mutations)
	guards, err := joinPostgresCredentialReadConditionsWithin(keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		interrupted.Conditions, endpoint.Conditions, runtimeGuards, locks, reservations, bridge.Conditions, native,
		[]keyvalue.Condition{authorityGuard})
	if err != nil {
		return zero, err
	}
	result.Conditions, err = repository.requirePostgresReplicationProtectedSetupAbsenceWithin(
		ctx,
		revision,
		keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		guards,
		managedReplicationEndpointLaterKeys(ref.WorkID)...)
	if err != nil {
		return zero, err
	}
	result.guards = slices.Clone(result.Conditions)
	return result, nil
}

func managedReplicationEndpointLaterKeys(workID string) []string {
	return []string{
		postgresReplicationDirectEndpointKey(workID),
		ReceiptKey(workID, 5),
		GrantKey(workID, 6),
		ReceiptKey(workID, 6),
		managedEndpointReceiptKey(
			workID,
		),
		postgresReplicationVerifiedServingKey(workID),
		postgresReplicationOriginalRetirementKey(workID),
		postgresReplicationOriginalRetiredKey(workID),
		postgresReplicationReplacementRestartKey(workID),
		postgresReplicationReplacementRestartedKey(
			workID,
		),
		postgresReplicationPublicationKey(workID),
		managedPostgresRestartActionKey(workID),
	}
}

func (repository *Repository) readManagedReplicationEndpointNative(ctx context.Context, ref AttemptRef, revision int64,
	scope *managedReplicationEndpointScope, actor workexecution.Identity, at time.Time,
) ([]keyvalue.Condition, error) {
	grantKey, dispatchKey, leaseKey := GrantKey(ref.WorkID, 5), managedEndpointDispatchKey(ref.WorkID),
		managedReplicationEndpointContinuationKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, grantKey, dispatchKey, leaseKey)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearValues(rows)
	grant, dispatch, head := rows[0], rows[1], rows[2]
	var dispatchedBy workexecution.Identity
	checkpoint := scope.loaded.view.Checkpoint.Record
	if scope.GrantRevision == 0 {
		if grant != nil || dispatch != nil || head != nil {
			return nil, invalidManagedEndpointSwitch()
		}
	} else {
		record, err := decode[storedGrant](grantKind, grant, grantKey, revision)
		if err != nil || grant.Version != 1 || grant.ModRevision != scope.GrantRevision ||
			record != (storedGrant{Attempt: ref, Effect: scope.Effect}) || checkpoint.Evidence != evidence(grant.Value, scope.Effect.Plan) {
			return nil, invalidManagedEndpointSwitch()
		}
	}
	if dispatch != nil {
		record, err := decode[storedManagedEndpointDispatch](
			managedEndpointDispatchKind,
			dispatch,
			dispatchKey,
			revision,
		)
		if err != nil || dispatch.Version != 1 || dispatch.ModRevision <= scope.GrantRevision ||
			!sameManagedEndpointDispatch(record, storedManagedEndpointDispatch{
				Attempt: ref, GrantRevision: scope.GrantRevision, Effect: scope.Effect, Authority: scope.AuthorityInput,
				Replacement: record.Replacement,
			}) || !validManagedEndpointDispatchOrigin(record, scope.Forward) ||
			record.AdmittedAt.Before(
				checkpoint.RecordedAt,
			) || record.AdmittedAt.Before(scope.Endpoint.Activation.EnableRecordedAt) ||
			record.AdmittedAt.After(at) || record.Replacement != (workexecution.Identity{}) &&
			(head == nil || !historicalPromotionRecoveryActor(ref.Executor, actor, record.Replacement)) {
			return nil, invalidManagedEndpointSwitch()
		}
		scope.DispatchRevision, scope.AdmittedAt = dispatch.ModRevision, record.AdmittedAt
		dispatchedBy = record.Replacement
	}
	if head != nil {
		lease, err := readManagedReplicationEndpointContinuation(
			head,
			leaseKey,
			revision,
			ref,
			scope.Effect,
			scope.AuthorityInput,
			scope.Candidate,
			scope.GrantRevision,
			scope.DispatchRevision,
			scope.AdmittedAt,
		)
		if err != nil || at.Before(lease.IssuedAt) ||
			!historicalPromotionRecoveryActor(ref.Executor, actor, lease.Replacement) ||
			lease.Replacement.Generation < dispatchedBy.Generation ||
			head.ModRevision == scope.DispatchRevision && lease.Replacement != dispatchedBy {
			return nil, invalidManagedEndpointSwitch()
		}
		scope.lease, scope.ContinuationActor = lease, lease.Replacement
		scope.ActiveContinuation = InterruptedManagedEndpointContinuation{
			Revision:  head.ModRevision,
			ExpiresAt: lease.ExpiresAt,
		}
	}
	return []keyvalue.Condition{{Key: grantKey, ModRevision: scope.GrantRevision},
		{
			Key:         dispatchKey,
			ModRevision: scope.DispatchRevision,
		}, {Key: leaseKey, ModRevision: scope.ActiveContinuation.Revision}}, nil
}
