package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
)

type storedManagedEndpointReplicationRecovery struct {
	Actor              workexecution.Identity                 `json:"actor"`
	ExecutorRevision   int64                                  `json:"executor_revision"`
	ActivationRevision int64                                  `json:"activation_revision"`
	Continuation       InterruptedManagedEndpointContinuation `json:"continuation"`
	ScopeSHA256        string                                 `json:"scope_sha256"`
	RecordedAt         time.Time                              `json:"recorded_at"`
}

// CommitInterruptedPostgresReplicationManagedEndpoint acknowledges a
// converged route under its exact continuation. It leaves Work and claims
// held for the remaining serving and retirement effects.
func (repository *Repository) CommitInterruptedPostgresReplicationManagedEndpoint(ctx context.Context,
	ref AttemptRef, revision int64, actor workexecution.Identity, session []keyvalue.Condition,
	activationRevision int64, continuation InterruptedManagedEndpointContinuation,
	report change.ManagedEndpointSwitchReport, scopeSHA256 string, at time.Time,
) (int64, change.Receipt, error) {
	var zero change.Receipt
	if ref.validate() != nil || activationRevision <= 0 ||
		!validBridgeRetirementActor(ref.Executor, actor, actor) ||
		!validPostgresReplicationProtectedSetupDigest(scopeSHA256) || !recordcodec.IsCanonicalUTC(at) {
		return 0, zero, invalidManagedEndpointSwitch()
	}
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return 0, zero, err
	}
	if loaded.state.Plan.Operation != change.ChangeRuntime || loaded.state.Plan.Mode != change.Managed {
		return 0, zero, invalidManagedEndpointSwitch()
	}
	if len(loaded.state.Cutover.Receipts) >= 5 {
		return repository.replayInterruptedPostgresReplicationManagedEndpoint(ctx, ref, loaded, actor, session,
			activationRevision, continuation, report, scopeSHA256, at)
	}
	scope, err := repository.readInterruptedPostgresReplicationManagedEndpoint(ctx, ref, revision, actor, at)
	if err != nil {
		return 0, zero, err
	}
	if scope.Endpoint.Activation.ReplayRevision != activationRevision || scope.ContinuationActor != actor ||
		scope.ActiveContinuation != continuation || report.GrantRevision != scope.GrantRevision ||
		report.DispatchRevision != scope.DispatchRevision ||
		validateManagedEndpointReport(scope.Authority, scope.AuthorityInput, scope.Effect, report) != nil ||
		!validManagedReplicationEndpointRecoveryReadback(report, scope.lease, at) {
		return 0, zero, invalidManagedEndpointSwitch()
	}
	return repository.commitManagedReplicationEndpointReceipt(ctx, ref, scope, session, report, scopeSHA256, at)
}

func validManagedReplicationEndpointRecoveryReadback(report change.ManagedEndpointSwitchReport,
	lease managedEndpointContinuation, at time.Time,
) bool {
	return recordcodec.IsCanonicalUTC(report.ObservedAt) && !report.ObservedAt.Before(lease.IssuedAt) &&
		report.ObservedAt.Before(lease.ExpiresAt) && !report.ObservedAt.After(at) &&
		at.Sub(report.ObservedAt) <= postgresReplicationWriterFencePreflightAge
}

func (repository *Repository) commitManagedReplicationEndpointReceipt(ctx context.Context, ref AttemptRef,
	scope managedReplicationEndpointScope, session []keyvalue.Condition, report change.ManagedEndpointSwitchReport,
	scopeSHA256 string, at time.Time,
) (int64, change.Receipt, error) {
	var zero change.Receipt
	loaded, effect := scope.loaded, scope.Effect
	recovery := &storedManagedEndpointReplicationRecovery{
		Actor: scope.ContinuationActor, ExecutorRevision: loaded.view.ExecutorRevision,
		ActivationRevision: scope.Endpoint.Activation.ReplayRevision, Continuation: scope.ActiveContinuation,
		ScopeSHA256: scopeSHA256, RecordedAt: at,
	}
	raw, err := encode(
		managedEndpointReceiptKind,
		storedManagedEndpointSwitch{Attempt: ref, Report: report, ReplicationRecovery: recovery},
	)
	if err != nil {
		return 0, zero, err
	}
	receipt := change.Receipt{
		Effect:                effect,
		Observed:              effect.Target,
		ObservedEndpointEpoch: effect.EndpointEpoch,
		Proof:                 evidence(raw, effect.Plan),
	}
	loaded.state.Cutover, err = scope.Cutover.Acknowledge(scope.Plan, receipt)
	if err != nil {
		clear(raw)
		return 0, zero, err
	}
	recorded, err := encode(
		receiptKind,
		storedReceipt{Attempt: ref, Report: Report{Receipt: receipt, GrantRevision: scope.GrantRevision}},
	)
	if err != nil {
		clear(raw)
		return 0, zero, err
	}
	defer clear(recorded)
	transition, err := loaded.prepareTransition(effect, ReceiptKey(ref.WorkID, 5), recorded, 10, at, loaded.guards(ref))
	if err != nil {
		clear(raw)
		return 0, zero, err
	}
	transition.Mutations = append(transition.Mutations, keyvalue.Mutation{Type: keyvalue.MutationPut,
		Key: managedEndpointReceiptKey(ref.WorkID), Value: raw})
	committed, err := repository.commitRecoveredPostgresEndpointTransition(ctx, transition, scope.guards, session,
		scope.ActiveContinuation.Revision)
	if err != nil {
		return 0, zero, err
	}
	return committed, receipt, nil
}

func (repository *Repository) readManagedReplicationEndpointReceiptGuard(ctx context.Context, ref AttemptRef,
	revision, committed int64, loaded snapshot, candidate executionplan.StartedBackingPostgresCandidate,
	receipt change.Receipt, saved storedManagedEndpointSwitch, dispatch storedManagedEndpointDispatch,
) (keyvalue.Condition, error) {
	var zero keyvalue.Condition
	recovery := saved.ReplicationRecovery
	if recovery == nil {
		return zero, nil
	}
	report := saved.Report
	if loaded.state.Plan.Operation != change.ChangeRuntime || !recordcodec.IsCanonicalUTC(recovery.RecordedAt) ||
		recovery.ActivationRevision <= 0 || recovery.ActivationRevision >= report.GrantRevision ||
		recovery.ExecutorRevision <= 0 || recovery.ExecutorRevision >= committed ||
		recovery.Continuation.Revision >= committed || !validPostgresReplicationProtectedSetupDigest(recovery.ScopeSHA256) {
		return zero, invalidManagedEndpointSwitch()
	}
	key := managedReplicationEndpointContinuationKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key, ReceiptKey(ref.WorkID, 4))
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	row, activation := rows[0], rows[1]
	lease, err := readManagedReplicationEndpointContinuation(row, key, revision, ref, receipt.Effect, report.Authority,
		candidate, report.GrantRevision, report.DispatchRevision, dispatch.AdmittedAt)
	if err != nil || row.ModRevision != recovery.Continuation.Revision ||
		activation == nil || activation.ModRevision != recovery.ActivationRevision || activation.Version != 1 ||
		lease.Replacement != recovery.Actor || !lease.ExpiresAt.Equal(recovery.Continuation.ExpiresAt) ||
		lease.Replacement.Generation < dispatch.Replacement.Generation ||
		row.ModRevision == report.DispatchRevision && lease.Replacement != dispatch.Replacement ||
		lease.IssuedAt.Before(loaded.view.Attempt.Attempt.Deadline) ||
		!validManagedReplicationEndpointRecoveryReadback(report, lease, recovery.RecordedAt) {
		return zero, invalidManagedEndpointSwitch()
	}
	return keyvalue.Condition{Key: key, ModRevision: row.ModRevision}, nil
}

func (repository *Repository) replayInterruptedPostgresReplicationManagedEndpoint(ctx context.Context, ref AttemptRef,
	loaded snapshot, actor workexecution.Identity, session []keyvalue.Condition, activationRevision int64,
	continuation InterruptedManagedEndpointContinuation, report change.ManagedEndpointSwitchReport,
	scopeSHA256 string, at time.Time,
) (int64, change.Receipt, error) {
	var zero change.Receipt
	executor, err := repository.readInterruptedManagedEndpointExecutor(ctx, ref, loaded, actor)
	if err != nil {
		return 0, zero, err
	}
	endpoint, err := repository.readManagedPostgresCommittedEndpoint(ctx, ref, loaded.view.Work.ReadRevision, loaded)
	if err != nil {
		return 0, zero, err
	}
	recovery := endpoint.replicationRecovery
	if recovery == nil || recovery.ActivationRevision != activationRevision || recovery.Actor != actor ||
		recovery.Continuation != continuation || recovery.ScopeSHA256 != scopeSHA256 || endpoint.report != report ||
		at.Before(recovery.RecordedAt) || executor.ModRevision < recovery.ExecutorRevision {
		return 0, zero, invalidManagedEndpointSwitch()
	}
	guards, err := joinPostgresCredentialReadConditionsWithin(keyvalue.MaximumDirectPostgresRestoreOperationsPerArm,
		loaded.guards(ref), endpoint.guards, session, []keyvalue.Condition{executor})
	if err != nil {
		return 0, zero, err
	}
	if err := repository.confirmGrantReplay(ctx, guards, keyvalue.MaximumDirectPostgresRestoreOperationsPerArm); err != nil {
		return 0, zero, err
	}
	return endpoint.guard.ModRevision, loaded.state.Cutover.Receipts[4], nil
}
