package backingchange

import (
	"context"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// ReadManagedPostgresRestartPolicy returns the immutable restart-policy state
// beyond VerifyServing. It can reopen a completed attempt and grants no effect.
func (repository *Repository) ReadManagedPostgresRestartPolicy(ctx context.Context, ref AttemptRef, revision int64) (
	ManagedPostgresRestartSnapshot, error,
) {
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return ManagedPostgresRestartSnapshot{}, err
	}
	state, _, err := repository.readManagedPostgresRestartPolicy(ctx, ref, loaded)
	return state, err
}

func (repository *Repository) readManagedPostgresRestartPolicy(ctx context.Context, ref AttemptRef, loaded snapshot) (
	ManagedPostgresRestartSnapshot, *managedPostgresRestartReceipt, error,
) {
	var zero ManagedPostgresRestartSnapshot
	state, err := repository.readManagedPostgresRestartBasis(ctx, ref, loaded)
	if err != nil {
		return zero, nil, err
	}
	actionKey, receiptKey := managedPostgresRestartActionKey(
		ref.WorkID,
	), ManagedPostgresRestartPolicyReceiptKey(
		ref.WorkID,
	)
	revision := loaded.view.Work.ReadRevision
	rows, err := repository.readExact(ctx, revision, actionKey, receiptKey)
	if err != nil {
		return zero, nil, err
	}
	defer keyvalue.ClearValues(rows)
	basis := state.Basis
	state.ActionRevision, state.ReceiptRevision = rollbackOptionalRevision(rows[0]), rollbackOptionalRevision(rows[1])
	state.ReceiptGuard = keyvalue.Condition{Key: receiptKey, ModRevision: state.ReceiptRevision}
	state.Conditions, err = JoinPostgresCredentialReadConditions(state.Conditions, []keyvalue.Condition{
		{Key: actionKey, ModRevision: state.ActionRevision}, state.ReceiptGuard,
	})
	if err != nil {
		return zero, nil, err
	}
	if rows[0] == nil && rows[1] == nil {
		return state, nil, nil
	}
	action, err := decode[managedPostgresRestartAction](managedPostgresRestartActionKind, rows[0], actionKey, revision)
	if err != nil || rows[0].Version != 1 || state.ActionRevision <= basis.ServingRevision ||
		!validManagedPostgresRestartAction(ref, loaded, basis, action) {
		return zero, nil, invalidManagedPostgresRestartPolicy()
	}
	state.AdmittedAt, state.ExpiresAt, state.actionActor = action.AdmittedAt, action.ExpiresAt, action.Actor
	if rows[1] == nil {
		return state, nil, nil
	}
	saved, err := decode[managedPostgresRestartReceipt](
		managedPostgresRestartReceiptKind,
		rows[1],
		receiptKey,
		revision,
	)
	if err != nil || rows[1].Version != 1 || state.ReceiptRevision <= state.ActionRevision || saved.Attempt != ref ||
		!validManagedPostgresRestartActor(
			ref,
			saved.Actor,
		) || !managedPostgresRestartReporterFollowsAction(saved.Actor, action.Actor) ||
		saved.Report.Basis != basis ||
		saved.Report.ActionRevision != state.ActionRevision || !saved.Report.Observed.Serving.ObservedAt.After(action.AdmittedAt) ||
		!matchesManagedPostgresRestartObservation(basis, saved.Report.Observed, basis.Policy, saved.RecordedAt) {
		return zero, nil, invalidManagedPostgresRestartPolicy()
	}
	state.ReceiptProof, state.Receipt = evidence(rows[1].Value, loaded.state.Cutover.Plan), &saved.Report
	return state, &saved, nil
}

func (repository *Repository) readManagedPostgresRestartBasis(ctx context.Context, ref AttemptRef, loaded snapshot) (
	ManagedPostgresRestartSnapshot, error,
) {
	var zero ManagedPostgresRestartSnapshot
	view, plan, cutover := loaded.view, loaded.state.Plan, loaded.state.Cutover
	revision := view.Work.ReadRevision
	if plan.Mode != change.Managed || !plan.Operation.ReplacesFromRecoveryPoint() || cutover.Pending != nil ||
		len(cutover.Receipts) != 6 ||
		view.Checkpoint.Record == nil ||
		view.Checkpoint.Record.Sequence != 12 ||
		view.Checkpoint.Revision != loaded.stateRevision ||
		view.Attempt.Attempt.StartedAt == nil {
		return zero, invalidManagedPostgresRestartPolicy()
	}
	serving, receipt, servingGuards, err := repository.readVerifiedPostgresServing(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	endpoint, err := repository.readManagedPostgresCommittedEndpoint(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	inputs, inputGuards, err := repository.readSealedManagedPostgresInstanceInputs(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	defer clearInterruptedPostgresServingInputs(inputs)
	authority, approved, authorityGuard, err := repository.loadManagedEndpointAuthority(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	runtime, err := executionplan.OpenManagedPostgresPreparation(
		plan,
		authority,
		approved,
		ref.Executor.HostID,
		inputs.Runtime,
	)
	if err != nil {
		return zero, err
	}
	prior, err := executionplan.OpenManagedPostgresRestorePrior(
		inputs.PriorRuntime,
		inputs.PriorAbsence,
		plan,
		authority,
		runtime.GetCompose().GetAuthorizedVolumeDir(),
	)
	policy := change.RestartPolicy{Name: "unless-stopped"}
	if err != nil || prior.Topology.Primary.RestartPolicy != policy || endpoint.report.Authority != approved ||
		serving.Observation.Candidate != endpoint.started || !endpoint.report.Observation.Converged(receipt.ObservedEndpointEpoch) ||
		receipt.Effect.After != cutover.Receipts[4].Proof || endpoint.guard.ModRevision >= loaded.stateRevision {
		return zero, invalidManagedPostgresRestartPolicy()
	}
	guards, err := JoinPostgresCredentialReadConditions(loaded.guards(ref), servingGuards, endpoint.guards, inputGuards,
		[]keyvalue.Condition{authorityGuard})
	if err != nil {
		return zero, err
	}
	basis := ManagedPostgresRestartBasis{
		ServingRevision: loaded.stateRevision,
		ServingProof:    receipt.Proof,
		SwitchProof:     receipt.Effect.After,
		EndpointInput:   approved,
		Serving:         serving.Observation,
		EndpointEpoch:   receipt.ObservedEndpointEpoch,
		ConfigSHA256:    endpoint.report.ConfigSHA256,
		Policy:          policy,
	}
	return ManagedPostgresRestartSnapshot{
		Basis:          basis,
		Switch:         endpoint.report,
		SwitchRevision: endpoint.guard.ModRevision,
		Conditions:     guards,
	}, nil
}

func validManagedPostgresRestartAction(
	ref AttemptRef,
	loaded snapshot,
	basis ManagedPostgresRestartBasis,
	action managedPostgresRestartAction,
) bool {
	if action.Attempt != ref || !validManagedPostgresRestartActor(ref, action.Actor) || action.Basis != basis ||
		!matchesManagedPostgresRestartObservation(
			basis,
			action.Before,
			change.RestartPolicy{Name: "no"},
			action.AdmittedAt,
		) ||
		!recordcodec.IsCanonicalUTC(action.ExpiresAt) || !action.ExpiresAt.After(action.AdmittedAt) ||
		action.ExpiresAt.Sub(action.AdmittedAt) > managedPostgresRestartWindow ||
		action.AdmittedAt.Before(loaded.view.Checkpoint.Record.RecordedAt) {
		return false
	}
	return action.Actor != ref.Executor || (!action.ExpiresAt.After(loaded.view.Attempt.Attempt.Deadline) &&
		!action.ExpiresAt.After(loaded.view.Work.Task.Task.Deadline))
}

func validManagedPostgresRestartActor(ref AttemptRef, actor workexecution.Identity) bool {
	return actor.Validate() == nil && actor.Executor == workexecution.Agent && actor.HostID == ref.Executor.HostID &&
		(actor == ref.Executor || actor.Generation > ref.Executor.Generation)
}

func managedPostgresRestartReporterFollowsAction(actor, admitted workexecution.Identity) bool {
	return actor == admitted || actor.Generation > admitted.Generation
}

func (repository *Repository) readManagedPostgresRestartActorGuards(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	actor workexecution.Identity,
	guards []keyvalue.Condition,
) ([]keyvalue.Condition, error) {
	view := loaded.view
	if !view.ActiveAttempt || view.Work.Item.Item.Phase != workexecution.Running ||
		view.Attempt.Attempt.FinishedAt != nil ||
		view.ExecutorRevision <= 0 ||
		!validManagedPostgresRestartActor(ref, actor) {
		return nil, invalidManagedPostgresRestartPolicy()
	}
	var claims []keyvalue.Condition
	var err error
	executor := keyvalue.Condition{Key: workqueue.ExecutorKey(ref.Executor), ModRevision: view.ExecutorRevision}
	if actor == ref.Executor {
		claims, err = repository.work.ReadRunningClaimGuards(ctx, view)
	} else {
		executor, err = repository.readInterruptedManagedEndpointExecutor(ctx, ref, loaded, actor)
		if err == nil {
			claims, err = repository.readPostgresCleanupResourceClaims(ctx, view.Work)
		}
	}
	if err != nil {
		return nil, err
	}
	guards, err = JoinPostgresCredentialReadConditions(guards, claims, []keyvalue.Condition{executor})
	if err != nil {
		return nil, err
	}
	return repository.readInstanceOwnerGuards(ctx, loaded, guards)
}
