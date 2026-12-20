package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

type InterruptedManagedEndpointInspection struct {
	Forward          workexecution.Attempt
	Plan             change.Plan
	Cutover          change.Cutover
	Authority        change.ManagedEndpointAuthority
	AuthorityInput   workexecution.Input
	GrantRevision    int64
	DispatchRevision int64
	StartDispatch    int64
	AdmittedAt       time.Time
	Candidate        executionplan.StartedBackingPostgresCandidate
	Inputs           InstanceInputs
	Conditions       []keyvalue.Condition
}

// ReadInterruptedManagedEndpointInspection reopens the durable original
// dispatch. Its replacement can inspect the successor route but cannot
// request a new SwitchEndpoint grant or dispatch through this path.
func (repository *Repository) ReadInterruptedManagedEndpointInspection(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
) (InterruptedManagedEndpointInspection, error) {
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return InterruptedManagedEndpointInspection{}, err
	}
	return repository.readInterruptedManagedEndpointInspection(ctx, ref, loaded, replacement, false)
}

func (repository *Repository) readInterruptedManagedEndpointInspection(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	replacement workexecution.Identity,
	allowUndispatched bool,
) (InterruptedManagedEndpointInspection, error) {
	var zero InterruptedManagedEndpointInspection
	view, plan, cutover := loaded.view, loaded.state.Plan, loaded.state.Cutover
	checkpoint, attempt := view.Checkpoint, view.Attempt.Attempt
	if !view.ActiveAttempt || attempt.StartedAt == nil || attempt.FinishedAt != nil ||
		view.Work.Task.Task.Stop != nil || view.Work.Item.Item.ForwardRevoked || view.Work.Item.Item.Phase != workexecution.Running ||
		plan.Mode != change.Managed || !plan.Operation.ReplacesFromRecoveryPoint() ||
		checkpoint.Record == nil || checkpoint.Record.Sequence != 9 || checkpoint.Revision != loaded.stateRevision ||
		len(cutover.Receipts) != 4 || cutover.Pending == nil || cutover.Pending.Step != change.SwitchEndpoint {
		return zero, invalidManagedEndpointSwitch()
	}
	executorGuard, err := repository.readInterruptedManagedEndpointExecutor(ctx, ref, loaded, replacement)
	if err != nil {
		return zero, err
	}
	revision := view.Work.ReadRevision
	authority, approved, authorityGuard, err := repository.loadManagedEndpointAuthority(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	effect, err := managedEndpointEffect(cutover, authority)
	if err != nil || effect != *cutover.Pending {
		return zero, invalidManagedEndpointSwitch()
	}
	grantKey, dispatchKey := GrantKey(ref.WorkID, effect.Sequence), managedEndpointDispatchKey(ref.WorkID)
	nativeKey, receiptKey := ReceiptKey(ref.WorkID, effect.Sequence), managedEndpointReceiptKey(ref.WorkID)
	values, err := repository.readExact(ctx, revision, grantKey, dispatchKey, nativeKey, receiptKey)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(values)
	grant, err := decode[storedGrant](grantKind, values[0], grantKey, revision)
	if err != nil || values[0].Version != 1 || values[0].ModRevision != checkpoint.Revision ||
		grant != (storedGrant{Attempt: ref, Effect: effect}) ||
		checkpoint.Record.StageID != stageID(view.Work.Task.Task, effect.Step) ||
		checkpoint.Record.Evidence != evidence(values[0].Value, cutover.Plan) || values[2] != nil || values[3] != nil {
		return zero, invalidManagedEndpointSwitch()
	}
	grantRevision := values[0].ModRevision
	var dispatch storedManagedEndpointDispatch
	dispatchRevision := rollbackOptionalRevision(values[1])
	if dispatchRevision != 0 {
		dispatch, err = decode[storedManagedEndpointDispatch](
			managedEndpointDispatchKind,
			values[1],
			dispatchKey,
			revision,
		)
		if err != nil || values[1].Version != 1 || dispatchRevision <= grantRevision ||
			!sameManagedEndpointDispatch(dispatch, storedManagedEndpointDispatch{Attempt: ref, Effect: effect,
				GrantRevision: grantRevision, Authority: approved, Replacement: dispatch.Replacement}) ||
			dispatch.AdmittedAt.Before(
				checkpoint.Record.RecordedAt,
			) || !validManagedEndpointDispatchOrigin(dispatch, attempt) {
			return zero, invalidManagedEndpointSwitch()
		}
	} else if !allowUndispatched {
		return zero, invalidManagedEndpointSwitch()
	}
	start, startGuards, err := repository.readPostgresStartedObservation(ctx, ref, revision, cutover.Receipts[3])
	if err != nil {
		return zero, err
	}
	if start.DispatchRevision >= grantRevision || dispatchRevision > 0 && start.ObservedAt.After(dispatch.AdmittedAt) ||
		executionplan.ValidateManagedPostgresCandidateNetwork(start.Started, authority) != nil {
		return zero, invalidManagedEndpointSwitch()
	}
	inputs, inputGuards, err := repository.readSealedManagedPostgresInstanceInputs(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	keep := false
	defer func() {
		if !keep {
			clearInterruptedPostgresServingInputs(inputs)
		}
	}()
	switchGuards, err := repository.readManagedPostgresSwitchAuthority(ctx, ref, revision, loaded, inputs)
	if err != nil {
		return zero, err
	}
	claims, err := repository.readPostgresCleanupResourceClaims(ctx, view.Work)
	if err != nil {
		return zero, err
	}
	guards := append(loaded.guards(ref), executorGuard, authorityGuard,
		keyvalue.Condition{Key: grantKey, ModRevision: grantRevision},
		keyvalue.Condition{Key: dispatchKey, ModRevision: dispatchRevision},
		keyvalue.Condition{Key: nativeKey}, keyvalue.Condition{Key: receiptKey})
	guards, err = JoinPostgresCredentialReadConditions(guards, inputGuards, startGuards, switchGuards, claims)
	if err != nil {
		return zero, err
	}
	guards, err = repository.readInstanceOwnerGuards(ctx, loaded, guards)
	if err != nil {
		return zero, err
	}
	keep = true
	return InterruptedManagedEndpointInspection{Forward: attempt, Plan: plan, Cutover: cutover, Authority: authority,
		AuthorityInput: approved, GrantRevision: grantRevision, DispatchRevision: dispatchRevision, AdmittedAt: dispatch.AdmittedAt,
		StartDispatch: start.DispatchRevision, Candidate: start.Started, Inputs: inputs, Conditions: guards}, nil
}

func validManagedEndpointDispatchOrigin(dispatch storedManagedEndpointDispatch, attempt workexecution.Attempt) bool {
	replacement := dispatch.Replacement
	if attempt.StartedAt == nil || dispatch.AdmittedAt.IsZero() || dispatch.AdmittedAt.Before(*attempt.StartedAt) {
		return false
	}
	if replacement == (workexecution.Identity{}) {
		return dispatch.AdmittedAt.Before(attempt.Deadline)
	}
	return replacement.Validate() == nil && replacement.Executor == workexecution.Agent &&
		replacement.HostID == attempt.Executor.HostID && replacement.Generation > attempt.Executor.Generation
}

func (repository *Repository) readInterruptedManagedEndpointExecutor(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	replacement workexecution.Identity,
) (keyvalue.Condition, error) {
	view := loaded.view
	if view.CurrentExecutor || view.ExecutorRevision <= 0 || replacement.Validate() != nil ||
		replacement.Executor != workexecution.Agent || replacement.HostID != ref.Executor.HostID ||
		replacement.Generation <= ref.Executor.Generation {
		return keyvalue.Condition{}, invalidManagedEndpointSwitch()
	}
	key := workqueue.ExecutorKey(replacement)
	rows, err := repository.readExact(ctx, view.Work.ReadRevision, key)
	if err != nil {
		return keyvalue.Condition{}, err
	}
	defer keyvalue.ClearValues(rows)
	// Ready reconciles interrupted work before saving the replacement's
	// availability. The delivery owner checks the authenticated Ready signal.
	if _, err := openPostgresCleanupExecutor(rows[0], key, view.ExecutorRevision, replacement); err != nil {
		return keyvalue.Condition{}, invalidManagedEndpointSwitch()
	}
	return keyvalue.Condition{Key: key, ModRevision: view.ExecutorRevision}, nil
}

// PrepareInterruptedManagedEndpointReceipt accounts for the original
// dispatched effect once the current same-host Agent observes convergence.
func (repository *Repository) PrepareInterruptedManagedEndpointReceipt(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
	candidate executionplan.StartedBackingPostgresCandidate,
	admittedAt time.Time,
	continuation InterruptedManagedEndpointContinuation,
	report change.ManagedEndpointSwitchReport,
	at time.Time,
) (ManagedEndpointSwitchReceipt, error) {
	var zero ManagedEndpointSwitchReceipt
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	if len(loaded.state.Cutover.Receipts) >= 5 {
		return repository.replayInterruptedManagedEndpointReceipt(
			ctx,
			ref,
			loaded,
			replacement,
			candidate,
			admittedAt,
			continuation,
			report,
		)
	}
	scope, err := repository.readInterruptedManagedEndpointInspection(ctx, ref, loaded, replacement, false)
	if err != nil {
		return zero, err
	}
	defer clearInterruptedPostgresServingInputs(scope.Inputs)
	effect := *scope.Cutover.Pending
	if candidate != scope.Candidate || !admittedAt.Equal(scope.AdmittedAt) ||
		validateManagedEndpointReport(scope.Authority, scope.AuthorityInput, effect, report) != nil ||
		report.GrantRevision != scope.GrantRevision || report.DispatchRevision != scope.DispatchRevision ||
		report.ObservedAt.Before(scope.AdmittedAt) || report.ObservedAt.Before(scope.Candidate.StartedAt) ||
		report.ObservedAt.After(at) {
		return zero, invalidManagedEndpointSwitch()
	}
	continuationGuard, err := repository.readManagedEndpointContinuationReportGuard(
		ctx,
		ref,
		revision,
		replacement,
		candidate,
		admittedAt,
		effect,
		continuation,
		report,
	)
	if err != nil {
		return zero, err
	}
	if continuationGuard.Key != "" {
		scope.Conditions = append(scope.Conditions, continuationGuard)
	} else if !admittedAt.Before(scope.Forward.Deadline) {
		return zero, invalidManagedEndpointSwitch()
	}
	raw, err := encode(managedEndpointReceiptKind, storedManagedEndpointSwitch{Attempt: ref, Report: report})
	if err != nil {
		return zero, err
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
		return zero, err
	}
	recorded, err := encode(
		receiptKind,
		storedReceipt{Attempt: ref, Report: Report{Receipt: receipt, GrantRevision: scope.GrantRevision}},
	)
	if err != nil {
		clear(raw)
		return zero, err
	}
	defer clear(recorded)
	transition, err := loaded.prepareTransition(
		effect,
		ReceiptKey(ref.WorkID, effect.Sequence),
		recorded,
		2*effect.Sequence,
		at,
		scope.Conditions,
	)
	if err != nil {
		clear(raw)
		return zero, err
	}
	transition.Mutations = append(
		transition.Mutations,
		keyvalue.Mutation{Type: keyvalue.MutationPut, Key: managedEndpointReceiptKey(ref.WorkID), Value: raw},
	)
	return ManagedEndpointSwitchReceipt{PreparedReceipt: PreparedReceipt{Change: transition}, Receipt: receipt}, nil
}

func (repository *Repository) replayInterruptedManagedEndpointReceipt(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	replacement workexecution.Identity,
	candidate executionplan.StartedBackingPostgresCandidate,
	admittedAt time.Time,
	continuation InterruptedManagedEndpointContinuation,
	report change.ManagedEndpointSwitchReport,
) (ManagedEndpointSwitchReceipt, error) {
	var zero ManagedEndpointSwitchReceipt
	executorGuard, err := repository.readInterruptedManagedEndpointExecutor(ctx, ref, loaded, replacement)
	if err != nil {
		return zero, err
	}
	endpoint, err := repository.readManagedPostgresCommittedEndpoint(ctx, ref, loaded.view.Work.ReadRevision, loaded)
	if err != nil {
		return zero, err
	}
	if endpoint.report != report || endpoint.started != candidate || !endpoint.admittedAt.Equal(admittedAt) {
		return zero, invalidManagedEndpointSwitch()
	}
	receipt := loaded.state.Cutover.Receipts[4]
	continuationGuard, err := repository.readManagedEndpointContinuationReportGuard(
		ctx,
		ref,
		loaded.view.Work.ReadRevision,
		replacement,
		candidate,
		admittedAt,
		receipt.Effect,
		continuation,
		report,
	)
	if err != nil || continuationGuard.ModRevision >= endpoint.guard.ModRevision {
		return zero, invalidManagedEndpointSwitch()
	}
	extra := []keyvalue.Condition{executorGuard}
	if continuationGuard.Key != "" {
		extra = append(extra, continuationGuard)
	}
	guards, err := JoinPostgresCredentialReadConditions(loaded.guards(ref), endpoint.guards, extra)
	if err != nil {
		return zero, err
	}
	return ManagedEndpointSwitchReceipt{Receipt: receipt, PreparedReceipt: PreparedReceipt{
		Change: workqueue.Change{Conditions: guards}, ReplayRevision: endpoint.guard.ModRevision,
	}}, nil
}
