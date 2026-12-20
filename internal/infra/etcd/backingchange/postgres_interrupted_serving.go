package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// InterruptedPostgresServingInspection only permits readback of an already
// serving candidate. It carries no authority to start or change a runtime.
type InterruptedPostgresServingInspection struct {
	Forward          workexecution.Attempt
	Replacement      workexecution.Identity
	Plan             change.Plan
	Cutover          change.Cutover
	GrantRevision    int64
	DispatchRevision int64
	Candidate        executionplan.StartedBackingPostgresCandidate
	Inputs           InstanceInputs
	ManagedEndpoint  *change.ManagedEndpointAuthority
	EndpointInput    workexecution.Input
	Conditions       []keyvalue.Condition
}

func (repository *Repository) ReadInterruptedPostgresServingInspection(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
) (InterruptedPostgresServingInspection, error) {
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return InterruptedPostgresServingInspection{}, err
	}
	scope, err := repository.readInterruptedPostgresServing(ctx, ref, loaded, replacement)
	if err != nil {
		return InterruptedPostgresServingInspection{}, err
	}
	if scope.GrantRevision <= 0 {
		clear(scope.Inputs.Artifact)
		clear(scope.Inputs.Runtime)
		clear(scope.Inputs.PriorRuntime)
		clear(scope.Inputs.PriorAbsence)
		return InterruptedPostgresServingInspection{}, conflict(
			"interrupted PostgreSQL serving inspection requires the committed final readback grant",
		)
	}
	return scope, nil
}

// PrepareInterruptedPostgresServingGrant allows a replacement to authorize
// readback when the preceding process committed the exact running endpoint
// but did not yet request VerifyServing. No earlier effect can advance here.
func (repository *Repository) PrepareInterruptedPostgresServingGrant(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
	at time.Time,
	allowProbe bool,
) (PreparedGrant, error) {
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return PreparedGrant{}, err
	}
	var scope InterruptedPostgresServingInspection
	if allowProbe {
		scope, err = repository.readInterruptedPostgresServingScope(ctx, ref, loaded, replacement)
	} else {
		scope, err = repository.readInterruptedPostgresServing(ctx, ref, loaded, replacement)
	}
	if err != nil {
		return PreparedGrant{}, err
	}
	defer clear(scope.Inputs.Artifact)
	defer clear(scope.Inputs.Runtime)
	defer clear(scope.Inputs.PriorRuntime)
	defer clear(scope.Inputs.PriorAbsence)
	if scope.GrantRevision != 0 {
		return PreparedGrant{Effect: *scope.Cutover.Pending, ReplayRevision: scope.GrantRevision,
			Change: workqueue.Change{Conditions: scope.Conditions}}, nil
	}
	next, err := scope.Cutover.Begin(scope.Plan)
	if err != nil || next.Pending == nil || next.Pending.Step != change.VerifyServing || next.Pending.Sequence != 6 {
		return PreparedGrant{}, conflict("interrupted PostgreSQL serving grant cannot authorize a different effect")
	}
	effect := *next.Pending
	raw, err := encode(grantKind, storedGrant{Attempt: ref, Effect: effect})
	if err != nil {
		return PreparedGrant{}, err
	}
	defer clear(raw)
	loaded.state.Cutover = next
	prepared, err := loaded.prepareTransition(
		effect,
		GrantKey(ref.WorkID, effect.Sequence),
		raw,
		2*effect.Sequence-1,
		at,
		scope.Conditions,
	)
	return PreparedGrant{Change: prepared, Effect: effect}, err
}

func (repository *Repository) readInterruptedPostgresServing(ctx context.Context, ref AttemptRef, loaded snapshot,
	replacement workexecution.Identity,
) (InterruptedPostgresServingInspection, error) {
	scope, err := repository.readInterruptedPostgresServingScope(ctx, ref, loaded, replacement)
	if err != nil {
		return InterruptedPostgresServingInspection{}, err
	}
	guards, err := repository.readInterruptedPostgresServingAccess(
		ctx,
		ref,
		loaded,
		scope.Inputs,
		scope.GrantRevision,
		scope.Candidate,
	)
	if err == nil {
		scope.Conditions, err = JoinPostgresCredentialReadConditions(scope.Conditions, guards)
	}
	if err != nil {
		clearInterruptedPostgresServingInputs(scope.Inputs)
		return InterruptedPostgresServingInspection{}, err
	}
	return scope, nil
}

func clearInterruptedPostgresServingInputs(inputs InstanceInputs) {
	clear(inputs.Artifact)
	clear(inputs.Runtime)
	clear(inputs.PriorRuntime)
	clear(inputs.PriorAbsence)
}

// readInterruptedPostgresServingScope validates the host and exact already
// running endpoint. It grants no password access or settlement by itself.
func (repository *Repository) readInterruptedPostgresServingScope(ctx context.Context, ref AttemptRef, loaded snapshot,
	replacement workexecution.Identity,
) (InterruptedPostgresServingInspection, error) {
	var zero InterruptedPostgresServingInspection
	view, plan, cutover := loaded.view, loaded.state.Plan, loaded.state.Cutover
	revision := view.Work.ReadRevision
	attempt, item := view.Attempt.Attempt, view.Work.Item.Item
	if view.CurrentExecutor || !view.ActiveAttempt || view.ExecutorRevision <= 0 || view.Work.Task.Task.Stop != nil ||
		item.ForwardRevoked || item.Phase != workexecution.Running || attempt.StartedAt == nil || attempt.FinishedAt != nil ||
		replacement.Validate() != nil || replacement.Executor != workexecution.Agent || replacement.HostID != ref.Executor.HostID ||
		replacement.Generation <= ref.Executor.Generation || !plan.Operation.ReplacesFromRecoveryPoint() ||
		(plan.Mode != change.Direct && plan.Mode != change.Managed) ||
		len(cutover.Receipts) != 5 || cutover.Receipts[4].Effect.Step != change.SwitchEndpoint ||
		cutover.Pending != nil && (cutover.Pending.Step != change.VerifyServing || cutover.Pending.Sequence != 6) {
		return zero, conflict(
			"interrupted PostgreSQL serving inspection requires the replaced attempt and its original observed endpoint",
		)
	}
	executorKey, resultKey := workqueue.ExecutorKey(replacement), postgresServingKey(ref.WorkID)
	grantKey := GrantKey(ref.WorkID, 6)
	read, err := repository.readExact(
		ctx,
		revision,
		executorKey,
		resultKey,
		ReceiptKey(ref.WorkID, 6),
		PostgresServingPublicationKey(ref.WorkID),
		grantKey,
	)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(read)
	if _, err := openPostgresCleanupExecutor(read[0], executorKey, view.ExecutorRevision, replacement); err != nil {
		return zero, err
	}
	if read[1] != nil || read[2] != nil || read[3] != nil {
		return zero, conflict("interrupted PostgreSQL serving inspection already has a serving result")
	}
	grantRevision := int64(0)
	if cutover.Pending != nil {
		grantRevision = loaded.stateRevision
	}
	if !keyvalue.ConditionMatchesRead(keyvalue.Condition{Key: grantKey, ModRevision: grantRevision}, read[4]) {
		return zero, conflict("interrupted PostgreSQL serving inspection lost its exact readback grant boundary")
	}
	candidate, endpointGuards, err := repository.ReadVerifiedPostgresEndpoint(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	start, startGuards, err := repository.readPostgresStartedObservation(ctx, ref, revision, cutover.Receipts[3])
	if err != nil {
		return zero, err
	}
	if start.Started != candidate {
		return zero, conflict("interrupted PostgreSQL serving inspection has no exact running candidate")
	}
	inputs, inputGuards, managed, err := repository.readPostgresPublicationInputs(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	keep := false
	defer func() {
		if !keep {
			clearInterruptedPostgresServingInputs(inputs)
		}
	}()
	guards := append(loaded.guards(ref), keyvalue.Condition{Key: executorKey, ModRevision: view.ExecutorRevision},
		keyvalue.Condition{Key: grantKey, ModRevision: grantRevision},
		keyvalue.Condition{Key: resultKey}, keyvalue.Condition{Key: ReceiptKey(ref.WorkID, 6)},
		keyvalue.Condition{Key: PostgresServingPublicationKey(ref.WorkID)})
	guards, err = JoinPostgresCredentialReadConditions(guards, endpointGuards, startGuards, inputGuards)
	if err != nil {
		return zero, err
	}
	guards, err = repository.readInstanceOwnerGuards(ctx, loaded, guards)
	if err != nil {
		return zero, err
	}
	claims, err := repository.readPostgresCleanupResourceClaims(ctx, view.Work)
	if err != nil {
		return zero, err
	}
	scope := InterruptedPostgresServingInspection{
		Forward:          attempt,
		Replacement:      replacement,
		Plan:             plan,
		Cutover:          cutover,
		GrantRevision:    grantRevision,
		DispatchRevision: start.DispatchRevision,
		Candidate:        candidate,
		Inputs:           inputs,
		Conditions:       append(guards, claims...),
	}
	if managed != nil {
		scope.ManagedEndpoint = &managed.authority
		scope.EndpointInput, err = managed.authority.Reference(plan)
		if err != nil {
			return zero, err
		}
	}
	keep = true
	return scope, nil
}

// PrepareInterruptedPostgresServingReceipt records a replacement inspection as
// the original task's final receipt. No new cutover effect is granted.
func (repository *Repository) PrepareInterruptedPostgresServingReceipt(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
	dispatchRevision int64,
	request PostgresServingRequest,
	at time.Time,
) (PreparedPostgresServingReceipt, error) {
	var zero PreparedPostgresServingReceipt
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	if len(loaded.state.Cutover.Receipts) == 6 {
		return repository.replayInterruptedPostgresServing(ctx, ref, loaded, replacement, dispatchRevision, request)
	}
	scope, err := repository.readInterruptedPostgresServing(ctx, ref, loaded, replacement)
	if err != nil {
		return zero, err
	}
	defer clear(scope.Inputs.Artifact)
	defer clear(scope.Inputs.Runtime)
	defer clear(scope.Inputs.PriorRuntime)
	defer clear(scope.Inputs.PriorAbsence)
	observed := request.Observation.ObservedAt
	if scope.GrantRevision <= 0 || request.GrantRevision != scope.GrantRevision ||
		dispatchRevision != scope.DispatchRevision ||
		request.Observation.Validate() != nil ||
		request.Observation.Candidate != scope.Candidate ||
		loaded.view.Checkpoint.Record == nil ||
		observed.Before(loaded.view.Checkpoint.Record.RecordedAt) ||
		observed.Before(scope.Candidate.StartedAt) ||
		observed.After(at) {
		return zero, conflict(
			"interrupted PostgreSQL serving readback differs from its grant, candidate or observation window",
		)
	}
	witness := storedPostgresServing{
		AttemptID:     ref.AttemptID,
		GrantRevision: scope.GrantRevision,
		Observation:   request.Observation,
	}
	accessGuards, err := repository.postgresServingConsumerAccess(
		ctx,
		ref,
		revision,
		loaded,
		scope.Inputs,
		witness,
		scope.Cutover.Receipts[4].Proof,
		0,
	)
	if err != nil {
		return zero, err
	}
	guards, err := JoinPostgresCredentialReadConditions(scope.Conditions, accessGuards)
	if err != nil {
		return zero, err
	}
	raw, err := environmentprojection.EncodeBackingPostgresRestoreWitness(witness)
	if err != nil {
		return zero, err
	}
	defer clear(raw)
	effect := *scope.Cutover.Pending
	receipt := change.Receipt{Effect: effect, Observed: effect.Target, Proof: evidence(raw, effect.Plan),
		ObservedEndpointEpoch: effect.EndpointEpoch}
	loaded.state.Cutover, err = scope.Cutover.Acknowledge(scope.Plan, receipt)
	if err != nil {
		return zero, err
	}
	receiptKey := ReceiptKey(ref.WorkID, effect.Sequence)
	saved, err := encode(
		receiptKind,
		storedReceipt{Attempt: ref, Report: Report{Receipt: receipt, GrantRevision: scope.GrantRevision}},
	)
	if err != nil {
		return zero, err
	}
	defer clear(saved)
	transition, err := loaded.prepareTransition(effect, receiptKey, saved, 2*effect.Sequence, at, guards)
	if err != nil {
		return zero, err
	}
	transition.Mutations = append(transition.Mutations, keyvalue.Mutation{Type: keyvalue.MutationPut,
		Key: postgresServingKey(ref.WorkID), Value: append([]byte(nil), raw...)})
	return PreparedPostgresServingReceipt{PreparedReceipt: PreparedReceipt{Change: transition}, Receipt: receipt}, nil
}

func (repository *Repository) replayInterruptedPostgresServing(ctx context.Context, ref AttemptRef, loaded snapshot,
	replacement workexecution.Identity, dispatchRevision int64, request PostgresServingRequest,
) (PreparedPostgresServingReceipt, error) {
	var zero PreparedPostgresServingReceipt
	view := loaded.view
	if view.CurrentExecutor || replacement.Validate() != nil || replacement.Executor != workexecution.Agent ||
		replacement.HostID != ref.Executor.HostID || replacement.Generation <= ref.Executor.Generation {
		return zero, conflict("interrupted PostgreSQL serving replay requires the current replacement Agent")
	}
	revision := view.Work.ReadRevision
	key := workqueue.ExecutorKey(replacement)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	if _, err := openPostgresCleanupExecutor(rows[0], key, view.ExecutorRevision, replacement); err != nil {
		return zero, err
	}
	witness, receipt, guards, err := repository.readVerifiedPostgresServing(ctx, ref, revision, loaded)
	if err != nil || witness.GrantRevision != request.GrantRevision || witness.Observation != request.Observation {
		return zero, conflict("interrupted PostgreSQL serving replay differs from the committed observation")
	}
	start, startGuards, err := repository.readPostgresStartedObservation(
		ctx,
		ref,
		revision,
		loaded.state.Cutover.Receipts[3],
	)
	if err != nil || start.DispatchRevision != dispatchRevision || start.Started != witness.Observation.Candidate {
		return zero, conflict("interrupted PostgreSQL serving replay differs from the committed candidate dispatch")
	}
	guards = append(append(loaded.guards(ref), guards...), startGuards...)
	guards = append(guards, keyvalue.Condition{Key: key, ModRevision: view.ExecutorRevision})
	return PreparedPostgresServingReceipt{PreparedReceipt: PreparedReceipt{Change: workqueue.Change{Conditions: guards},
		ReplayRevision: loaded.stateRevision}, Receipt: receipt}, nil
}
