package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

type InterruptedDirectPostgresEndpoint struct {
	Forward       workexecution.Attempt
	Plan          change.Plan
	Cutover       change.Cutover
	GrantRevision int64
	Start         PostgresCandidateEnabledRequest
	AdmittedAt    time.Time
	Original      executionplan.PostgresOriginalRecoveryFence
	Inputs        InstanceInputs
	Conditions    []keyvalue.Condition
}

func (repository *Repository) ReadInterruptedDirectPostgresEndpoint(ctx context.Context, ref AttemptRef, revision int64,
	replacement workexecution.Identity,
) (InterruptedDirectPostgresEndpoint, error) {
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return InterruptedDirectPostgresEndpoint{}, err
	}
	return repository.readInterruptedDirectPostgresEndpoint(ctx, ref, loaded, replacement)
}

func (repository *Repository) readInterruptedDirectPostgresEndpoint(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	replacement workexecution.Identity,
) (InterruptedDirectPostgresEndpoint, error) {
	var zero InterruptedDirectPostgresEndpoint
	view, plan, cutover := loaded.view, loaded.state.Plan, loaded.state.Cutover
	if !interruptedDirectPostgresStartAuthorized(loaded) || view.Checkpoint.Record == nil ||
		view.Checkpoint.Revision != loaded.stateRevision || len(cutover.Receipts) != 4 {
		return zero, invalidInterruptedDirectPostgresStart()
	}
	grantKey := GrantKey(ref.WorkID, 5)
	grantRevision := int64(0)
	if cutover.Pending != nil {
		if cutover.Pending.Step != change.SwitchEndpoint || cutover.Pending.Sequence != 5 ||
			view.Checkpoint.Record.Sequence != 9 {
			return zero, invalidInterruptedDirectPostgresStart()
		}
		grantRevision = loaded.stateRevision
	} else if view.Checkpoint.Record.Sequence != 8 {
		return zero, invalidInterruptedDirectPostgresStart()
	}
	revision := view.Work.ReadRevision
	start, guards, err := repository.readPostgresStartedObservation(ctx, ref, revision, cutover.Receipts[3])
	if err != nil {
		return zero, err
	}
	dispatch, fence, dispatchGuards, err := repository.readInterruptedDirectPostgresDispatch(
		ctx,
		ref,
		loaded,
		replacement,
		start,
	)
	if err != nil {
		return zero, err
	}
	keys := []string{
		grantKey,
		ReceiptKey(ref.WorkID, 5),
		postgresEndpointObservedKey(ref.WorkID),
		GrantKey(ref.WorkID, 6),
		ReceiptKey(ref.WorkID, 6),
		postgresServingKey(ref.WorkID),
		PostgresServingPublicationKey(ref.WorkID),
	}
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	if grantRevision > 0 {
		grant, err := decode[storedGrant](grantKind, rows[0], grantKey, revision)
		if err != nil || rows[0].Version != 1 || rows[0].ModRevision != grantRevision ||
			grant != (storedGrant{Attempt: ref, Effect: *cutover.Pending}) ||
			view.Checkpoint.Record.Evidence != evidence(rows[0].Value, cutover.Plan) {
			return zero, invalidInterruptedDirectPostgresStart()
		}
	} else if rows[0] != nil {
		return zero, invalidInterruptedDirectPostgresStart()
	}
	guards = append(guards, keyvalue.Condition{Key: grantKey, ModRevision: grantRevision})
	for index, row := range rows[1:] {
		if row != nil {
			return zero, conflict("Direct PostgreSQL endpoint readback found later serving evidence")
		}
		guards = append(guards, keyvalue.Condition{Key: keys[index+1]})
	}
	inputs, inputGuard, err := repository.readInstanceInputs(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	keep := false
	defer func() {
		if !keep {
			clearInterruptedPostgresServingInputs(inputs)
		}
	}()
	_, prior, err := inputs.validate(plan, ref.Executor.HostID)
	if err != nil || prior.Runtime == nil || prior.Runtime.Target.ContainerID != fence.ContainerID ||
		validatePostgresCandidateConsumerNetwork(start.Started, prior) != nil {
		return zero, invalidInterruptedDirectPostgresStart()
	}
	access, err := repository.readReviewedPostgresCandidateAccess(ctx, plan, inputs.Access, revision)
	if err != nil {
		return zero, err
	}
	defer access.Clear()
	claims, err := repository.readPostgresCleanupResourceClaims(ctx, view.Work)
	if err != nil {
		return zero, err
	}
	guards, err = JoinPostgresCredentialReadConditions(
		append(loaded.guards(ref), inputGuard),
		guards,
		dispatchGuards,
		claims,
		access.Conditions,
	)
	if err != nil {
		return zero, err
	}
	guards, err = repository.readInstanceOwnerGuards(ctx, loaded, guards)
	if err != nil {
		return zero, err
	}
	keep = true
	return InterruptedDirectPostgresEndpoint{Forward: view.Attempt.Attempt, Plan: plan, Cutover: cutover,
		GrantRevision: grantRevision, Start: start, AdmittedAt: dispatch.AdmittedAt, Original: fence, Inputs: inputs, Conditions: guards}, nil
}

func (repository *Repository) PrepareInterruptedDirectPostgresEndpointGrant(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	replacement workexecution.Identity,
	at time.Time,
) (PreparedGrant, error) {
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return PreparedGrant{}, err
	}
	scope, err := repository.readInterruptedDirectPostgresEndpoint(ctx, ref, loaded, replacement)
	if err != nil {
		return PreparedGrant{}, err
	}
	defer clearInterruptedPostgresServingInputs(scope.Inputs)
	if scope.GrantRevision > 0 {
		return PreparedGrant{Effect: *scope.Cutover.Pending, ReplayRevision: scope.GrantRevision,
			Change: workqueue.Change{Conditions: scope.Conditions}}, nil
	}
	next, err := scope.Cutover.Begin(scope.Plan)
	if err != nil || next.Pending == nil || next.Pending.Step != change.SwitchEndpoint || next.Pending.Sequence != 5 {
		return PreparedGrant{}, invalidInterruptedDirectPostgresStart()
	}
	effect := *next.Pending
	raw, err := encode(grantKind, storedGrant{Attempt: ref, Effect: effect})
	if err != nil {
		return PreparedGrant{}, err
	}
	defer clear(raw)
	loaded.state.Cutover = next
	transition, err := loaded.prepareTransition(
		effect,
		GrantKey(ref.WorkID, effect.Sequence),
		raw,
		9,
		at,
		scope.Conditions,
	)
	return PreparedGrant{Effect: effect, Change: transition}, err
}

func (repository *Repository) PrepareInterruptedDirectPostgresEndpointReceipt(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	report InterruptedDirectPostgresStartReport,
	grantRevision int64,
	at time.Time,
) (PreparedPostgresEndpointObserved, error) {
	var zero PreparedPostgresEndpointObserved
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	attempt, cutover := loaded.view.Attempt.Attempt, loaded.state.Cutover
	request := report.Enabled
	if !interruptedDirectPostgresStartAuthorized(loaded) || len(cutover.Receipts) < 4 ||
		grantRevision <= request.DispatchRevision ||
		!workexecution.SameAssignment(report.Forward, attempt) ||
		report.Forward.StartedAt == nil ||
		attempt.StartedAt == nil ||
		!report.Forward.StartedAt.Equal(*attempt.StartedAt) ||
		!recordcodec.IsCanonicalUTC(request.ObservedAt) ||
		request.ObservedAt.After(at) ||
		request.ObservedAt.Before(request.Started.StartedAt) {
		return zero, invalidInterruptedDirectPostgresStart()
	}
	key, enabled := postgresEndpointObservedKey(ref.WorkID), cutover.Receipts[3]
	record := storedPostgresEndpointObserved{Attempt: ref, EnabledProof: enabled.Proof,
		Request: PostgresEndpointObservedRequest{
			GrantRevision: grantRevision,
			ObservedAt:    request.ObservedAt,
			Started:       request.Started,
		}}
	if len(cutover.Receipts) > 4 {
		return repository.replayInterruptedDirectPostgresEndpoint(ctx, ref, loaded, report, record)
	}
	scope, err := repository.readInterruptedDirectPostgresEndpoint(ctx, ref, loaded, report.Replacement)
	if err != nil {
		return zero, err
	}
	defer clearInterruptedPostgresServingInputs(scope.Inputs)
	if grantRevision != scope.GrantRevision || request.GrantRevision != scope.Start.GrantRevision ||
		request.DispatchRevision != scope.Start.DispatchRevision || request.Started != scope.Start.Started ||
		report.Original != scope.Original || !report.AdmittedAt.Equal(scope.AdmittedAt) ||
		request.ObservedAt.Before(
			loaded.view.Checkpoint.Record.RecordedAt,
		) || at.Sub(request.ObservedAt) > postgresRollbackPreflightAge {
		return zero, invalidInterruptedDirectPostgresStart()
	}
	effect := *scope.Cutover.Pending
	raw, err := encode(postgresEndpointObservedKind, record)
	if err != nil {
		return zero, err
	}
	receipt := change.Receipt{Effect: effect, Observed: effect.Target, Proof: evidence(raw, effect.Plan)}
	loaded.state.Cutover, err = scope.Cutover.Acknowledge(scope.Plan, receipt)
	if err != nil {
		clear(raw)
		return zero, err
	}
	native, err := encode(
		receiptKind,
		storedReceipt{Attempt: ref, Report: Report{Receipt: receipt, GrantRevision: grantRevision}},
	)
	if err != nil {
		clear(raw)
		return zero, err
	}
	defer clear(native)
	transition, err := loaded.prepareTransition(
		effect,
		ReceiptKey(ref.WorkID, effect.Sequence),
		native,
		10,
		at,
		scope.Conditions,
	)
	if err != nil {
		clear(raw)
		return zero, err
	}
	transition.Mutations = append(
		transition.Mutations,
		keyvalue.Mutation{Type: keyvalue.MutationPut, Key: key, Value: raw},
	)
	return PreparedPostgresEndpointObserved{PreparedReceipt: PreparedReceipt{Change: transition}, Receipt: receipt}, nil
}

func (repository *Repository) replayInterruptedDirectPostgresEndpoint(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	report InterruptedDirectPostgresStartReport,
	record storedPostgresEndpointObserved,
) (PreparedPostgresEndpointObserved, error) {
	var zero PreparedPostgresEndpointObserved
	cutover, revision := loaded.state.Cutover, loaded.view.Work.ReadRevision
	start, startGuards, err := repository.readPostgresStartedObservation(ctx, ref, revision, cutover.Receipts[3])
	if err != nil || start.Started != report.Enabled.Started || start.GrantRevision != report.Enabled.GrantRevision ||
		start.DispatchRevision != report.Enabled.DispatchRevision {
		return zero, invalidInterruptedDirectPostgresStart()
	}
	dispatch, fence, dispatchGuards, err := repository.readInterruptedDirectPostgresDispatch(
		ctx,
		ref,
		loaded,
		report.Replacement,
		start,
	)
	if err != nil || !dispatch.AdmittedAt.Equal(report.AdmittedAt) || fence != report.Original {
		return zero, invalidInterruptedDirectPostgresStart()
	}
	receipt := cutover.Receipts[4]
	saved, recorded, receiptGuards, err := readPostgresRestoreEvidence[storedPostgresEndpointObserved](
		ctx,
		repository,
		ref,
		revision,
		receipt,
		postgresEndpointObservedKey(ref.WorkID),
		postgresEndpointObservedKind,
	)
	if err != nil || receipt.Effect.Step != change.SwitchEndpoint || saved != record ||
		recorded <= record.Request.GrantRevision {
		return zero, invalidInterruptedDirectPostgresStart()
	}
	guards, err := JoinPostgresCredentialReadConditions(loaded.guards(ref), startGuards, dispatchGuards, receiptGuards)
	if err != nil {
		return zero, err
	}
	return PreparedPostgresEndpointObserved{
		PreparedReceipt: PreparedReceipt{Change: workqueue.Change{Conditions: guards},
			ReplayRevision: recorded},
		Receipt: receipt,
	}, nil
}

func (repository *Repository) readInterruptedDirectPostgresDispatch(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	replacement workexecution.Identity,
	request PostgresCandidateEnabledRequest,
) (storedPostgresCandidateStart, executionplan.PostgresOriginalRecoveryFence, []keyvalue.Condition, error) {
	var zero storedPostgresCandidateStart
	var noFence executionplan.PostgresOriginalRecoveryFence
	view, cutover := loaded.view, loaded.state.Cutover
	revision := view.Work.ReadRevision
	executorKey, dispatchKey := workqueue.ExecutorKey(replacement), postgresCandidateStartKey(ref.WorkID)
	if replacement.Validate() != nil || replacement.Executor != workexecution.Agent ||
		replacement.HostID != ref.Executor.HostID ||
		replacement.Generation <= ref.Executor.Generation {
		return zero, noFence, nil, invalidInterruptedDirectPostgresStart()
	}
	rows, err := repository.readExact(ctx, revision, executorKey, dispatchKey)
	if err != nil {
		return zero, noFence, nil, err
	}
	defer keyvalue.ClearValues(rows)
	if _, err := openPostgresCleanupExecutor(rows[0], executorKey, view.ExecutorRevision, replacement); err != nil {
		return zero, noFence, nil, err
	}
	dispatch, err := decode[storedPostgresCandidateStart](postgresCandidateStartKind, rows[1], dispatchKey, revision)
	if err != nil || rows[1].Version != 1 || rows[1].ModRevision != request.DispatchRevision ||
		dispatch.Attempt != ref ||
		dispatch.Request != (PostgresCandidateStartRequest{GrantRevision: request.GrantRevision, Candidate: request.Started.Prepared}) ||
		dispatch.FinalDataProof != cutover.Receipts[2].Proof ||
		!recordcodec.IsCanonicalUTC(dispatch.AdmittedAt) ||
		request.Started.StartedAt.Before(dispatch.AdmittedAt) ||
		!request.Started.StartedAt.Before(view.Attempt.Attempt.Deadline) {
		return zero, noFence, nil, invalidInterruptedDirectPostgresStart()
	}
	fence, _, guards, err := readPostgresRestoreEvidence[storedPostgresFenceReceipt](ctx, repository, ref, revision,
		cutover.Receipts[1], postgresFenceReceiptKey(ref.WorkID), postgresFenceReceiptKind)
	if err != nil || fence.Attempt != ref || fence.Request.Present == nil || fence.Request.Absence != nil {
		return zero, noFence, nil, invalidInterruptedDirectPostgresStart()
	}
	stopped := fence.Request.Present
	return dispatch, executionplan.PostgresOriginalRecoveryFence{
			ContainerID: stopped.ContainerID,
			StartedAt:   stopped.StartedAt,
			FinishedAt:  stopped.FinishedAt,
			Data:        stopped.Storage,
		}, append(
			guards,
			keyvalue.Condition{Key: executorKey, ModRevision: view.ExecutorRevision},
			keyvalue.Condition{Key: dispatchKey, ModRevision: request.DispatchRevision},
		), nil
}
