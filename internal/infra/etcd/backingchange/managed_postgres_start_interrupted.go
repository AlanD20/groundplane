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

type InterruptedManagedPostgresStart struct {
	Forward          workexecution.Attempt
	Plan             change.Plan
	Cutover          change.Cutover
	Authority        change.ManagedEndpointAuthority
	AuthorityInput   workexecution.Input
	GrantRevision    int64
	DispatchRevision int64
	AdmittedAt       time.Time
	Candidate        executionplan.DormantBackingCandidate
	Fence            PostgresFencePresent
	PriorTopology    change.ManagedPostgresTopology
	Inputs           InstanceInputs
	Conditions       []keyvalue.Condition
}

// PrepareInterruptedManagedPostgresStartedReceipt records readback of an
// already running candidate. It feeds the ordinary checkpoint 8 continuation
// without reopening the old Agent's permission to start anything.
func (repository *Repository) PrepareInterruptedManagedPostgresStartedReceipt(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	report executionplan.InterruptedManagedPostgresStartScope,
	request PostgresCandidateEnabledRequest,
	at time.Time,
) (PreparedPostgresCandidateEnabled, error) {
	var zero PreparedPostgresCandidateEnabled
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	if loaded.state.Plan.Mode != change.Managed || len(loaded.state.Cutover.Receipts) < 3 {
		return zero, conflict("Managed PostgreSQL start readback requires the native restore and its final data")
	}
	if !workexecution.SameAssignment(report.Forward, loaded.view.Attempt.Attempt) ||
		report.Forward.StartedAt == nil || loaded.view.Attempt.Attempt.StartedAt == nil ||
		!report.Forward.StartedAt.Equal(*loaded.view.Attempt.Attempt.StartedAt) ||
		report.GrantRevision != request.GrantRevision || report.DispatchRevision != request.DispatchRevision {
		return zero, conflict("Managed PostgreSQL start readback names a different original attempt or dispatch")
	}
	if prior := loaded.state.Plan.PriorAbsence; prior == nil && report.PriorAbsence != (workexecution.Input{}) ||
		prior != nil && report.PriorAbsence != *prior {
		return zero, conflict("Managed PostgreSQL start readback names a different predecessor proof")
	}
	request.Started.StartedAt, request.ObservedAt, at = request.Started.StartedAt.UTC(), request.ObservedAt.UTC(), at.UTC()
	cutover := loaded.state.Cutover
	record := storedPostgresCandidateEnabled{Attempt: ref, Request: request, FinalDataProof: cutover.Receipts[2].Proof}
	witnessKey := postgresCandidateEnabledKey(ref.WorkID)
	if len(cutover.Receipts) >= 4 {
		executor, err := repository.readInterruptedManagedEndpointExecutor(ctx, ref, loaded, report.Replacement)
		if err != nil {
			return zero, err
		}
		receipt := cutover.Receipts[3]
		saved, recorded, guards, err := readPostgresRestoreEvidence[storedPostgresCandidateEnabled](
			ctx,
			repository,
			ref,
			revision,
			receipt,
			witnessKey,
			postgresCandidateEnabledKind,
		)
		if err != nil || receipt.Effect.Step != change.EnableCandidate || saved != record {
			return zero, conflict("Managed PostgreSQL start readback differs from the original committed receipt")
		}
		original, err := repository.confirmInterruptedManagedPostgresStartReplay(
			ctx,
			ref,
			revision,
			loaded,
			report,
			record,
		)
		if err != nil {
			return zero, err
		}
		guards, err = JoinPostgresCredentialReadConditions(append(loaded.guards(ref), executor), guards, original)
		if err != nil {
			return zero, err
		}
		return PreparedPostgresCandidateEnabled{
			PreparedReceipt: PreparedReceipt{Change: workqueue.Change{Conditions: guards},
				ReplayRevision: recorded},
			Receipt: receipt,
		}, nil
	}
	scope, err := repository.readInterruptedManagedPostgresStart(ctx, ref, loaded, report.Replacement)
	if err != nil {
		return zero, err
	}
	defer clearInterruptedPostgresServingInputs(scope.Inputs)
	fence := executionplan.PostgresRollbackFencedRuntime{
		ContainerID: scope.Fence.ContainerID,
		StartedAt:   scope.Fence.StartedAt,
		FinishedAt:  scope.Fence.FinishedAt,
		Storage:     scope.Fence.Storage,
	}
	if scope.DispatchRevision == 0 || request.GrantRevision != scope.GrantRevision ||
		request.DispatchRevision != scope.DispatchRevision ||
		!report.AdmittedAt.Equal(scope.AdmittedAt) ||
		report.Fence != fence ||
		request.Started.Prepared != scope.Candidate ||
		request.Started.Validate() != nil ||
		request.Started.StartedAt.Before(scope.AdmittedAt) ||
		!request.Started.StartedAt.Before(scope.Forward.Deadline) ||
		!recordcodec.IsCanonicalUTC(request.ObservedAt) ||
		request.ObservedAt.Before(request.Started.StartedAt) ||
		!recordcodec.IsCanonicalUTC(at) ||
		request.ObservedAt.After(at) ||
		at.Sub(request.ObservedAt) > 30*time.Second ||
		executionplan.ValidateManagedPostgresCandidateNetwork(request.Started, scope.Authority) != nil {
		return zero, conflict("Managed PostgreSQL start readback differs from the admitted running candidate")
	}
	original := scope.PriorTopology
	if request.Started.EndpointID == original.PrimaryEndpointID ||
		request.Started.EndpointID == original.ProxyUpstreamEndpointID {
		return zero, conflict("Managed PostgreSQL start readback reuses another runtime's endpoint")
	}
	raw, err := encode(postgresCandidateEnabledKind, record)
	if err != nil {
		return zero, err
	}
	effect := *scope.Cutover.Pending
	receipt := change.Receipt{Effect: effect, Observed: effect.Target, Proof: evidence(raw, effect.Plan)}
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
		keyvalue.Mutation{Type: keyvalue.MutationPut, Key: witnessKey, Value: raw},
	)
	return PreparedPostgresCandidateEnabled{PreparedReceipt: PreparedReceipt{Change: transition}, Receipt: receipt}, nil
}

func (repository *Repository) confirmInterruptedManagedPostgresStartReplay(
	ctx context.Context,
	ref AttemptRef,
	revision int64,
	loaded snapshot,
	report executionplan.InterruptedManagedPostgresStartScope,
	record storedPostgresCandidateEnabled,
) ([]keyvalue.Condition, error) {
	dispatchKey := postgresCandidateStartKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, dispatchKey)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearValues(rows)
	dispatch, err := decode[storedPostgresCandidateStart](postgresCandidateStartKind, rows[0], dispatchKey, revision)
	request := record.Request
	if err != nil || rows[0].Version != 1 || rows[0].ModRevision != request.DispatchRevision ||
		dispatch.Attempt != ref ||
		dispatch.Request != (PostgresCandidateStartRequest{GrantRevision: request.GrantRevision, Candidate: request.Started.Prepared}) ||
		dispatch.FinalDataProof != record.FinalDataProof ||
		!dispatch.AdmittedAt.Equal(report.AdmittedAt) {
		return nil, conflict("Managed PostgreSQL start replay differs from the consumed dispatch")
	}
	fence, _, guards, err := readPostgresRestoreEvidence[storedPostgresFenceReceipt](ctx, repository, ref, revision,
		loaded.state.Cutover.Receipts[1], postgresFenceReceiptKey(ref.WorkID), postgresFenceReceiptKind)
	if err != nil || fence.Attempt != ref {
		return nil, conflict("Managed PostgreSQL start replay lost its original fence")
	}
	var expected executionplan.PostgresRollbackFencedRuntime
	if present := fence.Request.Present; present != nil {
		expected = executionplan.PostgresRollbackFencedRuntime{
			ContainerID: present.ContainerID,
			StartedAt:   present.StartedAt,
			FinishedAt:  present.FinishedAt,
			Storage:     present.Storage,
		}
	}
	if expected != report.Fence || (fence.Request.Absence != nil) != (loaded.state.Plan.PriorAbsence != nil) ||
		(fence.Request.Present != nil) == (fence.Request.Absence != nil) {
		return nil, conflict("Managed PostgreSQL start replay differs from its original fence observation")
	}
	return append(guards, keyvalue.Condition{Key: dispatchKey, ModRevision: request.DispatchRevision}), nil
}

// ReadInterruptedManagedPostgresStart reopens a consumed Start dispatch for
// the authenticated same-host replacement. An absent dispatch returns an
// empty inspection. This method never grants a host mutation.
func (repository *Repository) ReadInterruptedManagedPostgresStart(ctx context.Context, ref AttemptRef, revision int64,
	replacement workexecution.Identity,
) (InterruptedManagedPostgresStart, error) {
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return InterruptedManagedPostgresStart{}, err
	}
	if loaded.state.Plan.PriorAbsence != nil {
		_, neverStarted, err := repository.readManagedMissingNeverStartedGuard(ctx, ref, revision, 0)
		if err != nil || neverStarted {
			return InterruptedManagedPostgresStart{}, err
		}
	}
	return repository.readInterruptedManagedPostgresStart(ctx, ref, loaded, replacement)
}

func (repository *Repository) readInterruptedManagedPostgresStart(ctx context.Context, ref AttemptRef, loaded snapshot,
	replacement workexecution.Identity,
) (InterruptedManagedPostgresStart, error) {
	var zero InterruptedManagedPostgresStart
	view, plan, cutover := loaded.view, loaded.state.Plan, loaded.state.Cutover
	attempt, checkpoint := view.Attempt.Attempt, view.Checkpoint
	effect := cutover.Pending
	if !view.ActiveAttempt || view.Work.Task.Task.Stop != nil || view.Work.Item.Item.ForwardRevoked ||
		view.Work.Item.Item.Phase != workexecution.Running || attempt.StartedAt == nil || attempt.FinishedAt != nil ||
		plan.Mode != change.Managed || !plan.Operation.ReplacesFromRecoveryPoint() || (plan.PriorRuntime == nil) == (plan.PriorAbsence == nil) ||
		checkpoint.Record == nil || checkpoint.Record.Sequence != 7 || checkpoint.Revision != loaded.stateRevision ||
		len(cutover.Receipts) != 3 || effect == nil || effect.Step != change.EnableCandidate || effect.Sequence != 4 {
		return zero, conflict(
			"Managed PostgreSQL start inspection requires the replaced attempt at its pending enable grant",
		)
	}
	executor, err := repository.readInterruptedManagedEndpointExecutor(ctx, ref, loaded, replacement)
	if err != nil {
		return zero, err
	}
	revision := view.Work.ReadRevision
	grantKey, dispatchKey := GrantKey(ref.WorkID, effect.Sequence), postgresCandidateStartKey(ref.WorkID)
	keys := []string{
		grantKey,
		dispatchKey,
		ReceiptKey(ref.WorkID, effect.Sequence),
		postgresCandidateEnabledKey(ref.WorkID),
		GrantKey(
			ref.WorkID,
			5,
		),
		ReceiptKey(ref.WorkID, 5),
		PostgresServingPublicationKey(ref.WorkID),
		managedOriginalRetirementKey(ref),
		managedMissingNeverStartedKey(ref),
	}
	keys = append(keys, managedPostgresEndpointEffectKeys(ref.WorkID)...)
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	grant, err := decode[storedGrant](grantKind, rows[0], grantKey, revision)
	if err != nil || rows[0].Version != 1 || rows[0].ModRevision != checkpoint.Revision ||
		grant != (storedGrant{Attempt: ref, Effect: *effect}) {
		return zero, conflict("Managed PostgreSQL start inspection lost its exact original enable grant")
	}
	guards := append(loaded.guards(ref), executor, keyvalue.Condition{Key: grantKey, ModRevision: checkpoint.Revision})
	for index, row := range rows[2:] {
		if row != nil {
			return zero, conflict("Managed PostgreSQL start inspection found a later deployment effect")
		}
		guards = append(guards, keyvalue.Condition{Key: keys[index+2]})
	}
	if rows[1] == nil {
		return zero, nil
	}
	dispatch, err := decode[storedPostgresCandidateStart](postgresCandidateStartKind, rows[1], dispatchKey, revision)
	if err != nil || rows[1].Version != 1 || rows[1].ModRevision <= checkpoint.Revision || dispatch.Attempt != ref ||
		dispatch.Request.GrantRevision != checkpoint.Revision || dispatch.FinalDataProof != effect.After ||
		!recordcodec.IsCanonicalUTC(dispatch.AdmittedAt) || dispatch.AdmittedAt.Before(checkpoint.Record.RecordedAt) ||
		!dispatch.AdmittedAt.Before(attempt.Deadline) {
		return zero, conflict("Managed PostgreSQL start inspection lost the original Docker dispatch admission")
	}
	guards = append(guards, keyvalue.Condition{Key: dispatchKey, ModRevision: rows[1].ModRevision})
	candidate, candidateProof, err := repository.readSealedManagedPostgresVerifiedCandidate(ctx, ref, revision, loaded)
	if err != nil || candidate.Observed != dispatch.Request.Candidate || cutover.Receipts[0].Observed != effect.Target {
		return zero, invalidManagedPostgresCandidateVerification()
	}
	final, _, finalGuards, err := readPostgresRestoreEvidence[storedPostgresFinalData](ctx, repository, ref, revision,
		cutover.Receipts[2], postgresFinalDataKey(ref.WorkID), postgresFinalDataKind)
	if err != nil || final.Attempt != ref || final.Request.Candidate != candidate.Observed ||
		final.Request.Artifact != *plan.RestoreArtifact || final.FenceProof != cutover.Receipts[1].Proof {
		return zero, conflict("Managed PostgreSQL start inspection differs from the verified final restore data")
	}
	fence, _, fenceGuards, err := readPostgresRestoreEvidence[storedPostgresFenceReceipt](
		ctx,
		repository,
		ref,
		revision,
		cutover.Receipts[1],
		postgresFenceReceiptKey(ref.WorkID),
		postgresFenceReceiptKind,
	)
	if err != nil || fence.Attempt != ref || (fence.Request.Present == nil) == (fence.Request.Absence == nil) ||
		fence.Request.ObservedAt.After(dispatch.AdmittedAt) {
		return zero, conflict("Managed PostgreSQL start inspection has no exact predecessor fence")
	}
	authority, reference, _, err := repository.loadManagedEndpointAuthority(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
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
	original, present, actions, err := repository.validateInterruptedManagedPostgresStartFence(
		ctx,
		ref,
		loaded,
		authority,
		inputs,
		fence,
		candidate.Observed,
	)
	if err != nil {
		return zero, err
	}
	claims, err := repository.readPostgresCleanupResourceClaims(ctx, view.Work)
	if err != nil {
		return zero, err
	}
	guards, err = JoinPostgresCredentialReadConditions(guards, candidateProof.Change.Conditions, finalGuards,
		fenceGuards, inputGuards, actions.Conditions, claims)
	if err != nil {
		return zero, err
	}
	guards, err = repository.readInstanceOwnerGuards(ctx, loaded, guards)
	if err != nil {
		return zero, err
	}
	keep = true
	return InterruptedManagedPostgresStart{
		Forward:          attempt,
		Plan:             plan,
		Cutover:          cutover,
		Authority:        authority,
		AuthorityInput:   reference,
		GrantRevision:    checkpoint.Revision,
		DispatchRevision: rows[1].ModRevision,
		AdmittedAt:       dispatch.AdmittedAt,
		Candidate:        candidate.Observed,
		Fence:            present,
		PriorTopology:    original,
		Inputs:           inputs,
		Conditions:       guards,
	}, nil
}

func (repository *Repository) validateInterruptedManagedPostgresStartFence(
	ctx context.Context,
	ref AttemptRef,
	loaded snapshot,
	authority change.ManagedEndpointAuthority,
	inputs InstanceInputs,
	fence storedPostgresFenceReceipt,
	candidate executionplan.DormantBackingCandidate,
) (change.ManagedPostgresTopology, PostgresFencePresent, postgresFenceActions, error) {
	var zero change.ManagedPostgresTopology
	var noPresent PostgresFencePresent
	var noActions postgresFenceActions
	revision, plan := loaded.view.Work.ReadRevision, loaded.state.Plan
	if plan.PriorAbsence != nil {
		missing, err := repository.openManagedPostgresFenceAbsence(ctx, ref, loaded, inputs)
		if err != nil || fence.Request.Present != nil || fence.DisabledRevision != 0 || fence.ShutdownRevision != 0 {
			return zero, noPresent, noActions, conflict(
				"Managed PostgreSQL start inspection requires the original missing-primary census",
			)
		}
		if err := validateManagedPostgresFenceAbsence(fence.Request.Absence, missing, candidate); err != nil {
			return zero, noPresent, noActions, err
		}
		actions, err := repository.readPostgresFenceActions(ctx, ref, revision, fence.Request.GrantRevision,
			change.FenceTarget{}, change.PostgresStorageIdentity{})
		return missing.Topology, noPresent, actions, err
	}
	original, err := executionplan.OpenManagedPostgresPredecessor(plan, authority, inputs.PriorRuntime)
	if err != nil || fence.Request.Present == nil || fence.Request.Absence != nil ||
		fence.Request.Present.Storage != original.PrimaryStorage {
		return zero, noPresent, noActions, conflict(
			"Managed PostgreSQL start inspection differs from the sealed original storage",
		)
	}
	actions, err := repository.readPostgresFenceActions(
		ctx,
		ref,
		revision,
		fence.Request.GrantRevision,
		original.Primary,
		original.PrimaryStorage,
	)
	if err != nil || actions.DisabledRevision != fence.DisabledRevision ||
		actions.ShutdownRevision != fence.ShutdownRevision {
		return zero, noPresent, noActions, conflict(
			"Managed PostgreSQL start inspection lost its predecessor fence actions",
		)
	}
	if err := validatePostgresFencePresent(fence.Request, original.Primary, candidate, actions, *loaded.view.Attempt.Attempt.StartedAt); err != nil {
		return zero, noPresent, noActions, err
	}
	return original, *fence.Request.Present, actions, nil
}
