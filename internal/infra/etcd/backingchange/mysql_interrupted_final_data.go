package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type InterruptedMySQLFinalData struct {
	Forward       workexecution.Attempt
	Replacement   workexecution.Identity
	GrantRevision int64
	GrantAt       time.Time
	FenceRevision int64
	Assignment    *agentpb.BackingChangeAssignment
	FinalData     *agentpb.BackingChangeMySQLFinalDataDelivery
	Authority     MySQLFinalDataAuthority
	Conditions    []keyvalue.Condition
}

func (inspection *InterruptedMySQLFinalData) Clear() {
	if assignment := inspection.Assignment; assignment != nil {
		clear(assignment.GetRestoreArtifact())
		clear(assignment.GetRuntimeInput())
		clear(assignment.GetPriorRuntimeInput())
		clear(assignment.GetPriorAbsenceInput())
		inspection.Assignment = nil
	}
	inspection.FinalData = nil
	clearInterruptedPostgresServingInputs(inspection.Authority.Candidate.Inputs)
	inspection.Authority = MySQLFinalDataAuthority{}
}

type interruptedMySQLFinalDataBasis struct {
	loaded        snapshot
	fence         MySQLFinalDataAuthority
	fenceRevision int64
	conditions    []keyvalue.Condition
}

// PrepareInterruptedMySQLFinalDataGrant grants read-only verification of the
// sealed candidate after fencing or reopens the existing verification grant.
func (repository *Repository) PrepareInterruptedMySQLFinalDataGrant(ctx context.Context, ref AttemptRef, revision int64,
	replacement workexecution.Identity, at time.Time,
) (PreparedInstanceGrant, error) {
	basis, err := repository.readInterruptedMySQLFinalDataBasis(ctx, ref, revision, replacement, at)
	if err != nil || basis.fenceRevision == 0 {
		return PreparedInstanceGrant{}, err
	}
	defer clearInterruptedPostgresServingInputs(basis.fence.Candidate.Inputs)
	prepared, err := prepareInterruptedMySQLFinalDataGrant(ref, basis, at)
	return PreparedInstanceGrant{PreparedGrant: prepared}, err
}

func prepareInterruptedMySQLFinalDataGrant(
	ref AttemptRef,
	basis interruptedMySQLFinalDataBasis,
	at time.Time,
) (PreparedGrant, error) {
	loaded := basis.loaded
	cutover := loaded.state.Cutover
	if cutover.Pending != nil {
		return PreparedGrant{Effect: *cutover.Pending, ReplayRevision: loaded.stateRevision,
			Change: workqueue.Change{Conditions: basis.conditions}}, nil
	}
	next, err := cutover.Begin(loaded.state.Plan)
	if err != nil || next.Pending == nil || !validInterruptedMySQLFinalDataEffect(*next.Pending, cutover) {
		return PreparedGrant{}, invalidInterruptedMySQLFinalData()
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
		5,
		at,
		basis.conditions,
	)
	if err != nil {
		return PreparedGrant{}, err
	}
	return PreparedGrant{Effect: effect, Change: prepared}, nil
}

// ReadInterruptedMySQLFinalData reconstructs the original assignment and its
// committed fence evidence under the current replacement and ownership guards.
func (repository *Repository) ReadInterruptedMySQLFinalData(ctx context.Context, ref AttemptRef, revision int64,
	replacement workexecution.Identity, at time.Time,
) (_ InterruptedMySQLFinalData, resultErr error) {
	basis, err := repository.readInterruptedMySQLFinalDataBasis(ctx, ref, revision, replacement, at)
	if err != nil || basis.fenceRevision == 0 {
		return InterruptedMySQLFinalData{}, err
	}
	loaded, inputs := basis.loaded, basis.fence.Candidate.Inputs
	pending := loaded.state.Cutover.Pending
	defer func() {
		if resultErr != nil || pending == nil {
			clearInterruptedPostgresServingInputs(inputs)
		}
	}()
	if pending == nil {
		return InterruptedMySQLFinalData{}, nil
	}
	attempt := loaded.view.Attempt.Attempt
	plan, planRef, err := executionplan.CaptureBackingChangePlan(loaded.state.Plan)
	if err != nil || planRef != attempt.Input {
		return InterruptedMySQLFinalData{}, invalidInterruptedMySQLFinalData()
	}
	progress, err := executionplan.CaptureBackingChangeProgress(
		loaded.state.Plan,
		loaded.state.Cutover,
		loaded.stateRevision,
	)
	if err != nil {
		return InterruptedMySQLFinalData{}, err
	}
	scope, err := executionplan.EncodeMySQLFinalDataScope(attempt, *pending, loaded.stateRevision)
	if err != nil {
		return InterruptedMySQLFinalData{}, err
	}
	assignment := &agentpb.BackingChangeAssignment{Attempt: scope.GetAttempt(), Plan: plan, CutoverProgress: progress,
		PendingGrantRevision: loaded.stateRevision, RestoreArtifact: inputs.Artifact, RuntimeInput: inputs.Runtime,
		PriorRuntimeInput: inputs.PriorRuntime, PriorAbsenceInput: inputs.PriorAbsence}
	if _, err := executionplan.OpenBackingChangeAssignment(assignment, ref.Executor); err != nil {
		return InterruptedMySQLFinalData{}, err
	}
	delivery, err := basis.fence.FinalDataDelivery(scope)
	if err != nil {
		return InterruptedMySQLFinalData{}, err
	}
	basis.fence.Grant = PreparedInstanceGrant{PreparedGrant: PreparedGrant{
		Effect: *pending, ReplayRevision: loaded.stateRevision, Change: workqueue.Change{Conditions: basis.conditions},
	}}
	return InterruptedMySQLFinalData{Forward: attempt, Replacement: replacement, GrantRevision: loaded.stateRevision,
		GrantAt: loaded.view.Checkpoint.Record.RecordedAt, FenceRevision: basis.fenceRevision, Assignment: assignment,
		FinalData: delivery, Authority: basis.fence, Conditions: basis.conditions}, nil
}

func (repository *Repository) readInterruptedMySQLFinalDataBasis(ctx context.Context, ref AttemptRef, revision int64,
	replacement workexecution.Identity, at time.Time,
) (_ interruptedMySQLFinalDataBasis, resultErr error) {
	var zero interruptedMySQLFinalDataBasis
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	view, plan, cutover := loaded.view, loaded.state.Plan, loaded.state.Cutover
	if plan.Mode != change.Direct || plan.Operation != change.RestoreInstance || len(cutover.Receipts) != 2 ||
		cutover.Pending != nil && (cutover.Pending.Step != change.VerifyFinalData || cutover.Pending.Sequence != 3) {
		return zero, nil
	}
	identified, _, err := repository.readInstanceInputs(ctx, ref, revision, loaded)
	if err != nil {
		return zero, err
	}
	runtime, _, err := identified.validate(plan, ref.Executor.HostID)
	clearInterruptedPostgresServingInputs(identified)
	if err != nil {
		return zero, err
	}
	if runtime.GetMysqlRestoreTool() == nil {
		return zero, nil
	}
	attempt, checkpoint := view.Attempt.Attempt, view.Checkpoint
	expectedCheckpoint := uint64(4)
	if cutover.Pending != nil {
		expectedCheckpoint = 5
	}
	if view.CurrentExecutor || !view.ActiveAttempt || view.Work.Item.Item.Phase != workexecution.Running ||
		view.Work.Task.Task.Stop != nil ||
		view.Work.Item.Item.ForwardRevoked ||
		attempt.StartedAt == nil ||
		attempt.FinishedAt != nil ||
		checkpoint.Record == nil ||
		checkpoint.Record.Sequence != expectedCheckpoint ||
		checkpoint.Revision != loaded.stateRevision ||
		checkpoint.Record.RecordedAt.Before(*attempt.StartedAt) ||
		at.Before(checkpoint.Record.RecordedAt) ||
		replacement.Validate() != nil ||
		replacement.Executor != workexecution.Agent ||
		replacement.HostID != ref.Executor.HostID ||
		replacement.Generation <= ref.Executor.Generation {
		return zero, invalidInterruptedMySQLFinalData()
	}
	executor, err := repository.readInterruptedMySQLServingExecutor(ctx, revision, view.ExecutorRevision, replacement)
	if err != nil {
		return zero, err
	}
	fence, fenceRevision, err := repository.readMySQLCommittedFenceBasis(
		ctx,
		ref,
		revision,
		loaded,
		checkpoint.Record.RecordedAt,
	)
	if err != nil {
		return zero, err
	}
	defer func() {
		if resultErr != nil {
			clearInterruptedPostgresServingInputs(fence.Candidate.Inputs)
		}
	}()
	access, err := repository.readInterruptedMySQLFenceAccess(ctx, ref, revision, &fence.Candidate)
	if err != nil {
		return zero, err
	}
	actions, err := repository.readInterruptedMySQLStartFenceActions(ctx, ref, loaded, fence, fenceRevision)
	if err != nil {
		return zero, err
	}
	grant, err := repository.readInterruptedMySQLFinalDataGrantGuards(ctx, ref, loaded, fenceRevision)
	if err != nil {
		return zero, err
	}
	claims, err := repository.readPostgresCleanupResourceClaims(ctx, view.Work)
	if err != nil {
		return zero, err
	}
	guards, err := JoinPostgresCredentialReadConditions(loaded.guards(ref), []keyvalue.Condition{executor, access},
		grant, fence.Candidate.Conditions, actions, claims)
	if err != nil {
		return zero, err
	}
	guards, err = repository.readInstanceOwnerGuards(ctx, loaded, guards)
	if err != nil {
		return zero, err
	}
	return interruptedMySQLFinalDataBasis{
		loaded:        loaded,
		fence:         fence,
		fenceRevision: fenceRevision,
		conditions:    guards,
	}, nil
}

func (repository *Repository) readInterruptedMySQLFinalDataGrantGuards(ctx context.Context, ref AttemptRef,
	loaded snapshot, fenceRevision int64,
) ([]keyvalue.Condition, error) {
	workID, revision := ref.WorkID, loaded.view.Work.ReadRevision
	cutover := loaded.state.Cutover
	grantKey := GrantKey(workID, 3)
	keys := []string{grantKey, ReceiptKey(workID, 3), mysqlFinalDataKey(workID),
		GrantKey(workID, 4), ReceiptKey(workID, 4), mysqlCandidateStartKey(workID), mysqlCandidateEnabledKey(workID),
		GrantKey(workID, 5), ReceiptKey(workID, 5), mysqlDirectEndpointKey(workID),
		GrantKey(workID, 6), ReceiptKey(workID, 6), mysqlVerifyServingKey(workID), mysqlServingAccessKey(workID),
		mysqlServingPublicationKey(workID), PostgresServingPublicationKey(workID)}
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearValues(rows)
	var guards []keyvalue.Condition
	pending := cutover.Pending
	if pending == nil {
		if fenceRevision != loaded.stateRevision || rows[0] != nil {
			return nil, invalidInterruptedMySQLFinalData()
		}
	} else {
		grant, err := decode[storedGrant](grantKind, rows[0], grantKey, revision)
		if err != nil || rows[0].Version != 1 || rows[0].ModRevision != loaded.stateRevision ||
			fenceRevision >= rows[0].ModRevision || grant != (storedGrant{Attempt: ref, Effect: *pending}) ||
			!validInterruptedMySQLFinalDataEffect(*pending, cutover) {
			return nil, invalidInterruptedMySQLFinalData()
		}
		guards = append(guards, keyvalue.Condition{Key: grantKey, ModRevision: loaded.stateRevision})
	}
	for index, row := range rows[1:] {
		if row != nil {
			return nil, invalidInterruptedMySQLFinalData()
		}
		guards = append(guards, keyvalue.Condition{Key: keys[index+1]})
	}
	return guards, nil
}

func validInterruptedMySQLFinalDataEffect(effect change.Effect, cutover change.Cutover) bool {
	candidate, fence := cutover.Receipts[0], cutover.Receipts[1]
	return effect.Step == change.VerifyFinalData && effect.Sequence == 3 && effect.After == fence.Proof &&
		effect.Plan == fence.Effect.Plan && effect.Target == candidate.Observed && effect.EndpointEpoch == 0 &&
		effect.CandidateInput == (workexecution.Input{}) && effect.FinalCommit == (workexecution.Input{})
}

func invalidInterruptedMySQLFinalData() error {
	return conflict(
		"interrupted MySQL final data requires the exact recorded fence, dormant candidate, and current replacement Agent",
	)
}
