package backingchange

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type RecordedMySQLFenceAction struct {
	Request  change.MySQLFenceActionRequest
	Revision int64
}

type InterruptedMySQLFence struct {
	Forward       workexecution.Attempt
	Replacement   workexecution.Identity
	GrantRevision int64
	GrantedAt     time.Time
	Assignment    *agentpb.BackingChangeAssignment
	Candidate     *agentpb.BackingChangeMySQLFenceCandidateDelivery
	Disabled      *RecordedMySQLFenceAction
	Shutdown      *RecordedMySQLFenceAction
	Conditions    []keyvalue.Condition
}

func (inspection *InterruptedMySQLFence) Clear() {
	if assignment := inspection.Assignment; assignment != nil {
		clear(assignment.GetRestoreArtifact())
		clear(assignment.GetRuntimeInput())
		clear(assignment.GetPriorRuntimeInput())
		clear(assignment.GetPriorAbsenceInput())
		inspection.Assignment = nil
	}
}

// ReadInterruptedMySQLFence permits only observation of a positively reviewed
// missing primary or a predecessor whose one-time shutdown was already admitted.
// Neither the original action nor the candidate can be dispatched again.
func (repository *Repository) ReadInterruptedMySQLFence(ctx context.Context, ref AttemptRef, revision int64,
	replacement workexecution.Identity, at time.Time,
) (InterruptedMySQLFence, error) {
	var zero InterruptedMySQLFence
	loaded, err := repository.load(ctx, ref, revision)
	if err != nil {
		return zero, err
	}
	view, plan, cutover := loaded.view, loaded.state.Plan, loaded.state.Cutover
	pending := cutover.Pending
	if plan.Mode != change.Direct || plan.Operation != change.RestoreInstance || len(cutover.Receipts) != 1 ||
		pending == nil || pending.Step != change.FenceOriginal || pending.Sequence != 2 {
		return zero, nil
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
	runtime, prior, err := inputs.validate(plan, ref.Executor.HostID)
	if err != nil {
		return zero, err
	}
	if runtime.GetMysqlRestoreTool() == nil {
		return zero, nil
	}
	attempt, checkpoint := view.Attempt.Attempt, view.Checkpoint
	if view.CurrentExecutor || !view.ActiveAttempt || view.Work.Item.Item.Phase != workexecution.Running ||
		view.Work.Task.Task.Stop != nil ||
		view.Work.Item.Item.ForwardRevoked ||
		attempt.StartedAt == nil ||
		attempt.FinishedAt != nil ||
		checkpoint.Record == nil ||
		checkpoint.Record.Sequence != 3 ||
		checkpoint.Revision != loaded.stateRevision ||
		checkpoint.Record.RecordedAt.Before(*attempt.StartedAt) ||
		at.Before(checkpoint.Record.RecordedAt) ||
		!checkpoint.Record.RecordedAt.Before(attempt.Deadline) ||
		replacement.Validate() != nil ||
		replacement.Executor != workexecution.Agent ||
		replacement.HostID != ref.Executor.HostID ||
		replacement.Generation <= ref.Executor.Generation {
		return zero, invalidInterruptedMySQLFence()
	}
	executor, err := repository.readInterruptedMySQLServingExecutor(ctx, revision, view.ExecutorRevision, replacement)
	if err != nil {
		return zero, err
	}
	grant, err := repository.readInterruptedMySQLFenceGrantGuards(ctx, ref, loaded)
	if err != nil {
		return zero, err
	}
	// A present predecessor needs a positive prior shutdown admission. Missing
	// admission is not evidence that Docker did or did not stop anything.
	actions, err := repository.readInterruptedMySQLFenceActions(ctx, ref, revision, checkpoint.Revision, prior)
	if err != nil || len(actions.conditions) == 0 {
		return zero, err
	}
	dormant, candidateGuards, err := repository.readMySQLFenceCandidate(
		ctx,
		ref,
		revision,
		loaded,
		inputGuard,
		runtime,
		prior,
		at,
	)
	if err != nil {
		return zero, err
	}
	if actions.shutdownRevision != 0 && mySQLFenceStorageOverlaps(actions.shutdown.Storage, dormant) {
		return zero, invalidInterruptedMySQLFence()
	}
	authority := MySQLFenceCandidateAuthority{Attempt: attempt, Plan: plan, Inputs: inputs, Fence: *pending,
		FenceRevision: checkpoint.Revision, FenceGranted: checkpoint.Record.RecordedAt, Verified: cutover.Receipts[0], Dormant: dormant,
		Conditions: candidateGuards}
	if err := repository.readMySQLFenceHistoricalCandidate(ctx, ref, revision, &authority); err != nil {
		return zero, err
	}
	access, err := repository.readInterruptedMySQLFenceAccess(ctx, ref, revision, &authority)
	if err != nil {
		return zero, err
	}
	claims, err := repository.readPostgresCleanupResourceClaims(ctx, view.Work)
	if err != nil {
		return zero, err
	}
	guards, err := JoinPostgresCredentialReadConditions(loaded.guards(ref), []keyvalue.Condition{executor, access},
		grant, actions.conditions, authority.Conditions, claims)
	if err != nil {
		return zero, err
	}
	guards, err = repository.readInstanceOwnerGuards(ctx, loaded, guards)
	if err != nil {
		return zero, err
	}
	assignment, candidate, err := encodeInterruptedMySQLFenceAssignment(loaded, authority)
	if err != nil {
		return zero, err
	}
	inspection := InterruptedMySQLFence{Forward: attempt, Replacement: replacement, GrantRevision: checkpoint.Revision,
		GrantedAt: checkpoint.Record.RecordedAt, Assignment: assignment, Candidate: candidate, Conditions: guards}
	if actions.shutdownRevision != 0 {
		inspection.Shutdown = &RecordedMySQLFenceAction{Request: actions.shutdown, Revision: actions.shutdownRevision}
	}
	if actions.disabledRevision != 0 {
		disabled := actions.shutdown
		disabled.Action, disabled.RestartDisabled, disabled.EngineLogPrefix = change.MySQLFenceDisableRestart, false, change.MySQLFenceLogPrefix{}
		inspection.Disabled = &RecordedMySQLFenceAction{Request: disabled, Revision: actions.disabledRevision}
	}
	keep = true
	return inspection, nil
}

func (repository *Repository) readInterruptedMySQLFenceGrantGuards(ctx context.Context, ref AttemptRef, loaded snapshot,
) ([]keyvalue.Condition, error) {
	workID, revision := ref.WorkID, loaded.view.Work.ReadRevision
	grantKey := GrantKey(workID, 2)
	keys := []string{grantKey, ReceiptKey(workID, 2), mysqlFenceReceiptKey(workID),
		GrantKey(workID, 3), ReceiptKey(workID, 3), mysqlFinalDataKey(workID),
		GrantKey(workID, 4), ReceiptKey(workID, 4), mysqlCandidateStartKey(workID), mysqlCandidateEnabledKey(workID),
		GrantKey(workID, 5), ReceiptKey(workID, 5), mysqlDirectEndpointKey(workID),
		GrantKey(workID, 6), ReceiptKey(workID, 6), mysqlVerifyServingKey(workID), mysqlServingAccessKey(workID),
		mysqlServingPublicationKey(workID), PostgresServingPublicationKey(workID)}
	rows, err := repository.readExact(ctx, revision, keys...)
	if err != nil {
		return nil, err
	}
	defer keyvalue.ClearValues(rows)
	pending := loaded.state.Cutover.Pending
	grant, err := decode[storedGrant](grantKind, rows[0], grantKey, revision)
	if err != nil || pending == nil || rows[0].Version != 1 || rows[0].ModRevision != loaded.stateRevision ||
		grant != (storedGrant{Attempt: ref, Effect: *pending}) {
		return nil, invalidInterruptedMySQLFence()
	}
	guards := []keyvalue.Condition{{Key: grantKey, ModRevision: loaded.stateRevision}}
	for index, row := range rows[1:] {
		if row != nil {
			return nil, invalidInterruptedMySQLFence()
		}
		guards = append(guards, keyvalue.Condition{Key: keys[index+1]})
	}
	return guards, nil
}

func (repository *Repository) readInterruptedMySQLFenceActions(
	ctx context.Context,
	ref AttemptRef,
	revision, grantRevision int64,
	prior executionplan.BackingInstancePriorProof,
) (mysqlFenceActionSet, error) {
	var zero mysqlFenceActionSet
	if prior.Runtime == nil && prior.Absence != nil && prior.Absence.ConsumerDockerID != "" {
		return repository.readMySQLFenceActions(
			ctx,
			ref,
			revision,
			grantRevision,
			change.FenceTarget{},
			change.MySQLFenceStorage{},
		)
	}
	if prior.Runtime == nil || prior.Absence != nil || prior.Runtime.Target.Engine != change.MySQL ||
		prior.Runtime.ServingRevision >= grantRevision {
		return zero, invalidInterruptedMySQLFence()
	}
	key := mysqlFenceActionKey(ref.WorkID, change.MySQLFenceRequestShutdown)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return zero, err
	}
	defer keyvalue.ClearValues(rows)
	if rows[0] == nil {
		return zero, nil
	}
	saved, err := decode[storedMySQLFenceAction](mysqlFenceActionKind, rows[0], key, revision)
	if err != nil {
		return zero, err
	}
	actions, err := repository.readMySQLFenceActions(
		ctx,
		ref,
		revision,
		grantRevision,
		prior.Runtime.Target,
		saved.Request.Storage,
	)
	if err != nil {
		return zero, err
	}
	if actions.shutdownRevision != rows[0].ModRevision || actions.shutdown != saved.Request {
		return zero, invalidInterruptedMySQLFence()
	}
	return actions, nil
}

func (repository *Repository) readInterruptedMySQLFenceAccess(ctx context.Context, ref AttemptRef, revision int64,
	candidate *MySQLFenceCandidateAuthority,
) (keyvalue.Condition, error) {
	key := mysqlInstanceAccessProofKey(ref.WorkID)
	rows, err := repository.readExact(ctx, revision, key)
	if err != nil {
		return keyvalue.Condition{}, err
	}
	defer keyvalue.ClearValues(rows)
	row := rows[0]
	if len(candidate.Inputs.Access) == 0 && row == nil {
		return keyvalue.Condition{Key: key}, nil
	}
	if len(candidate.Inputs.Access) == 0 || row == nil {
		return keyvalue.Condition{}, invalidInterruptedMySQLFence()
	}
	saved, err := decode[storedMySQLInstanceAccessProof](mysqlInstanceAccessProofKind, row, key, revision)
	if err != nil {
		return keyvalue.Condition{}, err
	}
	return openInterruptedMySQLStartAccess(candidate, ref, revision, key, row, saved.Basis.ProcessGeneration)
}

func encodeInterruptedMySQLFenceAssignment(loaded snapshot, authority MySQLFenceCandidateAuthority,
) (*agentpb.BackingChangeAssignment, *agentpb.BackingChangeMySQLFenceCandidateDelivery, error) {
	attempt, inputs := authority.Attempt, authority.Inputs
	plan, planRef, err := executionplan.CaptureBackingChangePlan(loaded.state.Plan)
	if err != nil || planRef != attempt.Input {
		return nil, nil, invalidInterruptedMySQLFence()
	}
	progress, err := executionplan.CaptureBackingChangeProgress(
		loaded.state.Plan,
		loaded.state.Cutover,
		authority.FenceRevision,
	)
	if err != nil {
		return nil, nil, err
	}
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return nil, nil, err
	}
	assignment := &agentpb.BackingChangeAssignment{Attempt: identity, Plan: plan, CutoverProgress: progress,
		PendingGrantRevision: authority.FenceRevision, RestoreArtifact: inputs.Artifact, RuntimeInput: inputs.Runtime,
		PriorRuntimeInput: inputs.PriorRuntime, PriorAbsenceInput: inputs.PriorAbsence}
	bound, err := executionplan.OpenBackingChangeAssignment(assignment, attempt.Executor)
	if err != nil {
		return nil, nil, err
	}
	intent, err := executionplan.EncodeMySQLFenceCandidateRequest(attempt, authority.Fence, authority.FenceRevision)
	if err != nil {
		return nil, nil, err
	}
	candidate, err := executionplan.EncodeMySQLFenceCandidateDelivery(
		intent,
		attempt,
		authority.Fence,
		authority.FenceRevision,
		executionplan.MySQLFenceCandidateEvidence{
			GrantedAt:         authority.FenceGranted,
			Verified:          authority.Verified,
			Dormant:           authority.Dormant,
			Launch:            authority.Launch,
			Loader:            authority.Loader,
			Shutdown:          authority.Shutdown,
			Stopped:           authority.Stopped,
			Transfer:          authority.Transfer,
			Adopted:           authority.Adopted,
			CertificateSHA256: authority.CertificateSHA256,
			ReviewedConsumers: authority.ReviewedConsumers,
		},
	)
	if err != nil {
		return nil, nil, err
	}
	if _, err := executionplan.OpenMySQLFenceCandidateDelivery(candidate, bound, attempt, authority.Fence, authority.FenceRevision,
		authority.FenceGranted); err != nil {
		return nil, nil, err
	}
	return assignment, candidate, nil
}

func invalidInterruptedMySQLFence() error {
	return conflict(
		"interrupted MySQL fence requires its exact retained candidate, original shutdown admission or reviewed absence, and current replacement Agent",
	)
}
