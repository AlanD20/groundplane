package workdispatch

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

type BackingChangeDeliveryOwner interface {
	LoadWorkAssignment(context.Context, workqueue.ResumeView) (*agentpb.BackingChangeAssignment, error)
	LoadManagedPostgresAdoptionAssignment(
		context.Context,
		workqueue.ResumeView,
	) (*agentpb.ManagedPostgresAdoptionAssignment, error)
	ReconcileManagedPostgresAdoption(context.Context, workqueue.ResumeView, agentregistration.WorkAuthorization) error
	ReconcileInterrupted(context.Context, workqueue.ResumeView, agentregistration.WorkAuthorization) error
	PrepareInterruptedPostgresBridgeRetirementDelivery(
		context.Context,
		workqueue.ResumeView,
		agentregistration.WorkAuthorization,
	) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error)
	PrepareInterruptedCandidateDelivery(
		context.Context,
		workqueue.ResumeView,
		agentregistration.WorkAuthorization,
		bool,
	) (*agentpb.BackingChangePostgresInterruptedCandidateCleanupDelivery, error)
	PrepareInterruptedLogicalCandidateDelivery(
		context.Context,
		workqueue.ResumeView,
		agentregistration.WorkAuthorization,
		bool,
	) (*agentpb.ControllerMessage, bool, error)
	PrepareInterruptedStoppedDelivery(
		context.Context,
		workqueue.ResumeView,
		agentregistration.WorkAuthorization,
		bool,
		bool,
	) (*agentpb.BackingChangePostgresInterruptedStoppedCleanupDelivery, error)
	PrepareInterruptedOriginalRecoveryDelivery(
		context.Context,
		workqueue.ResumeView,
		agentregistration.WorkAuthorization,
	) (*agentpb.BackingChangePostgresOriginalRecoveryDelivery, error)
	PrepareInterruptedDormantDelivery(
		context.Context,
		workqueue.ResumeView,
		agentregistration.WorkAuthorization,
		bool,
	) (*agentpb.BackingChangePostgresInterruptedAdoptedCleanupDelivery, error)
	PrepareInterruptedServingDelivery(
		context.Context,
		workqueue.ResumeView,
		agentregistration.WorkAuthorization,
		bool,
		bool,
	) (*agentpb.BackingChangePostgresInterruptedServingDelivery, error)
	PrepareInterruptedMySQLServingDelivery(
		context.Context,
		workqueue.ResumeView,
		agentregistration.WorkAuthorization,
	) (*agentpb.BackingChangeMySQLServingReadbackDelivery, error)
	PrepareInterruptedMySQLFenceDelivery(
		context.Context,
		workqueue.ResumeView,
		agentregistration.WorkAuthorization,
	) (*agentpb.BackingChangeMySQLFenceReadbackDelivery, error)
	PrepareInterruptedMySQLStartDelivery(
		context.Context,
		workqueue.ResumeView,
		agentregistration.WorkAuthorization,
	) (*agentpb.BackingChangeMySQLStartReadbackDelivery, error)
	PrepareInterruptedMySQLEndpointDelivery(
		context.Context,
		workqueue.ResumeView,
		agentregistration.WorkAuthorization,
	) (*agentpb.BackingChangeMySQLEndpointReadbackDelivery, error)
	PrepareInterruptedMySQLVerifyServingDelivery(
		context.Context,
		workqueue.ResumeView,
		agentregistration.WorkAuthorization,
	) (*agentpb.BackingChangeMySQLVerifyServingReadbackDelivery, error)
	PrepareInterruptedManagedEndpointDelivery(
		context.Context,
		workqueue.ResumeView,
		agentregistration.WorkAuthorization,
	) (*agentpb.BackingChangeManagedEndpointInterruptedDelivery, error)
	PrepareInterruptedManagedPostgresStartDelivery(
		context.Context,
		workqueue.ResumeView,
		agentregistration.WorkAuthorization,
	) (*agentpb.BackingChangeManagedPostgresStartInterruptedDelivery, error)
	PrepareInterruptedManagedPostgresFenceDelivery(
		context.Context,
		workqueue.ResumeView,
		agentregistration.WorkAuthorization,
	) (*agentpb.BackingChangeManagedPostgresFenceInterruptedDelivery, error)
	PrepareManagedPostgresOriginalRecoveryDelivery(
		context.Context,
		workqueue.ResumeView,
		agentregistration.WorkAuthorization,
	) (*agentpb.BackingChangeManagedPostgresOriginalDelivery, error)
	PrepareInterruptedManagedPostgresRestartDelivery(
		context.Context,
		workqueue.ResumeView,
		agentregistration.WorkAuthorization,
	) (*agentpb.BackingChangeManagedPostgresRestartDelivery, error)
	PrepareInterruptedManagedPostgresRollbackServingDelivery(
		context.Context,
		workqueue.ResumeView,
		agentregistration.WorkAuthorization,
	) (*agentpb.BackingChangeManagedPostgresRollbackServingRecoveryDelivery, error)
	PrepareInterruptedManagedPostgresRollbackPolicyTakeover(
		context.Context,
		workqueue.ResumeView,
		agentregistration.WorkAuthorization,
	) (*agentpb.BackingChangeManagedPostgresRollbackPolicyTakeoverDelivery, error)
	PrepareInterruptedManagedPostgresRollbackSwitchDelivery(
		context.Context,
		workqueue.ResumeView,
		agentregistration.WorkAuthorization,
	) (*agentpb.BackingChangeManagedPostgresRollbackSwitchRecoveryDelivery, error)
	PrepareInterruptedManagedPostgresRollbackSwitchTakeover(
		context.Context,
		workqueue.ResumeView,
		agentregistration.WorkAuthorization,
	) (*agentpb.BackingChangeManagedPostgresRollbackSwitchTakeoverDelivery, error)
	PrepareInterruptedManagedPostgresRollbackStartedDelivery(
		context.Context,
		workqueue.ResumeView,
		agentregistration.WorkAuthorization,
	) (*agentpb.BackingChangeManagedPostgresRollbackStartedRecoveryDelivery, error)
	PrepareInterruptedManagedPostgresRollbackStartTakeover(
		context.Context,
		workqueue.ResumeView,
		agentregistration.WorkAuthorization,
	) (*agentpb.BackingChangeManagedPostgresRollbackStartTakeoverDelivery, error)
	PrepareInterruptedManagedPostgresRollbackOriginalDelivery(
		context.Context,
		workqueue.ResumeView,
		agentregistration.WorkAuthorization,
	) (*agentpb.BackingChangeManagedPostgresRollbackOriginalRecoveryDelivery, error)
	PrepareInterruptedManagedPostgresRollbackFencedDelivery(
		context.Context,
		workqueue.ResumeView,
		agentregistration.WorkAuthorization,
	) (*agentpb.BackingChangeManagedPostgresRollbackFencedRecoveryDelivery, error)
	PrepareInterruptedManagedPostgresRollbackShutdownTakeover(
		context.Context,
		workqueue.ResumeView,
		agentregistration.WorkAuthorization,
	) (*agentpb.BackingChangeManagedPostgresRollbackShutdownTakeoverDelivery, error)
}

func (delivery *AgentDeliveries) ConfigureBackingChange(owner BackingChangeDeliveryOwner) error {
	if delivery == nil || owner == nil || delivery.backingChange != nil {
		return errs.New(errs.KindInternal, "Backing Service change delivery is missing or already configured")
	}
	delivery.backingChange = owner
	return nil
}

// LoadBackingChangeAssignment reconstructs non-secret inputs from the exact
// native read revision for both initial delivery and saved-attempt replay.
func LoadBackingChangeAssignment(ctx context.Context, repository *backingchange.Repository,
	view workqueue.ResumeView,
) (*agentpb.BackingChangeAssignment, error) {
	if repository == nil {
		return nil, errs.New(errs.KindInternal, "Backing Service change delivery requires its repository")
	}
	item, attempt := view.Work.Item.Item, view.Attempt.Attempt
	if !view.CurrentExecutor || !view.ActiveAttempt || item.Operation != workexecution.BackingChange ||
		attempt.Direction != workexecution.Forward || workexecution.ValidateDelivery(item, attempt) != nil {
		return nil, errs.New(errs.KindStateConflict, "Backing Service change has no active delivery authority")
	}
	if isManagedPostgresAdoptionWork(view) {
		return nil, invalidManagedPostgresAdoptionDelivery()
	}
	ref := backingchange.AttemptRef{
		TaskID: attempt.TaskID, WorkID: attempt.WorkItemID, AttemptID: attempt.ID, Executor: attempt.Executor,
	}
	revision := view.Work.ReadRevision
	if view.Work.Task.Task.Action == workexecution.ActionUpdate {
		snapshot, err := repository.ReadPostgresReplicationAssignment(ctx, ref, revision, time.Now().UTC())
		if err != nil {
			return nil, err
		}
		defer snapshot.Clear()
		assignment, err := executionplan.EncodePostgresRuntimeChangeAssignment(
			snapshot.Attempt,
			executionplan.PostgresRuntimeChangeAssignment{
				Plan: snapshot.Plan, RuntimeInput: snapshot.RuntimeInput, Cutover: snapshot.Cutover,
				ManagedEndpoint: snapshot.ManagedEndpoint, ManagedEndpointInput: snapshot.ManagedInput,
				Review: executionplan.PostgresRuntimeChangeReview{Source: snapshot.Slot.Source, Bridge: snapshot.Bridge,
					SlotNonce: snapshot.Slot.AllocationNonce, MaximumRetainedWALBytes: snapshot.Slot.MaximumRetainedWALBytes,
					SeedTools: snapshot.Slot.SeedTools},
			},
		)
		if err != nil {
			return nil, err
		}
		if err := repository.ConfirmGrantReplay(ctx, snapshot.Conditions); err != nil {
			return nil, err
		}
		return assignment, nil
	}
	if view.Work.Task.Task.Action == workexecution.ActionRollback {
		mode, err := repository.ReadPostgresRollbackMode(ctx, ref, revision)
		if err != nil {
			return nil, err
		}
		if mode == change.Managed {
			snapshot, err := repository.ReadManagedPostgresRollbackAssignment(ctx, ref, revision)
			if err != nil {
				return nil, err
			}
			return executionplan.EncodeManagedPostgresRollbackAssignment(attempt, snapshot)
		}
		return loadPostgresRollbackAssignment(ctx, repository, ref, revision)
	}
	snapshot, err := repository.Read(ctx, ref, revision)
	if err != nil {
		return nil, err
	}
	plan, input, err := executionplan.CaptureBackingChangePlan(snapshot.Plan)
	if err != nil {
		return nil, err
	}
	if input != attempt.Input {
		return nil, errs.New(errs.KindStateConflict, "Backing Service change plan differs from its saved attempt")
	}
	pendingGrantRevision := int64(0)
	if snapshot.Cutover.Pending != nil {
		pendingGrantRevision = snapshot.Revision
	}
	progress, err := executionplan.CaptureBackingChangeProgress(snapshot.Plan, snapshot.Cutover, pendingGrantRevision)
	if err != nil {
		return nil, err
	}
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return nil, err
	}
	assignment := &agentpb.BackingChangeAssignment{
		Attempt: identity, Plan: plan,
		CutoverProgress: progress, PendingGrantRevision: pendingGrantRevision,
	}
	if snapshot.Plan.Mode == change.Managed {
		inputs, _, err := repository.ReadManagedPostgresInstanceInputs(ctx, ref, revision)
		if err != nil {
			return nil, err
		}
		authority, reference, err := repository.ReadManagedEndpointAssignment(ctx, ref, revision)
		if err != nil {
			return nil, err
		}
		raw, wire, err := executionplan.CaptureManagedEndpointAuthority(snapshot.Plan, authority)
		if err != nil {
			return nil, err
		}
		if opened, err := authority.Reference(snapshot.Plan); err != nil || opened != reference {
			return nil, errs.New(
				errs.KindStateConflict,
				"Managed endpoint delivery differs from its reviewed authority",
			)
		}
		assignment.ManagedEndpointAuthority, assignment.ManagedEndpointInput = raw, wire
		assignment.RestoreArtifact, assignment.RuntimeInput = inputs.Artifact, inputs.Runtime
		assignment.PriorRuntimeInput, assignment.PriorAbsenceInput = inputs.PriorRuntime, inputs.PriorAbsence
		if len(snapshot.Cutover.Receipts) != 0 {
			candidate, err := repository.ReadVerifiedManagedPostgresAssignmentCandidate(ctx, ref, revision)
			if err != nil {
				return nil, err
			}
			assignment.VerifiedPostgresCandidate = executionplan.EncodeDormantBackingCandidate(candidate)
		}
		if _, accepted := executionplan.StartedPostgresAssignmentReceipt(snapshot.Plan, snapshot.Cutover); accepted {
			started, dispatchRevision, err := repository.ReadStartedPostgresAssignmentCandidate(ctx, ref, revision)
			if err != nil {
				return nil, err
			}
			assignment.StartedPostgresCandidate = executionplan.EncodeStartedBackingPostgresCandidate(started)
			assignment.StartedPostgresDispatchRevision = dispatchRevision
		}
		return assignment, nil
	}
	inputs, verified, err := repository.ReadInstanceAssignmentInputs(ctx, ref, revision)
	if err != nil {
		return nil, err
	}
	assignment.RestoreArtifact, assignment.RuntimeInput = inputs.Artifact, inputs.Runtime
	assignment.PriorRuntimeInput, assignment.PriorAbsenceInput = inputs.PriorRuntime, inputs.PriorAbsence
	if len(snapshot.Cutover.Receipts) >= 3 && verified == nil {
		runtime, err := executionplan.OpenBackingInstanceRuntime(inputs.Runtime, snapshot.Plan)
		if err != nil {
			return nil, err
		}
		if runtime.GetMysqlRestoreTool() != nil {
			at := time.Now().UTC()
			assignment.VerifiedMysqlFinalData, err = repository.ReadMySQLCommittedFinalDataAssignment(
				ctx,
				ref,
				revision,
				at,
			)
			if err != nil {
				return nil, err
			}
			if len(snapshot.Cutover.Receipts) >= 4 {
				assignment.VerifiedMysqlStarted, err = repository.ReadMySQLCommittedStartedAssignment(
					ctx,
					ref,
					revision,
					at,
				)
				if err != nil {
					return nil, err
				}
			}
			if len(snapshot.Cutover.Receipts) >= 5 {
				assignment.VerifiedMysqlEndpoint, err = repository.ReadMySQLCommittedEndpointAssignment(
					ctx,
					ref,
					revision,
					at,
				)
				if err != nil {
					return nil, err
				}
			}
			if len(snapshot.Cutover.Receipts) == 6 {
				assignment.VerifiedMysqlServing, err = repository.ReadMySQLCommittedServingAssignment(
					ctx,
					ref,
					revision,
					at,
				)
				if err != nil {
					return nil, err
				}
			}
		}
	}
	if verified != nil {
		assignment.VerifiedPostgresCandidate = executionplan.EncodeDormantBackingCandidate(*verified)
		if _, accepted := executionplan.StartedPostgresAssignmentReceipt(snapshot.Plan, snapshot.Cutover); accepted {
			started, dispatchRevision, err := repository.ReadStartedPostgresAssignmentCandidate(ctx, ref, revision)
			if err != nil {
				return nil, err
			}
			assignment.StartedPostgresCandidate = executionplan.EncodeStartedBackingPostgresCandidate(started)
			assignment.StartedPostgresDispatchRevision = dispatchRevision
		}
	}
	return assignment, nil
}

func (delivery *AgentDeliveries) backingChangeAssignment(ctx context.Context, view workqueue.ResumeView,
) (*agentpb.ControllerMessage, error) {
	if delivery.backingChange == nil {
		return nil, errs.New(errs.KindStateConflict, "Backing Service change delivery is unavailable")
	}
	if isManagedPostgresAdoptionWork(view) {
		return delivery.managedPostgresAdoptionAssignment(ctx, view)
	}
	assignment, err := delivery.backingChange.LoadWorkAssignment(ctx, view)
	if err != nil {
		return nil, err
	}
	wanted := view.Attempt.Attempt
	if view.Work.Task.Task.Action == workexecution.ActionUpdate {
		attempt, snapshot, err := executionplan.OpenPostgresRuntimeChangeAssignment(assignment, wanted.Executor)
		if err != nil || !workexecution.SameAssignment(attempt, wanted) ||
			(attempt.StartedAt == nil) != (wanted.StartedAt == nil) ||
			wanted.StartedAt != nil && !wanted.StartedAt.Equal(*attempt.StartedAt) ||
			snapshot.Plan.Service != view.Work.Item.Item.TargetID || snapshot.Cutover.Pending != nil || len(snapshot.Cutover.Receipts) != 0 {
			return nil, errs.New(
				errs.KindStateConflict,
				"PostgreSQL runtime change delivery differs from its saved attempt",
			)
		}
		return &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_BackingChangeAssignment{BackingChangeAssignment: assignment},
		}, nil
	}
	if view.Work.Task.Task.Action == workexecution.ActionRollback {
		if len(assignment.GetManagedPostgresRollback()) != 0 {
			bound, snapshot, err := executionplan.OpenManagedPostgresRollbackAssignment(assignment, wanted.Executor)
			if err != nil || !workexecution.SameAssignment(bound, wanted) ||
				snapshot.ReadRevision != view.Work.ReadRevision ||
				(bound.StartedAt == nil) != (wanted.StartedAt == nil) ||
				wanted.StartedAt != nil && !wanted.StartedAt.Equal(*bound.StartedAt) ||
				snapshot.CheckpointRevision != view.Checkpoint.Revision ||
				snapshot.ForwardPlan.Service != view.Work.Item.Item.TargetID {
				return nil, errs.New(
					errs.KindStateConflict,
					"Managed PostgreSQL rollback delivery differs from its saved attempt",
				)
			}
		} else if err := validatePostgresRollbackAssignment(assignment, view); err != nil {
			return nil, err
		}
		return &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_BackingChangeAssignment{BackingChangeAssignment: assignment},
		}, nil
	}
	bound, err := executionplan.OpenBackingChangeAssignment(assignment, wanted.Executor)
	if err != nil || !workexecution.SameAssignment(bound.Attempt, wanted) ||
		bound.Plan.Service != view.Work.Item.Item.TargetID ||
		wanted.StartedAt == nil && (bound.Cutover.Pending != nil || len(bound.Cutover.Receipts) != 0) {
		return nil, errs.New(errs.KindStateConflict, "Backing Service change delivery differs from its saved attempt")
	}
	return &agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangeAssignment{
		BackingChangeAssignment: assignment,
	}}, nil
}
