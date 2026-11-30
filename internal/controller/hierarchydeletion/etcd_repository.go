package hierarchydeletion

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/controller/acceptedaction"
	"github.com/AlanD20/groundplane/internal/controller/taskdependencies"
	hierarchydeletion "github.com/AlanD20/groundplane/internal/infra/etcd/hierarchydeletion"
	hierarchydeletionplanning "github.com/AlanD20/groundplane/internal/infra/etcd/hierarchydeletionplanning"
	idempotencyrecord "github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"time"

	requestidempotency "github.com/AlanD20/groundplane/internal/controller/idempotency"
	etcdinfra "github.com/AlanD20/groundplane/internal/infra/etcd"
	"github.com/AlanD20/groundplane/pkg/errs"
)

type EtcdRepository struct {
	accepted    *acceptedaction.Submitter
	journal     *etcdinfra.HierarchyDeletionRepository
	idempotency *etcdinfra.IdempotencyRepository
	coordinator *requestidempotency.Coordinator
	clock       Clock
}

func NewEtcdRepository(
	journal *etcdinfra.HierarchyDeletionRepository,
	idempotency *etcdinfra.IdempotencyRepository,
	coordinator *requestidempotency.Coordinator,
	clock Clock,
	accepted *acceptedaction.Submitter,
) (*EtcdRepository, error) {
	if journal == nil || idempotency == nil || coordinator == nil || clock == nil || accepted == nil {
		return nil, errs.New(errs.KindInternal, "hierarchy deletion etcd adapter dependencies are required")
	}
	return &EtcdRepository{
		journal: journal, idempotency: idempotency, coordinator: coordinator, clock: clock, accepted: accepted,
	}, nil
}

func (repository *EtcdRepository) ResolveDeletionTarget(
	ctx context.Context,
	requested TargetKind,
	targetID string,
) (DeletionTargetResolution, error) {
	resolved, err := repository.journal.ResolveDeletionTarget(
		ctx, hierarchydeletion.HierarchyDeletionTargetKind(requested), targetID,
	)
	if err != nil {
		return DeletionTargetResolution{}, err
	}
	scopeKind, err := domainScopeKind(resolved.ScopeKind)
	if err != nil {
		return DeletionTargetResolution{}, err
	}
	return DeletionTargetResolution{
		TargetKind: TargetKind(
			resolved.TargetKind,
		), ScopeKind: scopeKind, ScopeID: resolved.ScopeID, TaskScope: resolved.TaskScope, TargetName: resolved.TargetName,
	}, nil
}

func (repository *EtcdRepository) ResolveTargetKind(
	ctx context.Context,
	requested TargetKind,
	targetID string,
) (TargetKind, error) {
	resolved, err := repository.ResolveDeletionTarget(ctx, requested, targetID)
	if err != nil {
		return "", err
	}
	return resolved.TargetKind, nil
}

func (repository *EtcdRepository) BeginDeletion(ctx context.Context, begin BeginDeletion) (BeginResult, error) {
	protected, marker, err := repository.protectBegin(ctx, begin)
	if err != nil {
		return BeginResult{}, err
	}
	defer protected.Destroy()
	defer clear(marker.Intent.Ciphertext)
	defer clear(marker.Response.Body)
	task := workexecution.Task{
		ID:         begin.TaskIDCandidate,
		Actor:      workexecution.OperatorActor,
		Action:     workexecution.ActionRemove,
		Scope:      begin.TaskScope,
		TargetID:   begin.TargetID,
		TargetName: begin.TargetName,
		After:      append([]string(nil), begin.After...),
		CreatedAt:  begin.CreatedAt,
		UpdatedAt:  begin.CreatedAt,
		Deadline:   begin.DeadlineAt,
	}
	input := acceptedDeletion{OperationID: begin.OperationID, TargetKind: begin.TargetKind, TargetID: begin.TargetID,
		IdempotencyHash: idempotencyKeyHash(
			begin.IdempotencyKey,
		), Locator: marker.Locator, CaptureGuards: begin.CaptureGuards}
	response, err := acceptedaction.Submit(
		ctx,
		repository.accepted,
		acceptedaction.Submission{Task: task, Kind: "hierarchy-remove",
			Locator: marker.Locator, ReplayTarget: marker.ReplayTarget, Intent: marker.Intent, Evidence: protected, Guards: begin.AdmissionGuards},
		input,
	)
	if err != nil {
		return BeginResult{}, err
	}
	var accepted struct {
		TaskID string `json:"task_id"`
	}
	if json.Unmarshal(response.Body, &accepted) != nil || accepted.TaskID == "" {
		return BeginResult{}, errs.New(errs.KindInternal, "hierarchy removal acceptance response is invalid")
	}
	return BeginResult{
		Operation: Operation{ID: begin.OperationID, TaskID: accepted.TaskID},
		Existing:  accepted.TaskID != begin.TaskIDCandidate,
	}, nil
}

type acceptedDeletion struct {
	OperationID     string
	TargetKind      TargetKind
	TargetID        string
	IdempotencyHash string
	Locator         idempotencyrecord.IdempotencyLocator
	CaptureGuards   []keyvalue.Condition `json:",omitempty"`
}

func (repository *EtcdRepository) AcceptedPreparations() []taskdependencies.Registration {
	result := make([]taskdependencies.Registration, 0, 3)
	for _, kind := range []ids.Kind{ids.KindTenant, ids.KindProject, ids.KindEnvironment} {
		result = append(
			result,
			acceptedaction.Registration(
				repository.accepted,
				"hierarchy-remove",
				workexecution.ActionRemove,
				kind,
				repository.prepareAcceptedRemoval,
			),
		)
	}
	return result
}

func (repository *EtcdRepository) prepareAcceptedRemoval(
	ctx context.Context,
	snapshot workqueue.TaskSnapshot,
	_ int64,
	at time.Time,
	input acceptedDeletion,
) (taskdependencies.Prepared, error) {
	task := snapshot.Task
	if input.TargetID != task.TargetID {
		return taskdependencies.Prepared{}, errs.New(
			errs.KindStateConflict,
			"hierarchy removal target differs from its accepted request",
		)
	}
	capture, err := repository.journal.PrepareCapture(ctx, etcdinfra.HierarchyDeletionCapture{
		OperationID: input.OperationID, OperationKind: hierarchydeletion.HierarchyDeletionOperationKind(operationForTarget(input.TargetKind)),
		TargetKind: hierarchydeletion.HierarchyDeletionTargetKind(
			input.TargetKind,
		), TargetID: input.TargetID, TaskID: task.ID,
		TaskCreatedAt: task.CreatedAt, IdempotencyHash: input.IdempotencyHash, Locator: input.Locator,
		CreatedAt: at, DeadlineAt: task.Deadline, Guards: input.CaptureGuards})
	if err != nil {
		return taskdependencies.Prepared{}, err
	}
	if capture.Scope != task.Scope {
		return taskdependencies.Prepared{}, errs.New(
			errs.KindStateConflict,
			"hierarchy ownership changed after removal was accepted",
		)
	}
	task.Intent = capture.Intent
	task.UpdatedAt = at
	return taskdependencies.Prepared{Task: task, Staged: true, Authority: capture.Authority}, nil
}

func (service *Service) AcceptedPreparations() []taskdependencies.Registration {
	return append([]taskdependencies.Registration(nil), service.preparations...)
}

func (repository *EtcdRepository) OperationByTask(
	ctx context.Context,
	taskID string,
) (Operation, error) {
	operation, err := repository.journal.OperationByTask(ctx, taskID)
	return operationFromEtcd(operation), err
}

func (repository *EtcdRepository) FreezeMembership(
	ctx context.Context,
	operation Operation,
) (FrozenMembership, error) {
	frozen, err := repository.journal.FreezeMembership(ctx, operationToEtcd(operation))
	if err != nil {
		return FrozenMembership{}, err
	}
	nodes := make([]MembershipNode, len(frozen.Nodes))
	for index, node := range frozen.Nodes {
		nodes[index] = MembershipNode{
			NodeID: node.NodeID, TargetKind: ActionTargetKind(node.TargetKind), ID: node.TargetID,
			ActionKind: ActionKind(node.ActionKind), TargetRevision: node.TargetRevision,
			PrerequisiteNodeIDs: append([]string(nil), node.PrerequisiteNodeIDs...),
			ProcedureInput:      procedureInputFromEtcd(node.ProcedureInput),
		}
	}
	root := ControllerFinalizerInput{
		Finalizer:          frozen.RootProcedureInput.Finalizer,
		TargetKind:         ActionTargetKind(frozen.RootProcedureInput.TargetKind),
		TargetID:           frozen.RootProcedureInput.TargetID,
		FixedInputRevision: frozen.RootProcedureInput.FixedInputRevision,
		FixedInputDigest:   frozen.RootProcedureInput.FixedInputDigest,
		BatchOrdinal:       int(frozen.RootProcedureInput.BatchOrdinal),
		BatchCount:         int(frozen.RootProcedureInput.BatchCount),
	}
	return FrozenMembership{
		Revision: frozen.Revision, CoordinationEpoch: frozen.CoordinationEpoch,
		RootRevision: frozen.RootRevision, RootProcedureInput: root,
		RootPrerequisiteNodeIDs: append([]string(nil), frozen.RootPrerequisiteNodeIDs...), Nodes: nodes,
	}, nil
}

func (repository *EtcdRepository) BindPlan(
	ctx context.Context,
	operation Operation,
	planned []PlannedAction,
) ([]Action, error) {
	encoded := make([]hierarchydeletionplanning.HierarchyDeletionPlannedAction, len(planned))
	for index, action := range planned {
		encoded[index] = plannedActionToEtcd(action)
	}
	bound, err := repository.journal.BindActions(ctx, operationToEtcd(operation), encoded)
	if err != nil {
		return nil, err
	}
	result := make([]Action, len(bound))
	for index := range bound {
		result[index] = actionFromEtcd(bound[index], operationToEtcd(operation))
	}
	return result, nil
}

func (repository *EtcdRepository) AppendPlan(
	ctx context.Context,
	operation Operation,
	actions []Action,
	start int,
	sealed bool,
) (Operation, error) {
	encoded := make([]hierarchydeletion.HierarchyDeletionAction, len(actions))
	for index, action := range actions {
		encoded[index] = actionToEtcd(action)
	}
	updated, err := repository.journal.AppendActions(ctx, operationToEtcd(operation), encoded, int64(start), sealed)
	return operationFromEtcd(updated), err
}

func (repository *EtcdRepository) GetDeletionTaskIDAtRevision(
	ctx context.Context,
	target TargetKind,
	id string,
	revision int64,
) (*string, error) {
	return repository.journal.GetDeletionTaskIDAtRevision(
		ctx, hierarchydeletion.HierarchyDeletionTargetKind(target), id, revision,
	)
}

func operationFromEtcd(value hierarchydeletion.HierarchyDeletionOperation) Operation {
	operation := Operation{
		ID:   value.Tombstone.OperationID,
		Kind: OperationKind(value.Tombstone.OperationKind), TargetKind: TargetKind(value.Tombstone.TargetKind),
		TargetID: value.Tombstone.TargetID, TaskID: value.Tombstone.CurrentTaskID,
		Phase: Phase(value.Tombstone.Phase), SnapshotRevision: value.Tombstone.SnapshotRevision,
		CoordinationEpoch: value.Tombstone.DeletionEpoch, DeadlineAt: value.Tombstone.AttemptDeadline,
		PlanSealed: value.Tombstone.PlanCount != nil && value.Tombstone.PlanDigest != nil,
		PlanCursor: int(value.PlanCursor), SucceededCount: int(value.SucceededCount),
		FailedCount: int(value.FailedCount), CreatedAt: value.Tombstone.CreatedAt, UpdatedAt: value.UpdatedAt,
	}
	if value.Tombstone.PlanCount != nil {
		operation.ActionCount = int(*value.Tombstone.PlanCount)
	}
	if value.Tombstone.Terminal != nil {
		retainUntil := value.Tombstone.Terminal.RetainUntil
		operation.RetainUntil = &retainUntil
	}
	return operation
}

func operationToEtcd(value Operation) hierarchydeletion.HierarchyDeletionOperation {
	operation := hierarchydeletion.HierarchyDeletionOperation{
		Tombstone: hierarchydeletion.HierarchyDeletionTombstone{
			OperationID:   value.ID,
			OperationKind: hierarchydeletion.HierarchyDeletionOperationKind(value.Kind),
			TargetKind:    hierarchydeletion.HierarchyDeletionTargetKind(value.TargetKind), TargetID: value.TargetID,
			CurrentTaskID: value.TaskID, SnapshotRevision: value.SnapshotRevision,
			DeletionEpoch: value.CoordinationEpoch, Phase: hierarchydeletion.HierarchyDeletionPhase(value.Phase),
			AttemptDeadline: value.DeadlineAt, CreatedAt: value.CreatedAt,
			Checkpoint: hierarchydeletion.HierarchyDeletionCheckpoint{
				NextOrdinal: int64(value.PlanCursor), CompletedCount: int64(value.SucceededCount),
			},
		},
		PlanCursor: int64(value.PlanCursor), SucceededCount: int64(value.SucceededCount),
		FailedCount: int64(value.FailedCount), UpdatedAt: value.UpdatedAt,
	}
	if value.PlanSealed {
		count := int64(value.ActionCount)
		operation.Tombstone.PlanCount = &count
	}
	return operation
}

func actionToEtcd(value Action) hierarchydeletion.HierarchyDeletionAction {
	converted := hierarchydeletion.HierarchyDeletionAction{
		Schema: 1, ParentOperationID: value.OperationID, NodeID: value.NodeID,
		Ordinal: int64(value.Ordinal), ActionKind: hierarchydeletion.HierarchyDeletionActionKind(value.Kind),
		TargetKind: hierarchydeletion.HierarchyDeletionActionTargetKind(value.TargetKind), TargetID: value.TargetID,
		TargetRevision: value.TargetRevision, PrerequisiteOrdinals: make([]int64, len(value.PrerequisiteOrdinals)),
		ProcedureKind: hierarchydeletion.HierarchyDeletionProcedureKind(value.Procedure.Kind),
	}
	for index, ordinal := range value.PrerequisiteOrdinals {
		converted.PrerequisiteOrdinals[index] = int64(ordinal)
	}
	if value.Procedure.AgentWork != nil {
		converted.AgentProcedure = &hierarchydeletion.HierarchyDeletionAgentProcedure{
			TypedProcedure: value.Procedure.AgentWork.TypedProcedure,
			InputDigest:    value.Procedure.AgentWork.InputDigest,
			TimeoutSeconds: int64(value.Procedure.AgentWork.Timeout.Seconds()),
		}
	}
	if value.Procedure.ControllerFinalizer != nil {
		procedure := value.Procedure.ControllerFinalizer
		converted.ControllerProcedure = &hierarchydeletion.HierarchyDeletionControllerProcedure{
			Finalizer: procedure.Finalizer, FixedInputRevision: procedure.FixedInputRevision,
			CompareTemplateDigest:       procedure.CompareTemplateDigest,
			MutationTemplateDigest:      procedure.MutationTemplateDigest,
			PostconditionTemplateDigest: procedure.PostconditionTemplateDigest,
		}
	}
	return converted
}

func actionFromEtcd(
	value hierarchydeletion.HierarchyDeletionAction,
	operation hierarchydeletion.HierarchyDeletionOperation,
) Action {
	prerequisites := make([]int, len(value.PrerequisiteOrdinals))
	for index, ordinal := range value.PrerequisiteOrdinals {
		prerequisites[index] = int(ordinal)
	}
	domainOperation := operationFromEtcd(operation)
	return Action{
		ID: stableActionID(
			domainOperation.ID,
			int(value.Ordinal),
			ActionKind(value.ActionKind),
			ActionTargetKind(value.TargetKind),
			value.TargetID,
		),
		NodeID: value.NodeID, Ordinal: int(value.Ordinal), OperationID: value.ParentOperationID,
		Kind: ActionKind(value.ActionKind), TargetKind: ActionTargetKind(value.TargetKind), TargetID: value.TargetID,
		TargetRevision: value.TargetRevision, PrerequisiteOrdinals: prerequisites,
		State: ActionPending, Procedure: procedureFromEtcd(value.ProcedureKind, value.AgentProcedure, value.ControllerProcedure),
		UpdatedAt: operation.UpdatedAt,
	}
}

func procedureFromEtcd(
	kind hierarchydeletion.HierarchyDeletionProcedureKind,
	agent *hierarchydeletion.HierarchyDeletionAgentProcedure,
	controller *hierarchydeletion.HierarchyDeletionControllerProcedure,
) Procedure {
	procedure := Procedure{Kind: ProcedureKind(kind)}
	if agent != nil {
		procedure.AgentWork = &AgentWorkProcedure{
			TypedProcedure: agent.TypedProcedure, InputDigest: agent.InputDigest,
			Timeout: time.Duration(agent.TimeoutSeconds) * time.Second,
		}
	}
	if controller != nil {
		procedure.ControllerFinalizer = &ControllerFinalizerProcedure{
			Finalizer: controller.Finalizer, FixedInputRevision: controller.FixedInputRevision,
			CompareTemplateDigest:       controller.CompareTemplateDigest,
			MutationTemplateDigest:      controller.MutationTemplateDigest,
			PostconditionTemplateDigest: controller.PostconditionTemplateDigest,
		}
	}
	return procedure
}

func procedureInputFromEtcd(value hierarchydeletionplanning.HierarchyDeletionProcedureInput) ProcedureInput {
	input := ProcedureInput{Kind: ProcedureKind(value.Kind)}
	if value.AgentWork != nil {
		input.AgentWork = &AgentWorkInput{
			TypedProcedure: value.AgentWork.TypedProcedure,
			InputDigest:    value.AgentWork.InputDigest,
			Timeout:        time.Duration(value.AgentWork.TimeoutSeconds) * time.Second,
		}
	}
	if value.ControllerFinalizer != nil {
		controller := value.ControllerFinalizer
		input.ControllerFinalizer = &ControllerFinalizerInput{
			Finalizer: controller.Finalizer, TargetKind: ActionTargetKind(controller.TargetKind),
			TargetID: controller.TargetID, FixedInputRevision: controller.FixedInputRevision,
			FixedInputDigest: controller.FixedInputDigest,
			BatchOrdinal:     int(controller.BatchOrdinal), BatchCount: int(controller.BatchCount),
		}
	}
	return input
}

func procedureInputToEtcd(value ProcedureInput) hierarchydeletionplanning.HierarchyDeletionProcedureInput {
	input := hierarchydeletionplanning.HierarchyDeletionProcedureInput{
		Kind: hierarchydeletion.HierarchyDeletionProcedureKind(value.Kind),
	}
	if value.AgentWork != nil {
		input.AgentWork = &hierarchydeletionplanning.HierarchyDeletionAgentInput{
			TypedProcedure: value.AgentWork.TypedProcedure,
			InputDigest:    value.AgentWork.InputDigest, TimeoutSeconds: int64(value.AgentWork.Timeout.Seconds()),
		}
	}
	if value.ControllerFinalizer != nil {
		controller := value.ControllerFinalizer
		input.ControllerFinalizer = &hierarchydeletionplanning.HierarchyDeletionControllerFinalizerInput{
			Finalizer: controller.Finalizer, TargetKind: hierarchydeletion.HierarchyDeletionActionTargetKind(controller.TargetKind),
			TargetID: controller.TargetID, FixedInputRevision: controller.FixedInputRevision,
			FixedInputDigest: controller.FixedInputDigest,
			BatchOrdinal:     int64(controller.BatchOrdinal), BatchCount: int64(controller.BatchCount),
		}
	}
	return input
}

func plannedActionToEtcd(value PlannedAction) hierarchydeletionplanning.HierarchyDeletionPlannedAction {
	prerequisites := make([]int64, len(value.PrerequisiteOrdinals))
	for index, ordinal := range value.PrerequisiteOrdinals {
		prerequisites[index] = int64(ordinal)
	}
	return hierarchydeletionplanning.HierarchyDeletionPlannedAction{
		ID: value.ID, NodeID: value.NodeID, Ordinal: int64(value.Ordinal), ParentOperationID: value.OperationID,
		ActionKind: hierarchydeletion.HierarchyDeletionActionKind(value.Kind),
		TargetKind: hierarchydeletion.HierarchyDeletionActionTargetKind(value.TargetKind), TargetID: value.TargetID,
		TargetRevision: value.TargetRevision, PrerequisiteOrdinals: prerequisites,
		ProcedureInput: procedureInputToEtcd(value.ProcedureInput),
	}
}

func idempotencyKeyHash(value string) string {
	digest := sha256.Sum256([]byte(value))
	return hex.EncodeToString(digest[:])
}

var _ Repository = (*EtcdRepository)(nil)
