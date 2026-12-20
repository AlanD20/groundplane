package backingservices

import (
	"context"
	"encoding/hex"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	native "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// CompileInstanceRestoreDesired compiles the approved saved runtime into the
// standard desired revision. Only the native ledger can authorize settlement.
type CompileInstanceRestoreDesired func(context.Context, workqueue.ResumeView, change.Plan, *agentpb.BackingInstanceRuntime, *change.ManagedEndpointAuthority) (
	environmentprojection.EnvironmentComposeProjection, workqueue.Change, error)

func (owner *InstanceRestoreWork) ConfigureInstanceRestoreDesired(compile CompileInstanceRestoreDesired) error {
	if owner == nil || compile == nil || owner.restoreDesired != nil {
		return errs.New(errs.KindInternal, "Backing Service restore publication owner is missing or already configured")
	}
	owner.restoreDesired = compile
	return nil
}

func (owner *InstanceRestoreWork) CompleteBackingChange(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangeCompletionRequest,
) (*agentpb.BackingChangeCompletionAck, error) {
	if owner == nil || ctx == nil || request == nil || executionplan.RejectUnknown(request) != nil {
		return nil, invalidBackingChangeCompletion()
	}
	evidence := workexecution.Input{
		ID:     request.GetEvidence().GetInputId(),
		SHA256: hex.EncodeToString(request.GetEvidence().GetSha256()),
	}
	if evidence.Validate() != nil {
		return nil, invalidBackingChangeCompletion()
	}
	claimed, err := workexecution.DecodeAgentAttempt(request.GetAttempt(), authorization.Identity())
	if err != nil {
		return nil, err
	}
	view, err := authorization.ReadResult(ctx, owner.queue, claimed.TaskID, claimed.WorkItemID, claimed.ID)
	if err != nil {
		return nil, err
	}
	if !workexecution.SameAssignment(claimed, view.Attempt.Attempt) || view.Attempt.Attempt.StartedAt == nil ||
		view.Work.Item.Item.Operation != workexecution.BackingChange {
		return nil, invalidBackingChangeCompletion()
	}
	if view.Attempt.Attempt.FinishedAt == nil {
		settle := owner.settleInstanceRestoreServing
		switch view.Work.Task.Task.Action {
		case workexecution.ActionRollback:
			settle = owner.settlePostgresRollbackServing
		case workexecution.ActionUpdate:
			settle = owner.settlePostgresReplicationChange
		}
		if err := settle(ctx, authorization, view, evidence); err != nil {
			return nil, err
		}
		view, err = authorization.ReadResult(ctx, owner.queue, claimed.TaskID, claimed.WorkItemID, claimed.ID)
		if err != nil {
			return nil, err
		}
	}
	terminal := view.Attempt.Attempt
	if !workexecution.SameAssignment(claimed, terminal) || terminal.StartedAt == nil || terminal.FinishedAt == nil ||
		terminal.Result == nil ||
		*terminal.Result != evidence ||
		terminal.Outcome != workexecution.Succeeded {
		return nil, invalidBackingChangeCompletion()
	}
	if view.Work.Task.Task.Action == workexecution.ActionRestore {
		if err := owner.changes.RequireSettledPostgresRestoreAccess(ctx, view); err != nil {
			return nil, err
		}
	}
	return &agentpb.BackingChangeCompletionAck{Accepted: proto.CloneOf(request), Outcome: string(terminal.Outcome),
		StartedAt: timestamppb.New(*terminal.StartedAt), FinishedAt: timestamppb.New(*terminal.FinishedAt)}, nil
}

func (owner *InstanceRestoreWork) settleInstanceRestoreServing(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	view workqueue.ResumeView,
	evidence workexecution.Input,
) error {
	if !view.CanSettleResult() || !view.ActiveAttempt || owner.restoreDesired == nil {
		return errs.New(errs.KindStateConflict, "Backing Service restore serving publication is unavailable")
	}
	ref := backingChangeAttemptRef(view.Attempt.Attempt)
	snapshot, err := owner.changes.Read(ctx, ref, view.Work.ReadRevision)
	if err != nil {
		return err
	}
	receipts := snapshot.Cutover.Receipts
	if len(receipts) == 0 || snapshot.Cutover.Pending != nil ||
		receipts[len(receipts)-1].Effect.Step != change.VerifyServing ||
		receipts[len(receipts)-1].Proof != evidence {
		return invalidBackingChangeCompletion()
	}
	session, err := authorization.Conditions()
	if err != nil {
		return err
	}
	var runtime *agentpb.BackingInstanceRuntime
	var managed *change.ManagedEndpointAuthority
	if snapshot.Plan.Mode == change.Managed {
		runtime, managed, err = owner.changes.ReadManagedPostgresSettlementRuntime(ctx, view, evidence)
	} else {
		inputs, _, readErr := owner.changes.ReadInstanceInputs(ctx, ref, view.Work.ReadRevision)
		if readErr != nil {
			return readErr
		}
		defer clear(inputs.Artifact)
		defer clear(inputs.Runtime)
		defer clear(inputs.PriorRuntime)
		defer clear(inputs.PriorAbsence)
		runtime, err = executionplan.OpenBackingInstanceRuntime(inputs.Runtime, snapshot.Plan)
	}
	if err != nil {
		return err
	}
	compiled, desired, err := owner.restoreDesired(ctx, view, snapshot.Plan, runtime, managed)
	if err != nil {
		return err
	}
	defer keyvalue.ClearMutationValues(desired.Mutations)
	publish := owner.changes.PublishSuccessfulPostgresRestore
	if runtime.GetMysqlRestoreTool() != nil {
		publish = owner.changes.PublishSuccessfulMySQLRestore
	}
	committed, err := publish(ctx, view, compiled, desired, session, time.Now().UTC())
	keyvalue.ClearValues(committed.FailureReads)
	if err != nil {
		return err
	}
	if !committed.Succeeded {
		return errs.New(
			errs.KindExecutionWriteContention,
			"Backing Service restore publication changed before settlement; replay the saved result",
		)
	}
	return nil
}

func (owner *InstanceRestoreWork) settlePostgresReplicationChange(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	view workqueue.ResumeView,
	evidence workexecution.Input,
) error {
	if !view.CanSettleResult() || !view.ActiveAttempt || owner.restoreDesired == nil {
		return invalidBackingChangeCompletion()
	}
	at := time.Now().UTC()
	ref := backingChangeAttemptRef(view.Attempt.Attempt)
	snapshot, err := owner.changes.Read(ctx, ref, view.Work.ReadRevision)
	if err != nil {
		return err
	}
	if snapshot.Plan.Operation != change.ChangeRuntime {
		return invalidBackingChangeCompletion()
	}
	var selected native.PostgresReplicationSettlementRuntime
	replacement := authorization.ReporterIdentity()
	if view.CurrentExecutor {
		selected, err = owner.changes.ReadPostgresReplicationSettlementRuntime(ctx, view, evidence, at)
	} else {
		selected, err = owner.changes.ReadInterruptedPostgresReplicationSettlementRuntime(ctx, view, replacement, evidence, at)
	}
	if err != nil {
		return err
	}
	session, err := authorization.Conditions()
	if err != nil {
		return err
	}
	compiled, desired, err := owner.restoreDesired(ctx, view, snapshot.Plan, selected.Runtime, selected.Managed)
	if err != nil {
		return err
	}
	defer keyvalue.ClearMutationValues(desired.Mutations)
	var committed keyvalue.TransactionResult
	if view.CurrentExecutor {
		committed, err = owner.changes.PublishSuccessfulPostgresReplicationChange(
			ctx,
			view,
			evidence,
			compiled,
			desired,
			session,
			time.Now().UTC(),
		)
	} else {
		committed, err = owner.changes.PublishInterruptedPostgresReplicationChange(ctx, view, replacement, evidence, compiled, desired, session, time.Now().UTC())
	}
	keyvalue.ClearValues(committed.FailureReads)
	if err != nil {
		return err
	}
	if !committed.Succeeded {
		return errs.New(
			errs.KindExecutionWriteContention,
			"PostgreSQL replacement publication changed before settlement; replay the saved result",
		)
	}
	return nil
}

func invalidBackingChangeCompletion() error {
	return errs.New(errs.KindStateConflict, "Backing Service completion differs from its verified serving receipt")
}
