package backingservices

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func (owner *InstanceRestoreWork) PrepareInterruptedMySQLServingDelivery(ctx context.Context, view workqueue.ResumeView,
	authorization agentregistration.WorkAuthorization,
) (*agentpb.BackingChangeMySQLServingReadbackDelivery, error) {
	if view.Work.Task.Task.Action != workexecution.ActionRestore || view.Checkpoint.Record == nil ||
		view.Checkpoint.Record.Sequence != 12 {
		return nil, nil
	}
	ref := backingChangeAttemptRef(view.Attempt.Attempt)
	revision := view.Work.ReadRevision
	snapshot, err := owner.changes.Read(ctx, ref, revision)
	if err != nil || snapshot.Plan.Mode != change.Direct {
		return nil, err
	}
	inputs, _, err := owner.changes.ReadInstanceInputs(ctx, ref, revision)
	if err != nil {
		return nil, err
	}
	defer clear(inputs.Artifact)
	defer clear(inputs.Runtime)
	defer clear(inputs.PriorRuntime)
	defer clear(inputs.PriorAbsence)
	runtime, err := executionplan.OpenBackingInstanceRuntime(inputs.Runtime, snapshot.Plan)
	if err != nil || runtime.GetMysqlRestoreTool() == nil {
		return nil, err
	}
	replacement := authorization.Identity()
	guards, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	prepared, err := owner.changes.PrepareInterruptedMySQLServing(ctx, ref, revision, replacement, time.Now().UTC())
	if err != nil {
		return nil, err
	}
	defer prepared.Inspection.Clear()
	lease, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		guards,
		prepared.Inspection.ServingRevision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	committed, err := owner.changes.ReadInterruptedMySQLServing(
		ctx,
		ref,
		max(revision, lease),
		replacement,
		lease,
		time.Now().UTC(),
	)
	if err != nil {
		return nil, err
	}
	defer committed.Inspection.Clear()
	confirmed, err := keyvalue.MergeExactGuards(committed.Change.Conditions, guards)
	if err != nil {
		return nil, err
	}
	if err := owner.changes.ConfirmGrantReplay(ctx, confirmed); err != nil {
		return nil, err
	}
	inspection := committed.Inspection
	ack := inspection.Assignment.GetVerifiedMysqlServing().GetAck()
	proof, err := executionplan.DecodeMySQLServingAck(ack, inspection.Assignment.GetVerifiedMysqlServing().GetReport())
	if err != nil {
		return nil, err
	}
	return executionplan.EncodeMySQLServingReadbackDelivery(executionplan.MySQLServingReadbackScope{
		Forward: inspection.Forward, Replacement: replacement, LeaseRevision: lease,
		AdmittedAt: committed.AdmittedAt, ExpiresAt: committed.ExpiresAt,
		ServingReceiptRevision: inspection.ServingRevision, ServingProof: proof.Proof,
	}, inspection.Assignment)
}

func (owner *InstanceRestoreWork) ReportInterruptedMySQLServing(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	report *agentpb.BackingChangeMySQLServingReadbackReport,
) (*agentpb.BackingChangeMySQLServingReadbackAck, error) {
	replacement := authorization.Identity()
	scope, _, err := executionplan.OpenMySQLServingReadbackReport(report, replacement)
	if err != nil {
		return nil, err
	}
	retained, err := authorization.ForReceipt(scope.Forward.Executor)
	if err != nil {
		return nil, err
	}
	view, err := retained.ReadResult(ctx, owner.queue, scope.Forward.TaskID, scope.Forward.WorkItemID, scope.Forward.ID)
	if err != nil {
		return nil, err
	}
	if view.Work.Task.Task.Action != workexecution.ActionRestore ||
		view.Work.Item.Item.Operation != workexecution.BackingChange {
		return nil, invalidBackingChangeCompletion()
	}
	guards, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	var revision int64
	if view.Attempt.Attempt.FinishedAt != nil {
		revision, err = owner.changes.ReplayInterruptedMySQLRestore(ctx, view, report, replacement, guards)
	} else {
		revision, err = owner.settleInterruptedMySQLServing(ctx, view, report, replacement, guards)
	}
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangeMySQLServingReadbackAck{
		Accepted:           proto.CloneOf(report),
		SettlementRevision: revision,
	}, nil
}

func (owner *InstanceRestoreWork) settleInterruptedMySQLServing(
	ctx context.Context,
	view workqueue.ResumeView,
	report *agentpb.BackingChangeMySQLServingReadbackReport,
	replacement workexecution.Identity,
	session []keyvalue.Condition,
) (int64, error) {
	if !view.CanSettleResult() || !view.ActiveAttempt || view.CurrentExecutor || owner.restoreDesired == nil {
		return 0, invalidBackingChangeCompletion()
	}
	ref := backingChangeAttemptRef(view.Attempt.Attempt)
	revision := view.Work.ReadRevision
	snapshot, err := owner.changes.Read(ctx, ref, revision)
	if err != nil {
		return 0, err
	}
	inputs, _, err := owner.changes.ReadInstanceInputs(ctx, ref, revision)
	if err != nil {
		return 0, err
	}
	defer clear(inputs.Artifact)
	defer clear(inputs.Runtime)
	defer clear(inputs.PriorRuntime)
	defer clear(inputs.PriorAbsence)
	runtime, err := executionplan.OpenBackingInstanceRuntime(inputs.Runtime, snapshot.Plan)
	if err != nil {
		return 0, err
	}
	if runtime.GetMysqlRestoreTool() == nil {
		return 0, invalidBackingChangeCompletion()
	}
	compiled, desired, err := owner.restoreDesired(ctx, view, snapshot.Plan, runtime, nil)
	if err != nil {
		return 0, err
	}
	defer keyvalue.ClearMutationValues(desired.Mutations)
	result, err := owner.changes.PublishInterruptedMySQLRestore(
		ctx,
		view,
		compiled,
		desired,
		report,
		replacement,
		session,
		time.Now().UTC(),
	)
	keyvalue.ClearValues(result.FailureReads)
	if err != nil {
		return 0, err
	}
	if !result.Succeeded {
		return 0, invalidBackingChangeCompletion()
	}
	return result.Revision, nil
}
