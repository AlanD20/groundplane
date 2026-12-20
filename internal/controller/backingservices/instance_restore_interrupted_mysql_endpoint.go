package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func (owner *InstanceRestoreWork) PrepareInterruptedMySQLEndpointDelivery(
	ctx context.Context,
	view workqueue.ResumeView,
	authorization agentregistration.WorkAuthorization,
) (*agentpb.BackingChangeMySQLEndpointReadbackDelivery, error) {
	if view.Work.Task.Task.Action != workexecution.ActionRestore || view.Checkpoint.Record == nil ||
		view.Checkpoint.Record.Sequence != 8 && view.Checkpoint.Record.Sequence != 9 {
		return nil, nil
	}
	ref := backingChangeAttemptRef(view.Attempt.Attempt)
	revision := view.Work.ReadRevision
	replacement := authorization.Identity()
	guards, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	grant, err := owner.changes.PrepareInterruptedMySQLEndpointGrant(ctx, ref, revision, replacement, time.Now().UTC())
	if err != nil || grant.Effect.Sequence == 0 {
		return nil, err
	}
	grantRevision, err := owner.commitInstanceCheckpoint(
		ctx,
		grant.Change,
		guards,
		view.Checkpoint.Revision,
		grant.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	revision = max(revision, grantRevision)
	prepared, err := owner.changes.PrepareInterruptedMySQLEndpointReadback(
		ctx,
		ref,
		revision,
		replacement,
		time.Now().UTC(),
	)
	if err != nil || prepared.Inspection.GrantRevision == 0 {
		return nil, err
	}
	defer prepared.Inspection.Clear()
	lease, err := owner.commitInstanceCheckpoint(ctx, prepared.Change, guards, grantRevision, prepared.ReplayRevision)
	if err != nil {
		return nil, err
	}
	committed, err := owner.changes.ReadInterruptedMySQLEndpointReadback(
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
	return executionplan.EncodeMySQLEndpointReadbackDelivery(committed.Inspection.Forward, replacement,
		lease, committed.AdmittedAt, committed.ExpiresAt, committed.Inspection.Assignment)
}

func (owner *InstanceRestoreWork) ReportInterruptedMySQLEndpoint(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	report *agentpb.BackingChangeMySQLEndpointReadbackReport,
) (*agentpb.BackingChangeMySQLEndpointReadbackAck, error) {
	replacement := authorization.Identity()
	scope, _, err := executionplan.OpenMySQLEndpointReadbackReport(report, replacement)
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
	prepared, err := owner.changes.PrepareInterruptedMySQLEndpointReceipt(
		ctx,
		backingChangeAttemptRef(view.Attempt.Attempt),
		view.Work.ReadRevision,
		report,
		replacement,
		time.Now().UTC(),
	)
	if err != nil {
		return nil, err
	}
	revision, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		guards,
		scope.LeaseRevision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	endpoint, err := executionplan.EncodeRecoveredMySQLDirectEndpoint(report)
	if err != nil {
		return nil, err
	}
	receipt, err := executionplan.EncodeMySQLDirectEndpointAck(endpoint, prepared.Receipt, revision)
	if err != nil {
		return nil, err
	}
	return &agentpb.BackingChangeMySQLEndpointReadbackAck{Accepted: proto.CloneOf(report), Receipt: receipt}, nil
}
