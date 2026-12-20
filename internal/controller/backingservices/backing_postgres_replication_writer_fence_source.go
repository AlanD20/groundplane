package backingservices

import (
	"context"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	native "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	backingrecords "github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func (owner *InstanceRestoreWork) ConfigurePostgresReplicationWriterFenceAuthority(
	backings *backingrecords.Repository,
) error {
	if owner == nil || backings == nil || owner.postgresReplicationFenceBackings != nil {
		return errs.New(errs.KindInternal, "PostgreSQL replication writer fence authority cannot be configured")
	}
	owner.postgresReplicationFenceBackings = backings
	return nil
}

func (owner *InstanceRestoreWork) readPostgresReplicationWriterFenceAuthority(
	ctx context.Context,
	view workqueue.ResumeView,
	standby change.PostgresReplicationVerifiedStandby,
) (*native.PostgresReplicationWriterFenceAuthority, error) {
	if !view.CurrentExecutor || view.Work.Task.Task.Stop != nil || view.Work.Item.Item.ForwardRevoked {
		return nil, invalidPostgresReplicationStandbyCheckpoint()
	}
	return owner.readPostgresReplicationWriterFenceServingBinding(ctx, view, standby)
}

func (owner *InstanceRestoreWork) readInterruptedPostgresReplicationWriterFenceAuthority(ctx context.Context,
	view workqueue.ResumeView, standby change.PostgresReplicationVerifiedStandby,
) (*native.PostgresReplicationWriterFenceAuthority, error) {
	if view.CurrentExecutor {
		return nil, invalidPostgresReplicationStandbyCheckpoint()
	}
	return owner.readPostgresReplicationWriterFenceServingBinding(ctx, view, standby)
}

func (owner *InstanceRestoreWork) readPostgresReplicationWriterFenceServingBinding(
	ctx context.Context,
	view workqueue.ResumeView,
	standby change.PostgresReplicationVerifiedStandby,
) (*native.PostgresReplicationWriterFenceAuthority, error) {
	attempt, task, item := view.Attempt.Attempt, view.Work.Task.Task, view.Work.Item.Item
	original := standby.Preparation.Source
	if owner == nil || owner.postgresReplicationFenceBackings == nil || ctx == nil || view.Work.ReadRevision <= 0 ||
		!view.ActiveAttempt || attempt.Executor.Executor != workexecution.Agent ||
		attempt.StartedAt == nil || attempt.FinishedAt != nil || item.Phase != workexecution.Running ||
		item.Operation != workexecution.BackingChange || task.Action != workexecution.ActionUpdate ||
		task.Scope != (workexecution.Scope{ProjectID: original.Target.ProjectID, EnvironmentID: original.Target.EnvironmentID}) ||
		task.TargetID != task.Scope.ProjectID || item.Input == nil || *item.Input != attempt.Input ||
		item.Placement.HostID != attempt.Executor.HostID || standby.AttemptID != attempt.ID || standby.Preparation.Plan != attempt.Input {
		return nil, errs.New(
			errs.KindStateConflict,
			"PostgreSQL replication serving endpoint requires its exact running update and source",
		)
	}
	binding, guards, err := owner.postgresReplicationFenceBackings.ReadPostgresReplicationWriterFenceBinding(
		ctx,
		backingrecords.PostgresReplicationWriterFenceSource{
			ProjectID: task.Scope.ProjectID, EnvironmentID: task.Scope.EnvironmentID, ServiceID: item.TargetID,
			HostID: attempt.Executor.HostID, Revision: view.Work.ReadRevision, Original: original,
			TaskID: task.ID, WorkID: item.ID, WorkInput: attempt.Input,
		},
	)
	if err != nil {
		return nil, err
	}
	return &native.PostgresReplicationWriterFenceAuthority{Binding: binding, Conditions: guards}, nil
}
