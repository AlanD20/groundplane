package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (owner *InstanceRestoreWork) ReportManagedPostgresRollbackPreflight(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	wire *agentpb.BackingChangeManagedPostgresRollbackPreflightReport,
) (*agentpb.BackingChangeManagedPostgresRollbackPreflightAck, error) {
	claimed, observation, err := executionplan.OpenManagedPostgresRollbackPreflightReport(
		wire,
		authorization.Identity(),
	)
	if err != nil {
		return nil, err
	}
	view, err := owner.readClaimedRunningAttempt(ctx, claimed)
	if err != nil {
		return nil, err
	}
	if view.Work.Task.Task.Action != workexecution.ActionRollback {
		return nil, invalidBackingChangeCompletion()
	}
	session, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	prepared, err := owner.changes.PrepareManagedPostgresRollbackPreflight(
		ctx,
		backingChangeAttemptRef(view.Attempt.Attempt),
		view.Work.ReadRevision,
		observation,
		time.Now().UTC(),
	)
	if err != nil {
		return nil, err
	}
	revision, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		session,
		view.Attempt.Revision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodeManagedPostgresRollbackPreflightAck(wire, revision)
}
