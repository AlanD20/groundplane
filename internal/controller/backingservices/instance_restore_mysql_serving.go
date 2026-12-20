package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	native "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (owner *InstanceRestoreWork) MySQLServing(ctx context.Context, authorization agentregistration.WorkAuthorization,
	report *agentpb.BackingChangeMySQLServingReport,
) (*agentpb.BackingChangeMySQLServingAck, error) {
	if owner == nil || ctx == nil || report.GetRecovered() != nil {
		return nil, invalidMySQLFinalDataScope()
	}
	observed, err := executionplan.DecodeMySQLServingReport(report)
	if err != nil {
		return nil, err
	}
	session, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	view, err := owner.readRunningAttempt(ctx, authorization, report.GetGrant().GetAttempt())
	if err != nil {
		return nil, err
	}
	prepared, err := owner.changes.PrepareMySQLVerifyServing(ctx, backingChangeAttemptRef(view.Attempt.Attempt),
		view.Work.ReadRevision, native.MySQLVerifyServingRequest(observed), time.Now().UTC())
	if err != nil {
		return nil, err
	}
	revision, err := owner.commitInstanceCheckpoint(
		ctx,
		prepared.Change,
		session,
		observed.GrantRevision,
		prepared.ReplayRevision,
	)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodeMySQLServingAck(report, prepared.Receipt, revision)
}
