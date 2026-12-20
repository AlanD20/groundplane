package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	native "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (owner *InstanceRestoreWork) MySQLDirectEndpoint(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	report *agentpb.BackingChangeMySQLDirectEndpointReport,
) (*agentpb.BackingChangeMySQLDirectEndpointAck, error) {
	if owner == nil || ctx == nil {
		return nil, invalidMySQLFinalDataScope()
	}
	if report.GetRecovered() != nil {
		return nil, invalidBackingChangeCompletion()
	}
	observed, err := executionplan.DecodeMySQLDirectEndpointReport(report)
	if err != nil {
		return nil, err
	}
	session, err := authorization.Conditions()
	if err != nil {
		return nil, err
	}
	view, err := owner.readRunningAttempt(ctx, authorization, report.GetStarted().GetIntent().GetAttempt())
	if err != nil {
		return nil, err
	}
	attempt := view.Attempt.Attempt
	if observed.Grant.Plan != attempt.Input {
		return nil, invalidMySQLFinalDataScope()
	}
	started := observed.Started
	prepared, err := owner.changes.PrepareMySQLDirectEndpoint(
		ctx,
		backingChangeAttemptRef(attempt),
		view.Work.ReadRevision,
		native.MySQLDirectEndpointRequest{
			Grant: observed.Grant, GrantRevision: observed.GrantRevision, ObservedAt: observed.ObservedAt, StableAlias: observed.StableAlias,
			Started: native.MySQLCandidateEnabledRequest{
				Grant: started.Intent.Grant, GrantRevision: started.Intent.GrantRevision, DispatchRevision: started.DispatchRevision, ObservedAt: started.ObservedAt,
				Started: native.MySQLStartedCandidateObservation{
					Prepared: started.Intent.Candidate, StartedAt: started.StartedAt, Network: started.Network, EndpointID: started.EndpointID, Address: started.Address,
				},
			},
		},
		time.Now().UTC(),
	)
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
	return executionplan.EncodeMySQLDirectEndpointAck(report, prepared.Receipt, revision)
}
