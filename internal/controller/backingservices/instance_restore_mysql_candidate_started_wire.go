package backingservices

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	native "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (owner *InstanceRestoreWork) MySQLCandidateStarted(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	report *agentpb.BackingChangeMySQLCandidateStartedReport,
) (*agentpb.BackingChangeMySQLCandidateStartedAck, error) {
	if report.GetRecovered() != nil {
		return nil, invalidBackingChangeCompletion()
	}
	observed, err := executionplan.DecodeMySQLCandidateStartedReport(report)
	if err != nil {
		return nil, err
	}
	proof, err := owner.MySQLCandidateEnabledCheckpoint(ctx, authorization, MySQLCandidateEnabledCheckpointRequest{
		Attempt: report.GetIntent().GetAttempt(),
		Observation: native.MySQLCandidateEnabledRequest{
			Grant: observed.Intent.Grant, GrantRevision: observed.Intent.GrantRevision,
			DispatchRevision: observed.DispatchRevision, ObservedAt: observed.ObservedAt,
			Started: native.MySQLStartedCandidateObservation{
				Prepared: observed.Intent.Candidate, StartedAt: observed.StartedAt,
				Network: observed.Network, EndpointID: observed.EndpointID, Address: observed.Address,
			},
		},
	})
	if err != nil {
		return nil, err
	}
	return executionplan.EncodeMySQLCandidateStartedAck(report, proof.Receipt, proof.Revision)
}
