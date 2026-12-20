package backingservices

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/etcd/agentregistration"
	native "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (owner *InstanceRestoreWork) MySQLCandidateStart(
	ctx context.Context,
	authorization agentregistration.WorkAuthorization,
	request *agentpb.BackingChangeMySQLCandidateStartRequest,
) (*agentpb.BackingChangeMySQLCandidateStartAck, error) {
	intent, err := executionplan.DecodeMySQLCandidateStartRequest(request)
	if err != nil {
		return nil, err
	}
	action := LookupMySQLCandidateStart
	if request.GetAction() == executionplan.MySQLCandidateStartAdmit {
		action = AdmitMySQLCandidateStart
	}
	proof, err := owner.MySQLCandidateStartCheckpoint(ctx, authorization, MySQLCandidateStartCheckpointRequest{
		Attempt: request.GetAttempt(), Action: action,
		Intent: native.MySQLCandidateStartRequest{
			Grant: intent.Grant, GrantRevision: intent.GrantRevision, FinalDataProof: intent.FinalDataProof, Candidate: intent.Candidate,
		},
	})
	if err != nil {
		return nil, err
	}
	return executionplan.EncodeMySQLCandidateStartAck(request, (*executionplan.MySQLCandidateStartWireProof)(proof))
}
