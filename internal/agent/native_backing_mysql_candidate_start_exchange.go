package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (exchange *nativeExchange) mySQLCandidateStartAuthority() backingfence.MySQLCandidateStartAuthority {
	return backingfence.MySQLCandidateStartAuthority{
		Lookup: func(ctx context.Context, intent backingfence.MySQLCandidateStartIntent) (*backingfence.MySQLCandidateStartAdmission, error) {
			proof, err := exchange.exchangeMySQLCandidateStart(ctx, executionplan.MySQLCandidateStartLookup, intent)
			if err != nil || proof == nil {
				return nil, err
			}
			return &backingfence.MySQLCandidateStartAdmission{
				Intent:     intent,
				Revision:   proof.Revision,
				AdmittedAt: proof.AdmittedAt,
			}, nil
		},
		Admit: func(ctx context.Context, intent backingfence.MySQLCandidateStartIntent) (backingfence.MySQLCandidateStartAdmission, bool, error) {
			proof, err := exchange.exchangeMySQLCandidateStart(ctx, executionplan.MySQLCandidateStartAdmit, intent)
			if err != nil {
				return backingfence.MySQLCandidateStartAdmission{}, false, err
			}
			if proof == nil {
				return backingfence.MySQLCandidateStartAdmission{}, false, invalidDirectMySQLCandidate()
			}
			return backingfence.MySQLCandidateStartAdmission{
				Intent:     intent,
				Revision:   proof.Revision,
				AdmittedAt: proof.AdmittedAt,
			}, proof.MayDispatch, nil
		},
	}
}

func (exchange *nativeExchange) exchangeMySQLCandidateStart(
	ctx context.Context,
	action agentpb.BackingChangeMySQLCandidateStartAction,
	intent backingfence.MySQLCandidateStartIntent,
) (*executionplan.MySQLCandidateStartWireProof, error) {
	if exchange == nil || ctx == nil || intent.Attempt.Executor != exchange.identity {
		return nil, invalidDirectMySQLCandidate()
	}
	request, err := executionplan.EncodeMySQLCandidateStartRequest(
		intent.Attempt,
		action,
		executionplan.MySQLCandidateStartWireIntent{
			Grant: intent.Grant, GrantRevision: intent.GrantRevision, FinalDataProof: intent.FinalDataProof, Candidate: intent.Candidate,
		},
	)
	if err != nil {
		return nil, err
	}
	route, err := executionplan.MySQLCandidateStartRequestRoute(request)
	if err != nil {
		return nil, err
	}
	kind, err := executionplan.MySQLCandidateStartExchangeKind(action)
	if err != nil {
		return nil, err
	}
	response, err := exchange.request(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeMysqlCandidateStart{
			BackingChangeMysqlCandidateStart: request,
		}},
		request.GetAttempt(),
		kind,
		route,
	)
	if err != nil {
		return nil, err
	}
	return executionplan.DecodeMySQLCandidateStartAck(response.GetBackingChangeMysqlCandidateStartAck(), request)
}
