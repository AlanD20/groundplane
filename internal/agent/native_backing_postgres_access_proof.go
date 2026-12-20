package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const postgresCandidateProofKind = "postgres_candidate_access_proof"

func (exchange *nativeExchange) postgresCandidateAccessProof(ctx context.Context, started workexecution.Attempt,
	effect backingchange.Effect, revision int64, observation executionplan.PostgresRecoveryObservation,
	proof *postgrescandidateaccess.Proof,
) (*postgrescandidateaccess.Proof, error) {
	launch, err := backingChangeCandidateScope(ctx, started, effect, revision)
	if err != nil {
		return nil, err
	}
	candidate := &agentpb.BackingChangePostgresAccessReviewRequest{
		Scope:                      launch,
		CandidateContainerId:       observation.ContainerID,
		CandidateStartedAtUnixNano: observation.StartedAt.UnixNano(),
	}
	request := &agentpb.BackingChangePostgresAccessProofRequest{Candidate: candidate}
	if proof == nil {
		request.Action = &agentpb.BackingChangePostgresAccessProofRequest_Lookup{Lookup: true}
	} else {
		raw, err := postgrescandidateaccess.EncodeProof(*proof, candidate)
		if err != nil {
			return nil, err
		}
		request.Action = &agentpb.BackingChangePostgresAccessProofRequest_Record{Record: raw}
	}
	route, err := postgrescandidateaccess.AccessProofRequestRoute(request)
	if err != nil {
		return nil, err
	}
	bounded, cancel := context.WithDeadline(ctx, started.Deadline)
	defer cancel()
	response, err := exchange.request(
		bounded,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangePostgresAccessProofRequest{
			BackingChangePostgresAccessProofRequest: request,
		}},
		launch.GetAttempt(),
		postgresCandidateProofKind,
		route,
	)
	if err != nil {
		return nil, err
	}
	ack := response.GetBackingChangePostgresAccessProofAck()
	if !proto.Equal(ack.GetRequest(), request) {
		return nil, invalidPostgresCandidatePassword()
	}
	if proof == nil && len(ack.GetProof()) == 0 && ack.GetProofRevision() == 0 {
		return nil, nil
	}
	saved, err := postgrescandidateaccess.OpenProof(ack.GetProof(), candidate)
	if err != nil || ack.GetProofRevision() <= revision || proof != nil && saved != *proof {
		return nil, invalidPostgresCandidatePassword()
	}
	return &saved, nil
}
