package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const mysqlHandoffKind = "backing_change_mysql_handoff"

func (exchange *nativeExchange) mySQLHandoffCheckpoint(ctx context.Context, attempt workexecution.Attempt,
	effect backingchange.Effect, revision int64, stage agentpb.BackingChangeMySQLHandoffStage,
	observation *agentpb.BackingChangeMySQLHandoffObservation,
) (*agentpb.BackingChangeMySQLHandoffObservation, error) {
	scope, err := backingChangeCandidateScope(ctx, attempt, effect, revision)
	if err != nil {
		return nil, err
	}
	if scope.GetEffectSequence() != 1 || attempt.FinishedAt != nil {
		return nil, invalidMySQLHandoffReply()
	}
	lookup := observation == nil
	request := &agentpb.BackingChangeMySQLHandoffRequest{Scope: scope, Stage: stage}
	if lookup {
		request.Action = &agentpb.BackingChangeMySQLHandoffRequest_Lookup{Lookup: true}
	} else {
		request.Action = &agentpb.BackingChangeMySQLHandoffRequest_Record{Record: observation}
	}
	route, err := executionplan.MySQLHandoffRoute(lookup, revision, stage, observation)
	if err != nil {
		return nil, err
	}
	response, err := exchange.request(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeMysqlHandoffRequest{
			BackingChangeMysqlHandoffRequest: request,
		}},
		scope.GetAttempt(),
		mysqlHandoffKind,
		route,
	)
	if err != nil {
		return nil, err
	}
	return response.GetBackingChangeMysqlHandoffAck().GetObservation(), nil
}

func mySQLHandoffAckRoute(ack *agentpb.BackingChangeMySQLHandoffAck) (string, error) {
	observation := ack.GetObservation()
	if observation == nil {
		if !ack.GetLookup() || ack.GetObservationRevision() != 0 {
			return "", invalidMySQLHandoffReply()
		}
	} else {
		if ack.GetObservationRevision() <= ack.GetGrantRevision() {
			return "", invalidMySQLHandoffReply()
		}
		if _, err := executionplan.MySQLHandoffEvidence(ack.GetStage(), observation); err != nil {
			return "", err
		}
	}
	return executionplan.MySQLHandoffRoute(ack.GetLookup(), ack.GetGrantRevision(), ack.GetStage(), observation)
}

func invalidMySQLHandoffReply() error {
	return errs.New(errs.KindStateConflict, "MySQL handoff checkpoint differs from its pending grant or evidence")
}
