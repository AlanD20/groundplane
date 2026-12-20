package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const (
	mysqlDormantLookupKind = "backing_change_mysql_dormant_lookup"
	mysqlDormantRecordKind = "backing_change_mysql_dormant_record"
)

func (exchange *nativeExchange) mySQLDormantCheckpoint(ctx context.Context, attempt workexecution.Attempt,
	effect backingchange.Effect, revision int64, observation *executionplan.DormantBackingCandidate,
) (*executionplan.DormantBackingCandidate, error) {
	scope, err := backingChangeCandidateScope(ctx, attempt, effect, revision)
	if err != nil {
		return nil, err
	}
	if scope.GetEffectSequence() != 1 || attempt.FinishedAt != nil {
		return nil, invalidMySQLHandoffReply()
	}
	request := &agentpb.BackingChangeMySQLDormantRequest{Scope: scope}
	var wire *agentpb.BackingChangeDormantCandidate
	if observation == nil {
		request.Action = &agentpb.BackingChangeMySQLDormantRequest_Lookup{Lookup: true}
	} else {
		if !mySQLDormantMatchesEffect(*observation, effect) {
			return nil, invalidMySQLHandoffReply()
		}
		wire = executionplan.EncodeDormantBackingCandidate(*observation)
		request.Action = &agentpb.BackingChangeMySQLDormantRequest_Record{Record: wire}
	}
	kind, route, err := backingChangeProofResponseKey(
		observation == nil,
		revision,
		wire,
		mysqlDormantLookupKind,
		mysqlDormantRecordKind,
	)
	if err != nil {
		return nil, err
	}
	response, err := exchange.request(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeMysqlDormantRequest{
			BackingChangeMysqlDormantRequest: request,
		}},
		scope.GetAttempt(),
		kind,
		route,
	)
	if err != nil {
		return nil, err
	}
	ack := response.GetBackingChangeMysqlDormantAck()
	if ack.GetObservation() == nil && observation == nil {
		return nil, nil
	}
	candidate, err := executionplan.DecodeDormantBackingCandidate(ack.GetObservation())
	if err != nil || !mySQLDormantMatchesEffect(candidate, effect) ||
		(observation != nil && candidate != *observation) {
		return nil, invalidMySQLHandoffReply()
	}
	return &candidate, nil
}

func mySQLDormantMatchesEffect(candidate executionplan.DormantBackingCandidate, effect backingchange.Effect) bool {
	return effect.Step == backingchange.VerifyCandidate && effect.Sequence == 1 &&
		candidate.Input == effect.CandidateInput && candidate.DataVolumeID == effect.Target.VolumeID
}

func mySQLDormantAckRoute(ack *agentpb.BackingChangeMySQLDormantAck) (kind, key string, err error) {
	observation := ack.GetObservation()
	if executionplan.RejectUnknown(ack) != nil ||
		observation == nil && (!ack.GetLookup() || ack.GetObservationRevision() != 0) {
		return "", "", invalidMySQLHandoffReply()
	}
	if observation != nil {
		if _, err := executionplan.DecodeDormantBackingCandidate(observation); err != nil ||
			ack.GetObservationRevision() <= ack.GetGrantRevision() {
			return "", "", invalidMySQLHandoffReply()
		}
	}
	return backingChangeProofResponseKey(
		ack.GetLookup(),
		ack.GetGrantRevision(),
		observation,
		mysqlDormantLookupKind,
		mysqlDormantRecordKind,
	)
}
