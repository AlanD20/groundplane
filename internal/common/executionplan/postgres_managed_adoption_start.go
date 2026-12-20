package executionplan

import (
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func EncodeManagedPostgresAdoptionStart(
	attempt workexecution.Attempt,
) (*agentpb.ManagedPostgresAdoptionStartRequest, error) {
	wire, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		return nil, invalidManagedPostgresAdoptionPlan()
	}
	return &agentpb.ManagedPostgresAdoptionStartRequest{Attempt: wire}, nil
}

func OpenManagedPostgresAdoptionStart(wire *agentpb.ManagedPostgresAdoptionStartRequest,
	actor workexecution.Identity,
) (workexecution.Attempt, error) {
	if wire == nil || RejectUnknown(wire) != nil {
		return workexecution.Attempt{}, invalidManagedPostgresAdoptionPlan()
	}
	attempt, err := workexecution.DecodeAgentAttempt(wire.GetAttempt(), actor)
	if err != nil {
		return workexecution.Attempt{}, invalidManagedPostgresAdoptionPlan()
	}
	return attempt, nil
}

func EncodeManagedPostgresAdoptionStartAck(
	ack *agentpb.WorkStartAck,
) (*agentpb.ManagedPostgresAdoptionStartAck, error) {
	if !validManagedPostgresAdoptionStartAck(ack) {
		return nil, invalidManagedPostgresAdoptionPlan()
	}
	return &agentpb.ManagedPostgresAdoptionStartAck{Start: proto.CloneOf(ack)}, nil
}

func OpenManagedPostgresAdoptionStartAck(wire *agentpb.ManagedPostgresAdoptionStartAck,
	request *agentpb.ManagedPostgresAdoptionStartRequest,
) (*agentpb.WorkStartAck, error) {
	started := wire.GetStart()
	if wire == nil || request == nil || RejectUnknown(wire) != nil || RejectUnknown(request) != nil ||
		!validManagedPostgresAdoptionStartAck(started) || !proto.Equal(request.GetAttempt(), started.GetAttempt()) {
		return nil, invalidManagedPostgresAdoptionPlan()
	}
	return proto.CloneOf(started), nil
}

func validManagedPostgresAdoptionStartAck(ack *agentpb.WorkStartAck) bool {
	if ack == nil || ack.GetStartedAt() == nil || ack.GetStartedAt().CheckValid() != nil ||
		RejectUnknown(ack) != nil || ack.GetRestoredPrivateEdgePruneCompletion() != nil ||
		!ack.GetReconcile() && ack.GetCheckpointSequence() != 0 {
		return false
	}
	attempt, err := workexecution.DecodeAgentAttempt(ack.GetAttempt(), managedAdoptionWireIdentity(ack.GetAttempt()))
	started := ack.GetStartedAt().AsTime()
	return err == nil &&
		!started.Before(attempt.AssignedAt) && started.Before(attempt.Deadline)
}

func managedAdoptionWireIdentity(wire *agentpb.WorkAttemptIdentity) workexecution.Identity {
	return workexecution.Identity{Executor: workexecution.Agent, HostID: wire.GetHostId(),
		AgentID: wire.GetAgentId(), Generation: wire.GetExecutorGeneration()}
}
