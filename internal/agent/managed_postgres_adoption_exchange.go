package agent

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

const (
	managedPostgresAdoptionStartKind = executionplan.ManagedPostgresAdoptionStartExchangeKind
	managedPostgresAdoptionFenceKind = executionplan.ManagedPostgresAdoptionFenceExchangeKind
)

func (exchange *nativeExchange) startManagedPostgresAdoption(
	ctx context.Context,
	attempt workexecution.Attempt,
) (time.Time, error) {
	if exchange.remote && time.Until(attempt.AssignedAt) > maximumNativeStartLead {
		return time.Time{}, nativeStartTimeUnavailable()
	}
	request, err := executionplan.EncodeManagedPostgresAdoptionStart(attempt)
	if err != nil {
		return time.Time{}, err
	}
	reply, err := exchange.request(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_ManagedPostgresAdoptionStartRequest{
			ManagedPostgresAdoptionStartRequest: request,
		}},
		request.GetAttempt(),
		managedPostgresAdoptionStartKind,
		"",
	)
	if err != nil {
		return time.Time{}, err
	}
	ack, err := executionplan.OpenManagedPostgresAdoptionStartAck(reply.GetManagedPostgresAdoptionStartAck(), request)
	if err != nil {
		return time.Time{}, err
	}
	started, reconcile, err := workexecution.DecodeAgentStartAck(ack, attempt)
	if err != nil {
		return time.Time{}, err
	}
	if attempt.Direction == workexecution.Forward && (reconcile || ack.GetCheckpointSequence() != 0) {
		return time.Time{}, invalidManagedPostgresAdoptionWorker()
	}
	return started, nil
}

func (exchange *nativeExchange) admitManagedPostgresAdoptionFence(
	ctx context.Context,
	attempt workexecution.Attempt,
	action composehelper.ManagedPostgresAdoptionFenceAction,
) (composehelper.ManagedPostgresAdoptionFenceGrant, error) {
	var zero composehelper.ManagedPostgresAdoptionFenceGrant
	request, err := executionplan.EncodeManagedPostgresAdoptionFenceAction(
		attempt,
		executionplan.ManagedPostgresAdoptionFenceAction{
			AttemptID: action.AttemptID, WorkInput: action.WorkInput, Approved: action.Approved,
			Action: executionplan.ManagedPostgresAdoptionFenceActionKind(
				action.Action,
			), Target: action.Target, Storage: action.Storage,
			ConsumerDockerID: action.ConsumerDockerID, EndpointID: action.EndpointID, PreviousRevision: action.PreviousRevision,
		},
	)
	if err != nil {
		return zero, err
	}
	reply, err := exchange.requestManagedPostgresAdoptionFence(ctx, request)
	if err != nil {
		return zero, err
	}
	grant, err := executionplan.OpenManagedPostgresAdoptionFenceGrant(reply, request)
	if err != nil {
		return zero, err
	}
	return composehelper.ManagedPostgresAdoptionFenceGrant{
		Action: action, Revision: grant.Revision, AdmittedAt: grant.AdmittedAt, ExpiresAt: grant.ExpiresAt, Fresh: grant.Fresh,
	}, nil
}

func (exchange *nativeExchange) recordManagedPostgresAdoptionFence(
	ctx context.Context,
	attempt workexecution.Attempt,
	report executionplan.ManagedPostgresAdoptionFenceReport,
) (workexecution.Input, int64, error) {
	request, err := executionplan.EncodeManagedPostgresAdoptionFenceReport(attempt, report)
	if err != nil {
		return workexecution.Input{}, 0, err
	}
	reply, err := exchange.requestManagedPostgresAdoptionFence(ctx, request)
	if err != nil {
		return workexecution.Input{}, 0, err
	}
	return executionplan.OpenManagedPostgresAdoptionFenceReceipt(reply, request)
}

func (exchange *nativeExchange) requestManagedPostgresAdoptionFence(
	ctx context.Context,
	request *agentpb.ManagedPostgresAdoptionFenceRequest,
) (*agentpb.ManagedPostgresAdoptionFenceReply, error) {
	kind, route, err := backingChangeProofResponseKey(false, 0, request, "", managedPostgresAdoptionFenceKind)
	if err != nil {
		return nil, err
	}
	reply, err := exchange.request(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_ManagedPostgresAdoptionFenceRequest{
			ManagedPostgresAdoptionFenceRequest: request,
		}},
		request.GetAttempt(),
		kind,
		route,
	)
	if err != nil {
		return nil, err
	}
	return reply.GetManagedPostgresAdoptionFenceReply(), nil
}

func managedPostgresAdoptionResponseRoute(message *agentpb.ControllerMessage,
) (*agentpb.WorkAttemptIdentity, string, string, bool, error) {
	if reply := message.GetManagedPostgresAdoptionRuntimeReply(); reply != nil {
		request := reply.GetAccepted()
		kind, route, err := backingChangeProofResponseKey(false, 0, request, "", managedPostgresAdoptionRuntimeKind)
		return request.GetAttempt(), kind, route, true, err
	}
	if ack := message.GetManagedPostgresAdoptionStartAck(); ack != nil {
		return ack.GetStart().GetAttempt(), managedPostgresAdoptionStartKind, "", true, nil
	}
	if reply := message.GetManagedPostgresAdoptionFenceReply(); reply != nil {
		request := reply.GetAccepted()
		kind, route, err := backingChangeProofResponseKey(false, 0, request, "", managedPostgresAdoptionFenceKind)
		return request.GetAttempt(), kind, route, true, err
	}
	return nil, "", "", false, nil
}

func validateManagedPostgresAdoptionNativeRequest(
	message *agentpb.AgentMessage,
	attempt *agentpb.WorkAttemptIdentity,
	authenticated workexecution.Identity,
) (bool, error) {
	if request := message.GetManagedPostgresAdoptionRuntimeRequest(); request != nil {
		var err error
		if request.GetAttempt().GetDirection() == agentpb.WorkDirection_WORK_DIRECTION_RECOVERY {
			_, err = executionplan.OpenManagedPostgresAdoptionCompensationRequest(request, authenticated)
		} else if len(request.GetCompletion()) > 0 {
			var proof executionplan.ManagedPostgresAdoptionCompletion
			_, proof, err = executionplan.OpenManagedPostgresAdoptionCompletion(request, authenticated)
			clear(proof.EnvoyReadback)
		} else {
			_, _, _, err = executionplan.OpenManagedPostgresAdoptionRuntimeRequest(request, authenticated)
		}
		if err != nil || !proto.Equal(request.GetAttempt(), attempt) {
			return true, invalidManagedPostgresAdoptionWorker()
		}
		return true, nil
	}
	if request := message.GetManagedPostgresAdoptionStartRequest(); request != nil {
		_, err := executionplan.OpenManagedPostgresAdoptionStart(request, authenticated)
		if err != nil || !proto.Equal(request.GetAttempt(), attempt) {
			return true, invalidManagedPostgresAdoptionWorker()
		}
		return true, nil
	}
	if request := message.GetManagedPostgresAdoptionFenceRequest(); request != nil {
		var err error
		if len(request.GetAction()) != 0 {
			_, _, err = executionplan.OpenManagedPostgresAdoptionFenceAction(request, authenticated)
		} else {
			_, _, err = executionplan.OpenManagedPostgresAdoptionFenceReport(request, authenticated)
		}
		if err != nil || !proto.Equal(request.GetAttempt(), attempt) {
			return true, invalidManagedPostgresAdoptionWorker()
		}
		return true, nil
	}
	return false, nil
}
