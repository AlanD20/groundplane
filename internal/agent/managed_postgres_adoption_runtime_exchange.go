package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

const managedPostgresAdoptionRuntimeKind = executionplan.ManagedPostgresAdoptionRuntimeExchangeKind

func (exchange *nativeExchange) admitManagedPostgresAdoptionRuntime(ctx context.Context, attempt workexecution.Attempt,
	action executionplan.ManagedPostgresAdoptionRuntimeAction,
) (executionplan.ManagedPostgresAdoptionRuntimeGrant, error) {
	var zero executionplan.ManagedPostgresAdoptionRuntimeGrant
	request, err := executionplan.EncodeManagedPostgresAdoptionRuntimeAction(attempt, action)
	if err != nil {
		return zero, err
	}
	reply, err := exchange.requestManagedPostgresAdoptionRuntime(ctx, request)
	if err != nil {
		return zero, err
	}
	return executionplan.OpenManagedPostgresAdoptionRuntimeGrant(reply, request)
}

func (exchange *nativeExchange) recordManagedPostgresAdoptionRuntime(ctx context.Context, attempt workexecution.Attempt,
	report executionplan.ManagedPostgresAdoptionRuntimeReport,
) (workexecution.Input, int64, error) {
	request, err := executionplan.EncodeManagedPostgresAdoptionRuntimeReport(attempt, report)
	if err != nil {
		return workexecution.Input{}, 0, err
	}
	reply, err := exchange.requestManagedPostgresAdoptionRuntime(ctx, request)
	if err != nil {
		return workexecution.Input{}, 0, err
	}
	return executionplan.OpenManagedPostgresAdoptionRuntimeReceipt(reply, request)
}

func (exchange *nativeExchange) requestManagedPostgresAdoptionRuntime(ctx context.Context,
	request *agentpb.ManagedPostgresAdoptionRuntimeRequest,
) (*agentpb.ManagedPostgresAdoptionRuntimeReply, error) {
	kind, route, err := backingChangeProofResponseKey(false, 0, request, "", managedPostgresAdoptionRuntimeKind)
	if err != nil {
		return nil, err
	}
	reply, err := exchange.request(ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_ManagedPostgresAdoptionRuntimeRequest{
			ManagedPostgresAdoptionRuntimeRequest: request,
		}}, request.GetAttempt(), kind, route)
	if err != nil {
		return nil, err
	}
	return reply.GetManagedPostgresAdoptionRuntimeReply(), nil
}

func (exchange *nativeExchange) completeManagedPostgresAdoptionRuntime(
	ctx context.Context,
	attempt workexecution.Attempt,
	proof executionplan.ManagedPostgresAdoptionCompletion,
) error {
	request, err := executionplan.EncodeManagedPostgresAdoptionCompletion(attempt, proof)
	if err != nil {
		return err
	}
	defer clear(request.GetCompletion())
	reply, err := exchange.requestManagedPostgresAdoptionRuntime(ctx, request)
	if err != nil {
		return err
	}
	return executionplan.OpenManagedPostgresAdoptionCompletionReceipt(reply, request)
}
