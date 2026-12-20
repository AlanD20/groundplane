package agent

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/agent/backupruntime"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func (workers *executionWorkers) continueInterruptedManagedPostgresFenceShutdown(
	ctx context.Context,
	session *backingChangeSession,
	wire *agentpb.BackingChangeManagedPostgresFenceInterruptedScope,
	scope executionplan.InterruptedManagedPostgresFenceScope,
	assignment *agentpb.BackingChangeAssignment,
	bound executionplan.BoundBackingChange,
) (*agentpb.BackingChangeManagedPostgresFenceInterruptedDelivery, error) {
	var readback *agentpb.BackingChangeManagedPostgresFenceInterruptedDelivery
	err := backupruntime.ContinueInterruptedManagedPostgresFenceShutdown(
		ctx,
		session.rollback,
		scope,
		bound,
		assignment.GetRuntimeInput(),
		session.volumeRoot,
		func(ctx context.Context, observedAt time.Time) (bool, executionplan.InterruptedManagedPostgresFenceScope, error) {
			var zero executionplan.InterruptedManagedPostgresFenceScope
			request, err := executionplan.EncodeInterruptedManagedPostgresFenceShutdownRequest(wire, observedAt)
			if err != nil {
				return false, zero, err
			}
			kind, key, err := interruptedManagedPostgresFenceShutdownKey(request)
			if err != nil {
				return false, zero, err
			}
			reply, err := session.native.request(
				ctx,
				&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeManagedPostgresFenceShutdownRequest{
					BackingChangeManagedPostgresFenceShutdownRequest: request,
				}},
				wire.GetForward(),
				kind,
				key,
			)
			if err != nil {
				return false, zero, err
			}
			ack := reply.GetBackingChangeManagedPostgresFenceShutdownAck()
			defer executionplan.ClearInterruptedManagedPostgresFenceShutdownAck(ack)
			fresh, next, err := executionplan.OpenInterruptedManagedPostgresFenceShutdownAck(
				ack,
				request,
				workers.identity,
			)
			if err != nil {
				return false, zero, err
			}
			admitted, _, exact, err := executionplan.OpenInterruptedManagedPostgresFenceDelivery(next, workers.identity)
			if err != nil || !sameInterruptedManagedPostgresFenceAssignment(bound, exact) {
				return false, zero, invalidManagedPostgresOriginalRecovery()
			}
			readback = proto.CloneOf(next)
			return fresh, admitted, nil
		},
	)
	return readback, err
}

func sameInterruptedManagedPostgresFenceAssignment(left, right executionplan.BoundBackingChange) bool {
	return sameManagedPostgresRestartAttempt(left.Attempt, right.Attempt) &&
		left.Cutover.Plan == right.Cutover.Plan && len(left.Cutover.Receipts) == 1 && len(right.Cutover.Receipts) == 1 &&
		left.Cutover.Receipts[0] == right.Cutover.Receipts[0] && left.Cutover.Pending != nil && right.Cutover.Pending != nil &&
		*left.Cutover.Pending == *right.Cutover.Pending && left.PendingGrantRevision == right.PendingGrantRevision &&
		left.ManagedEndpointInput == right.ManagedEndpointInput &&
		left.ManagedPredecessor != nil && right.ManagedPredecessor != nil && *left.ManagedPredecessor == *right.ManagedPredecessor &&
		left.VerifiedPostgresCandidate != nil && right.VerifiedPostgresCandidate != nil &&
		*left.VerifiedPostgresCandidate == *right.VerifiedPostgresCandidate
}

func interruptedManagedPostgresFenceShutdownKey(
	request *agentpb.BackingChangeManagedPostgresFenceShutdownRequest,
) (string, string, error) {
	return backingChangeProofResponseKey(false, request.GetScope().GetDisableRevision(), request, "",
		executionplan.InterruptedManagedPostgresFenceShutdownExchangeKind)
}

func interruptedManagedPostgresFenceShutdownResponseRoute(message *agentpb.ControllerMessage,
) (*agentpb.WorkAttemptIdentity, string, string, bool, error) {
	ack := message.GetBackingChangeManagedPostgresFenceShutdownAck()
	if ack == nil {
		return nil, "", "", false, nil
	}
	request := ack.GetAccepted()
	scope := request.GetScope()
	replacement := workexecution.Identity{Executor: workexecution.Agent, HostID: scope.GetReplacementHostId(),
		AgentID: scope.GetReplacementAgentId(), Generation: scope.GetReplacementGeneration()}
	if _, _, err := executionplan.OpenInterruptedManagedPostgresFenceShutdownAck(ack, request, replacement); err != nil {
		executionplan.ClearInterruptedManagedPostgresFenceShutdownAck(ack)
		return nil, "", "", true, err
	}
	kind, key, err := interruptedManagedPostgresFenceShutdownKey(request)
	return scope.GetForward(), kind, key, true, err
}
