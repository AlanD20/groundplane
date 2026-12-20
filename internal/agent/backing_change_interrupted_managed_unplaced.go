package agent

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (exchange *nativeExchange) requireManagedPostgresStorageCustody(
	ctx context.Context,
	scope *agentpb.BackingChangePostgresInterruptedCandidateCleanupScope,
	shutdownRevision, transferRevision, placementRevision int64,
	storage backingchange.PostgresStorageIdentity,
	observedAt time.Time,
) (int64, backingchange.PostgresStorageIdentity, error) {
	request, err := executionplan.EncodeInterruptedManagedPostgresStorageRetirementRequest(
		scope,
		shutdownRevision,
		transferRevision,
		placementRevision,
		storage,
		observedAt,
	)
	if err != nil {
		return 0, backingchange.PostgresStorageIdentity{}, err
	}
	kind, key, err := managedPostgresStorageRetirementKey(request)
	if err != nil {
		return 0, backingchange.PostgresStorageIdentity{}, err
	}
	reply, err := exchange.request(
		ctx,
		&agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeManagedPostgresStorageRetirementRequest{
			BackingChangeManagedPostgresStorageRetirementRequest: request,
		}},
		scope.GetForward(),
		kind,
		key,
	)
	if err != nil {
		return 0, backingchange.PostgresStorageIdentity{}, err
	}
	return executionplan.OpenInterruptedManagedPostgresStorageRetirementAck(
		reply.GetBackingChangeManagedPostgresStorageRetirementAck(),
		request,
		exchange.identity,
	)
}

func managedPostgresStorageRetirementKey(
	request *agentpb.BackingChangeManagedPostgresStorageRetirementRequest,
) (string, string, error) {
	return backingChangeProofResponseKey(false, request.GetTransferRevision(), request, "",
		executionplan.InterruptedManagedPostgresStorageRetirementExchangeKind)
}

func managedPostgresStorageRetirementResponseRoute(ack *agentpb.BackingChangeManagedPostgresStorageRetirementAck,
) (*agentpb.WorkAttemptIdentity, string, string, bool, error) {
	request := ack.GetAccepted()
	scope := request.GetScope()
	replacement := workexecution.Identity{Executor: workexecution.Agent, HostID: scope.GetReplacementHostId(),
		AgentID: scope.GetReplacementAgentId(), Generation: scope.GetReplacementGeneration()}
	if _, _, err := executionplan.OpenInterruptedManagedPostgresStorageRetirementAck(ack, request, replacement); err != nil {
		return nil, "", "", true, err
	}
	kind, key, err := managedPostgresStorageRetirementKey(request)
	return scope.GetForward(), kind, key, true, err
}
