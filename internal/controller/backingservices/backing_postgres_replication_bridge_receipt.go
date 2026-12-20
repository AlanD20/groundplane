package backingservices

import (
	"context"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	native "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (owner *InstanceRestoreWork) publishPostgresReplicationBridgeReceipt(
	ctx context.Context,
	session []keyvalue.Condition,
	ref native.AttemptRef,
	readRevision int64,
	wire *agentpb.BackingChangePostgresReplicationBridgeRequest,
	request executionplan.PostgresReplicationBridgeRequest,
	actionRevision int64,
	at time.Time,
) (*agentpb.BackingChangePostgresReplicationBridgeReply, error) {
	var ack executionplan.PostgresReplicationBridgeAcknowledgment
	switch request.Action {
	case change.PostgresReplicationBridgeCreate:
		prepared, err := owner.changes.PreparePostgresReplicationPrivateBridgeCreated(ctx, ref, readRevision,
			request.Scope.VerifyCandidateRevision, request.Receipt.Created, at)
		if err != nil {
			return nil, err
		}
		revision, err := commitPostgresReplicationBridgeReceipt(
			ctx,
			owner,
			session,
			request.Mode,
			actionRevision,
			prepared,
		)
		if err != nil {
			return nil, err
		}
		ack = executionplan.PostgresReplicationBridgeAcknowledgment{
			Receipt:         executionplan.PostgresReplicationBridgeReceipt{Created: &prepared.Receipt},
			ReceiptRevision: revision,
			Evidence:        prepared.Evidence,
			RecordedAt:      prepared.RecordedAt,
		}
	case change.PostgresReplicationBridgeAttach:
		prepared, err := owner.changes.PreparePostgresReplicationPrivateBridgeAttached(ctx, ref, readRevision,
			request.Scope.VerifyCandidateRevision, request.Receipt.Attached, at)
		if err != nil {
			return nil, err
		}
		revision, err := commitPostgresReplicationBridgeReceipt(
			ctx,
			owner,
			session,
			request.Mode,
			actionRevision,
			prepared,
		)
		if err != nil {
			return nil, err
		}
		ack = executionplan.PostgresReplicationBridgeAcknowledgment{
			Receipt:         executionplan.PostgresReplicationBridgeReceipt{Attached: &prepared.Receipt},
			ReceiptRevision: revision,
			Evidence:        prepared.Evidence,
			RecordedAt:      prepared.RecordedAt,
		}
	default:
		return nil, invalidPostgresReplicationBridgeCheckpoint()
	}
	return executionplan.EncodePostgresReplicationBridgeReceiptAck(wire, ack)
}

func commitPostgresReplicationBridgeReceipt[T comparable](
	ctx context.Context,
	owner *InstanceRestoreWork,
	session []keyvalue.Condition,
	mode executionplan.PostgresReplicationBridgeMode,
	actionRevision int64,
	prepared native.PreparedPostgresReplicationPrivateBridgeReceipt[T],
) (int64, error) {
	if len(session) == 0 || actionRevision <= 0 || prepared.Evidence.Validate() != nil ||
		mode != executionplan.PostgresReplicationBridgeReport &&
			mode != executionplan.PostgresReplicationBridgeReceiptLookup ||
		!validPostgresReplicationBridgeReceiptChange(mode, actionRevision, prepared) {
		keyvalue.ClearMutationValues(prepared.Change.Mutations)
		return 0, invalidPostgresReplicationBridgeCheckpoint()
	}
	return owner.commitInstanceCheckpoint(ctx, prepared.Change, session, actionRevision, prepared.ReplayRevision)
}

func validPostgresReplicationBridgeReceiptChange[T comparable](
	mode executionplan.PostgresReplicationBridgeMode,
	actionRevision int64,
	prepared native.PreparedPostgresReplicationPrivateBridgeReceipt[T],
) bool {
	if len(prepared.Change.Mutations) == 0 {
		return prepared.ReplayRevision > actionRevision
	}
	return mode == executionplan.PostgresReplicationBridgeReport && len(prepared.Change.Mutations) == 1 &&
		prepared.ReplayRevision == 0
}
