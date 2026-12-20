package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func (owner *InstanceRestoreWork) recordInterruptedPostgresWriterFenceCutoff(ctx context.Context,
	actor workexecution.Identity, session []keyvalue.Condition,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	claimed, report, err := executionplan.DecodePostgresReplicationWriterFenceCutoffRequest(request, actor)
	if err != nil {
		return nil, err
	}
	forward := claimed.Forward
	view, err := owner.queue.ReadResume(ctx, forward.TaskID, forward.WorkItemID, forward.ID, forward.Executor)
	if err != nil {
		return nil, err
	}
	ref, revision, now := backingChangeAttemptRef(forward), view.Work.ReadRevision, time.Now().UTC()
	if view.Checkpoint.Record != nil && view.Checkpoint.Record.Sequence == 3 {
		scope, err := owner.changes.ReadInterruptedPostgresReplicationWriterFence(
			ctx, ref, revision, actor, now, owner.readInterruptedPostgresReplicationWriterFenceAuthority,
		)
		if err != nil {
			return nil, err
		}
		delivery, err := encodeInterruptedPostgresWriterFenceDelivery(scope, true)
		if err != nil {
			return nil, err
		}
		if !proto.Equal(delivery.GetScope(), request.GetScope()) {
			return nil, errs.New(errs.KindStateConflict, "PostgreSQL interrupted WAL cutoff scope changed")
		}
	}
	prepared, err := owner.changes.PrepareInterruptedPostgresReplicationCutoff(
		ctx, ref, revision, actor, report, now, owner.readInterruptedPostgresReplicationWriterFenceAuthority,
	)
	if err != nil {
		return nil, err
	}
	committed, err := owner.changes.CommitInterruptedPostgresReplicationCutoff(ctx, prepared, session)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodePostgresReplicationBridgeRetirementReply(
		request,
		executionplan.PostgresReplicationBridgeRetirementResult{
			WriterFenceRecoveryCutoff: &prepared.Report, Revision: committed, Evidence: prepared.Evidence,
		},
	)
}
