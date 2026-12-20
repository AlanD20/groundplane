package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	native "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func (owner *InstanceRestoreWork) prepareInterruptedPostgresVerifyFinalDataDelivery(ctx context.Context,
	ref native.AttemptRef, revision int64, actor workexecution.Identity, session []keyvalue.Condition, now time.Time,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	scope, err := owner.changes.ReadInterruptedPostgresReplicationReplay(ctx, ref, revision, actor, now)
	if kind, _ := errs.KindOf(err); kind == errs.KindStateConflict {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if scope.GrantRevision == 0 {
		prepared, err := owner.changes.PrepareInterruptedPostgresReplicationReplayGrant(ctx, ref, revision, actor, now)
		if err != nil {
			return nil, err
		}
		committed, err := owner.changes.CommitInterruptedPostgresReplicationReplayGrant(ctx, prepared, session)
		if err != nil {
			return nil, err
		}
		scope, err = owner.changes.ReadInterruptedPostgresReplicationReplay(
			ctx,
			ref,
			committed,
			actor,
			time.Now().UTC(),
		)
		if err != nil {
			return nil, err
		}
	}
	if err := owner.changes.ConfirmInterruptedPostgresReplicationReplayDelivery(ctx, scope, session); err != nil {
		return nil, err
	}
	return encodeInterruptedPostgresVerifyFinalDataDelivery(scope)
}

func encodeInterruptedPostgresVerifyFinalDataDelivery(scope native.InterruptedPostgresReplicationReplay,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	wire := interruptedPostgresWriterFenceScope(scope.WriterFence)
	wire.Cutover = scope.Stage
	wire.WriterFenceRecovery.VerifyFinalData = &executionplan.PostgresReplicationVerifyFinalDataRecoveryScope{
		Cutoff: scope.Cutoff.Cutoff, CutoffRevision: scope.CutoffRevision, CutoffEvidence: scope.Cutoff.Reference,
		GrantRevision: scope.GrantRevision, GrantEvidence: scope.GrantEvidence, GrantRecordedAt: scope.GrantRecordedAt,
		RecoveryDrain: scope.WriterFence.RecoveryDrainGrant,
	}
	return executionplan.EncodePostgresReplicationBridgeRetirementDelivery(wire)
}

func (owner *InstanceRestoreWork) recordInterruptedPostgresVerifyFinalData(ctx context.Context,
	actor workexecution.Identity, session []keyvalue.Condition,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	claimed, report, err := executionplan.DecodePostgresReplicationVerifyFinalDataRecoveryRequest(request, actor)
	if err != nil {
		return nil, err
	}
	forward := claimed.Forward
	view, err := owner.queue.ReadResume(ctx, forward.TaskID, forward.WorkItemID, forward.ID, forward.Executor)
	if err != nil {
		return nil, err
	}
	ref, revision, now := backingChangeAttemptRef(forward), view.Work.ReadRevision, time.Now().UTC()
	if view.Checkpoint.Record != nil && view.Checkpoint.Record.Sequence == 5 {
		scope, err := owner.changes.ReadInterruptedPostgresReplicationReplay(ctx, ref, revision, actor, now)
		if err != nil {
			return nil, err
		}
		delivery, err := encodeInterruptedPostgresVerifyFinalDataDelivery(scope)
		if err != nil {
			return nil, err
		}
		if !proto.Equal(delivery.GetScope(), request.GetScope()) {
			return nil, errs.New(errs.KindStateConflict, "PostgreSQL interrupted standby replay scope changed")
		}
	}
	prepared, err := owner.changes.PrepareInterruptedPostgresReplicationReplay(ctx, ref, revision, actor, report, now)
	if err != nil {
		return nil, err
	}
	committed, err := owner.changes.CommitInterruptedPostgresReplicationReplay(ctx, prepared, session)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodePostgresReplicationBridgeRetirementReply(
		request,
		executionplan.PostgresReplicationBridgeRetirementResult{
			VerifyFinalDataRecoveryProof: &prepared.Report, Revision: committed, Evidence: prepared.Evidence,
		},
	)
}
