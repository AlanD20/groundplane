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

func (owner *InstanceRestoreWork) prepareInterruptedPostgresBeforeEnableDelivery(ctx context.Context,
	ref native.AttemptRef, revision int64, actor workexecution.Identity, session []keyvalue.Condition, now time.Time,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	scope, err := owner.changes.ReadInterruptedPostgresReplicationEnableCandidate(ctx, ref, revision, actor, now)
	if kind, _ := errs.KindOf(err); kind == errs.KindStateConflict {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if err := owner.changes.ConfirmInterruptedPostgresReplicationEnableCandidateDelivery(ctx, scope, session); err != nil {
		return nil, err
	}
	return encodeInterruptedPostgresBeforeEnableDelivery(scope)
}

func encodeInterruptedPostgresBeforeEnableDelivery(scope native.InterruptedPostgresReplicationEnableCandidate,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	return executionplan.EncodePostgresReplicationBridgeRetirementDelivery(interruptedPostgresBeforeEnableScope(scope))
}

func interruptedPostgresBeforeEnableScope(scope native.InterruptedPostgresReplicationEnableCandidate,
) executionplan.PostgresReplicationBridgeRetirementScope {
	wire := interruptedPostgresWriterFenceScope(scope.WriterFence)
	wire.Cutover = scope.Stage
	wire.WriterFenceRecovery.VerifyFinalData = &executionplan.PostgresReplicationVerifyFinalDataRecoveryScope{
		Cutoff: scope.Cutoff.Cutoff, CutoffRevision: scope.CutoffRevision, CutoffEvidence: scope.CutoffEvidence,
		GrantRevision: scope.GrantRevision, GrantEvidence: scope.GrantEvidence, RecoveryDrain: scope.WriterFence.RecoveryDrainGrant,
		BeforeEnable: &executionplan.PostgresReplicationBeforeEnableScope{
			ReplayReceipt: scope.ReplayReceipt, Replay: scope.Replay.Proof, ReplayRevision: scope.ReplayRevision,
			ReplayRecordedAt: scope.ReplayRecordedAt, Enable: scope.Enable,
		},
	}
	return wire
}

func (owner *InstanceRestoreWork) recordInterruptedPostgresBeforeEnable(
	ctx context.Context,
	actor workexecution.Identity,
	session []keyvalue.Condition,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	claimed, report, err := executionplan.DecodePostgresReplicationBeforeEnableRequest(request, actor)
	if err != nil {
		return nil, err
	}
	forward := claimed.Forward
	view, err := owner.queue.ReadResume(ctx, forward.TaskID, forward.WorkItemID, forward.ID, forward.Executor)
	if err != nil {
		return nil, err
	}
	ref, revision, now := backingChangeAttemptRef(forward), view.Work.ReadRevision, time.Now().UTC()
	var committed int64
	var evidence workexecution.Input
	if view.Checkpoint.Record != nil && view.Checkpoint.Record.Sequence == 6 {
		scope, err := owner.changes.ReadInterruptedPostgresReplicationEnableCandidate(ctx, ref, revision, actor, now)
		if err != nil {
			return nil, err
		}
		delivery, err := encodeInterruptedPostgresBeforeEnableDelivery(scope)
		if err != nil {
			return nil, err
		}
		if !proto.Equal(delivery.GetScope(), request.GetScope()) {
			return nil, errs.New(errs.KindStateConflict, "PostgreSQL interrupted promotion preparation scope changed")
		}
		committed, evidence, err = owner.changes.AdmitInterruptedPostgresReplicationEnableCandidate(ctx, ref,
			revision, actor, session, scope, report.Observation, report.ScopeSHA256, now)
		if err != nil {
			return nil, err
		}
	} else {
		committed, evidence, err = owner.changes.ReplayInterruptedPostgresReplicationEnableCandidate(ctx, ref,
			revision, actor, session, claimed.WriterFenceRecovery.VerifyFinalData.BeforeEnable.Enable,
			report.Observation, report.ScopeSHA256, now)
		if err != nil {
			return nil, err
		}
	}
	return executionplan.EncodePostgresReplicationBridgeRetirementReply(
		request,
		executionplan.PostgresReplicationBridgeRetirementResult{
			BeforeEnable: &report,
			Revision:     committed,
			Evidence:     evidence,
		},
	)
}
