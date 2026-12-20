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

func (owner *InstanceRestoreWork) prepareInterruptedPostgresStorageTransferDelivery(ctx context.Context,
	ref native.AttemptRef, revision int64, actor workexecution.Identity, session []keyvalue.Condition, now time.Time,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	scope, err := owner.changes.ReadInterruptedPostgresReplicationStorageTransfer(ctx, ref, revision, actor, now)
	if kind, _ := errs.KindOf(err); kind == errs.KindStateConflict {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if scope.ObservationRevision != 0 || scope.Grant.Revision != 0 && now.Before(scope.Grant.ExpiresAt) {
		return nil, nil
	}
	if err := owner.changes.ConfirmInterruptedPostgresReplicationStorageTransferDelivery(ctx, scope, session); err != nil {
		return nil, err
	}
	return encodeInterruptedPostgresStorageTransferDelivery(scope, scope.Grant.Revision != 0)
}

func encodeInterruptedPostgresStorageTransferDelivery(scope native.InterruptedPostgresReplicationStorageTransfer,
	includeGrant bool,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	return executionplan.EncodePostgresReplicationBridgeRetirementDelivery(
		interruptedPostgresStorageTransferScope(scope, includeGrant),
	)
}

func interruptedPostgresStorageTransferScope(scope native.InterruptedPostgresReplicationStorageTransfer,
	includeGrant bool,
) executionplan.PostgresReplicationBridgeRetirementScope {
	wire := interruptedPostgresPrivateShutdownScope(scope.Shutdown, true)
	storage := &executionplan.PostgresReplicationInterruptedStorageScope{
		Shutdown: scope.Shutdown.Observation, ShutdownRevision: scope.Shutdown.ObservationRevision,
		ShutdownEvidence: scope.Shutdown.ObservationEvidence, ShutdownRecordedAt: scope.Shutdown.ObservationRecordedAt,
	}
	if includeGrant {
		storage.Grant = &executionplan.PostgresReplicationInterruptedStorageGrant{
			Revision: scope.Grant.Revision, AdmittedAt: scope.Grant.AdmittedAt, ExpiresAt: scope.Grant.ExpiresAt,
		}
	}
	wire.WriterFenceRecovery.VerifyFinalData.BeforeEnable.Promotion.Shutdown.Storage = storage
	return wire
}

func (owner *InstanceRestoreWork) recordInterruptedPostgresStorageTransfer(
	ctx context.Context,
	actor workexecution.Identity,
	session []keyvalue.Condition,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	claimed, report, err := executionplan.DecodePostgresReplicationInterruptedStorageRequest(request, actor)
	if err != nil {
		return nil, err
	}
	forward := claimed.Forward
	view, err := owner.queue.ReadResume(ctx, forward.TaskID, forward.WorkItemID, forward.ID, forward.Executor)
	if err != nil {
		return nil, err
	}
	ref, revision, now := backingChangeAttemptRef(forward), view.Work.ReadRevision, time.Now().UTC()
	scope, err := owner.changes.ReadInterruptedPostgresReplicationStorageTransfer(ctx, ref, revision, actor, now)
	if err != nil {
		return nil, err
	}
	priorGrant := claimed.WriterFenceRecovery.VerifyFinalData.BeforeEnable.Promotion.Shutdown.Storage.Grant
	delivery, err := encodeInterruptedPostgresStorageTransferDelivery(scope, priorGrant != nil)
	if err != nil {
		return nil, err
	}
	if !proto.Equal(delivery.GetScope(), request.GetScope()) {
		return nil, errs.New(errs.KindStateConflict, "PostgreSQL interrupted storage transfer scope changed")
	}
	if report.Grant != nil {
		saved := scope.Grant
		saved.Replay = report.Grant.Replay
		if saved != *report.Grant || !report.Grant.Replay &&
			(scope.GrantActor != actor || scope.GrantScopeSHA256 != report.ScopeSHA256) {
			return nil, errs.New(errs.KindStateConflict, "PostgreSQL interrupted storage transfer grant changed")
		}
	}
	result, err := owner.commitInterruptedPostgresStorageTransferReport(ctx, ref, revision, actor, session, report, now)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodePostgresReplicationBridgeRetirementReply(request, result)
}

func (owner *InstanceRestoreWork) commitInterruptedPostgresStorageTransferReport(ctx context.Context,
	ref native.AttemptRef, revision int64, actor workexecution.Identity, session []keyvalue.Condition,
	report executionplan.PostgresReplicationInterruptedStorageReport, now time.Time,
) (executionplan.PostgresReplicationBridgeRetirementResult, error) {
	var zero executionplan.PostgresReplicationBridgeRetirementResult
	if report.Admit {
		prepared, err := owner.changes.PrepareInterruptedPostgresReplicationStorageTransfer(ctx, ref, revision,
			actor, true, report.ScopeSHA256, now)
		if err != nil {
			return zero, err
		}
		committed, err := owner.changes.CommitInterruptedPostgresReplicationStorageTransfer(ctx, prepared, session)
		grant := prepared.Grant
		grant.Revision = committed
		return executionplan.PostgresReplicationBridgeRetirementResult{
			Revision: committed, Evidence: prepared.Evidence, StorageTransferGrant: &grant,
		}, err
	}
	prepared, err := owner.changes.PrepareInterruptedPostgresReplicationStorageTransferObservation(ctx, ref, revision,
		actor, *report.Observation, report.ScopeSHA256, now)
	if err != nil {
		return zero, err
	}
	committed, err := owner.changes.CommitInterruptedPostgresReplicationStorageTransferObservation(
		ctx,
		prepared,
		session,
	)
	return executionplan.PostgresReplicationBridgeRetirementResult{
		Revision: committed, Evidence: prepared.Evidence, StorageTransferObserved: &prepared.Observation,
	}, err
}
