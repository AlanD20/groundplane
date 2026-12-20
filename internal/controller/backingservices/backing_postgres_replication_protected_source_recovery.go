package backingservices

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	native "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func (owner *InstanceRestoreWork) prepareInterruptedPostgresProtectedSourceRecoveryDelivery(ctx context.Context,
	ref native.AttemptRef, revision int64, actor workexecution.Identity, session []keyvalue.Condition, now time.Time,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	undo, err := owner.changes.ReadInterruptedPostgresReplicationProtectedSourceUndo(ctx, ref, revision, actor, now)
	if err == nil {
		if undo.FilesRestoredRevision != 0 {
			return owner.prepareInterruptedPostgresProtectedSourceSQLRecoveryDelivery(
				ctx,
				ref,
				revision,
				actor,
				session,
				now,
			)
		}
		if _, err := owner.commitPostgresPreparationRecoveryCheckpoint(ctx, ref, actor, workqueue.Change{Conditions: undo.Conditions}, session, 0, 0); err != nil {
			return nil, err
		}
		if undo.Undo.Revision != 0 && !now.Before(undo.Undo.ExpiresAt) &&
			undo.Undo.Observation.Files.State != backingchange.PostgresReplicationSourceOriginal {
			predecessor, observationRevision := undo.Continuation.Revision, undo.UndoPartialObservationRevision
			if predecessor != 0 && now.Before(undo.Continuation.ExpiresAt) {
				if undo.Continuation.Actor != actor {
					return nil, nil
				}
				predecessor = undo.Continuation.Observation.PreviousRevision
				observationRevision = undo.Continuation.ObservationRevision
			}
			return encodeInterruptedPostgresProtectedSourceContinuationDelivery(
				undo,
				actor,
				predecessor,
				observationRevision,
			)
		}
		return encodeInterruptedPostgresProtectedSourceUndoDelivery(undo, actor)
	}
	if kind, _ := errs.KindOf(err); kind != errs.KindStateConflict {
		return nil, err
	}
	scope, err := owner.changes.ReadInterruptedPostgresReplicationProtectedSource(ctx, ref, revision, actor, now)
	if kind, _ := errs.KindOf(err); kind == errs.KindStateConflict {
		return owner.prepareInterruptedPostgresStandbyRecoveryDelivery(ctx, ref, revision, actor, session, now)
	}
	if err != nil || scope.ObservationRevision != 0 {
		return nil, err
	}
	if _, err := owner.commitPostgresPreparationRecoveryCheckpoint(ctx, ref, actor, workqueue.Change{Conditions: scope.Conditions}, session, 0, 0); err != nil {
		return nil, err
	}
	return encodeInterruptedPostgresProtectedSourceRecoveryDelivery(scope, actor)
}

func encodeInterruptedPostgresProtectedSourceRecoveryDelivery(
	scope native.InterruptedPostgresReplicationProtectedSource,
	actor workexecution.Identity,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	return executionplan.EncodePostgresReplicationBridgeRetirementDelivery(
		interruptedPostgresProtectedSourceRecoveryScope(scope, actor),
	)
}

func interruptedPostgresProtectedSourceRecoveryScope(
	scope native.InterruptedPostgresReplicationProtectedSource,
	actor workexecution.Identity,
) executionplan.PostgresReplicationBridgeRetirementScope {
	wire := interruptedPostgresSeedRecoveryScope(scope.InterruptedPostgresReplicationSeed, actor)
	wire.ProtectedSourceRecovery = &executionplan.PostgresReplicationProtectedSourceRecovery{
		SeedReceipt: scope.SeedReceipt, Materials: scope.Materials, Install: scope.Install,
		InstallEvidence: scope.InstallEvidence, SourceReceipt: scope.SourceReceipt,
		SourceReceiptRevision: scope.SourceReceiptRevision, SourceReceiptEvidence: scope.SourceReceiptEvidence,
	}
	return wire
}

func (owner *InstanceRestoreWork) recordInterruptedPostgresProtectedSourceRecovery(
	ctx context.Context,
	actor workexecution.Identity,
	session []keyvalue.Condition,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	claimed, observed, err := executionplan.DecodePostgresReplicationProtectedSourceRecoveryRequest(request, actor)
	if err != nil {
		return nil, err
	}
	forward := claimed.Forward
	view, err := owner.queue.ReadResume(ctx, forward.TaskID, forward.WorkItemID, forward.ID, forward.Executor)
	if err != nil {
		return nil, err
	}
	ref, revision, now := backingChangeAttemptRef(forward), view.Work.ReadRevision, time.Now().UTC()
	scope, err := owner.changes.ReadInterruptedPostgresReplicationProtectedSource(ctx, ref, revision, actor, now)
	if err != nil {
		return nil, err
	}
	delivery, err := encodeInterruptedPostgresProtectedSourceRecoveryDelivery(scope, actor)
	if err != nil {
		return nil, err
	}
	if !proto.Equal(delivery.GetScope(), request.GetScope()) {
		return nil, errs.New(errs.KindStateConflict, "PostgreSQL interrupted protected-source recovery scope changed")
	}
	prepared, err := owner.changes.PrepareInterruptedPostgresReplicationProtectedSourceObservation(
		ctx,
		ref,
		revision,
		actor,
		observed,
		now,
	)
	if err != nil {
		return nil, err
	}
	committed, err := owner.commitPostgresPreparationRecoveryCheckpoint(ctx, ref, actor, prepared.Change, session,
		max(scope.Install.Revision, scope.SourceReceiptRevision), prepared.ReplayRevision)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodePostgresReplicationBridgeRetirementReply(
		request,
		executionplan.PostgresReplicationBridgeRetirementResult{
			ProtectedSourceObservation: &prepared.Observation, Revision: committed, Evidence: prepared.Evidence,
		},
	)
}
