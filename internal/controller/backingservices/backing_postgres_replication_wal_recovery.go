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

func encodeInterruptedPostgresWALRecoveryDelivery(
	scope native.InterruptedPostgresReplicationWAL,
	undoObservationRevision int64,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementDelivery, error) {
	return executionplan.EncodePostgresReplicationBridgeRetirementDelivery(
		executionplan.PostgresReplicationBridgeRetirementScope{
			Forward: scope.Forward, Replacement: scope.Replacement, Plan: scope.Plan, Cutover: scope.Cutover,
			VerifyCandidateRevision:      scope.VerifyCandidateRevision,
			StandbyAccessRetiredRevision: scope.StandbyAccessRetiredRevision, StandbyAccessRetiredEvidence: scope.StandbyAccessRetiredEvidence,
			ProtectedSourceTLSRetiredRevision: scope.ProtectedSourceTLSRetiredRevision,
			ProtectedSourceTLSRetiredEvidence: scope.ProtectedSourceTLSRetiredEvidence,
			Review: executionplan.PostgresRuntimeChangeReview{Source: scope.Slot.Source, Bridge: scope.Topology,
				SlotNonce: scope.Slot.AllocationNonce, MaximumRetainedWALBytes: scope.Slot.MaximumRetainedWALBytes, SeedTools: scope.Slot.SeedTools},
			WALRecovery: &executionplan.PostgresReplicationWALRecovery{
				UndoObservationRevision: undoObservationRevision,
				Grant:                   scope.Grant,
				GrantEvidence:           scope.GrantEvidence,
				Installed:               scope.Installed,
				InstalledRevision:       scope.InstalledRevision,
				InstalledEvidence:       scope.InstalledEvidence,
				BridgeRetiredRevision:   scope.BridgeRetiredRevision,
				BridgeRetiredEvidence:   scope.BridgeRetiredEvidence,
			},
		},
	)
}

func (owner *InstanceRestoreWork) recordInterruptedPostgresWALRecovery(
	ctx context.Context,
	actor workexecution.Identity,
	session []keyvalue.Condition,
	request *agentpb.BackingChangePostgresReplicationBridgeRetirementRequest,
) (*agentpb.BackingChangePostgresReplicationBridgeRetirementReply, error) {
	claimed, observed, err := executionplan.DecodePostgresReplicationWALRecoveryRequest(request, actor)
	if err != nil {
		return nil, err
	}
	forward := claimed.Forward
	view, err := owner.queue.ReadResume(ctx, forward.TaskID, forward.WorkItemID, forward.ID, forward.Executor)
	if err != nil {
		return nil, err
	}
	ref, revision, now := backingChangeAttemptRef(forward), view.Work.ReadRevision, time.Now().UTC()
	scope, err := owner.changes.ReadInterruptedPostgresReplicationWAL(ctx, ref, revision, actor, now)
	if err != nil {
		return nil, err
	}
	delivery, err := encodeInterruptedPostgresWALRecoveryDelivery(scope, 0)
	if err != nil {
		return nil, err
	}
	if !proto.Equal(delivery.GetScope(), request.GetScope()) {
		return nil, errs.New(errs.KindStateConflict, "PostgreSQL interrupted WAL recovery scope changed")
	}
	prepared, err := owner.changes.PrepareInterruptedPostgresReplicationWALObservation(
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
		claimed.WALRecovery.ObservationParentRevision(), prepared.ReplayRevision)
	if err != nil {
		return nil, err
	}
	return executionplan.EncodePostgresReplicationBridgeRetirementReply(
		request,
		executionplan.PostgresReplicationBridgeRetirementResult{
			WALObservation: &prepared.Observation, Revision: committed, Evidence: prepared.Evidence,
		},
	)
}
