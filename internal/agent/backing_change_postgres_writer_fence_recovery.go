package agent

import (
	"context"
	"errors"
	"path/filepath"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (workers *executionWorkers) recoverInterruptedPostgresWriterFence(
	ctx context.Context,
	session *backingChangeSession,
	slot composehelper.PostgresReplicationSlotInput,
	scope executionplan.PostgresReplicationBridgeRetirementScope,
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
) (resultErr error) {
	history := scope.WriterFenceRecovery
	verified := history.Verified
	prepared, placement := verified.Preparation, verified.Created.Placement
	stageSpec, err := interruptedPostgresReplicationSeedStage(scope, session.volumeRoot)
	if err != nil {
		return err
	}
	manager, err := instancestage.New()
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, manager.Close()) }()
	stage, err := manager.Open(ctx, stageSpec)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, stage.Close()) }()
	executor, err := pginstancebackup.New(session.rollback, scope.Review.SeedTools)
	if err != nil {
		return err
	}
	verify := scope.Cutover.Receipts[0].Effect
	slot.Cutover = backingchange.Cutover{Plan: scope.Cutover.Plan, Pending: &verify}
	storage := composehelper.PostgresReplicationStandbyStorage{
		SeedExecutor: executor, SeedStage: stage, CreateGrant: history.StandbyCreate,
		SeedRequest: pginstancebackup.ReplicationSeedRequest{Attempt: scope.Forward, Stage: stageSpec,
			Source: scope.Review.Source, Tools: scope.Review.SeedTools, SlotReceipt: history.SlotReceipt,
			SlotReceiptRevision: history.SlotRevision, SlotReceiptEvidence: history.SlotEvidence},
		AccessStage: composehelper.PostgresReplicationAccessStaging{
			Directory: filepath.Join(
				stageSpec.PostgresRestore.VolumeDir,
				placement.AccessVolume,
			), Storage: placement.AccessStorage,
		},
	}
	probe := composehelper.PostgresReplicationCutoverProbe{
		Cutover: scope.Cutover, Verified: verified,
		Standby: composehelper.PostgresReplicationStandbyInput{
			Scope: slot, SlotReceipt: history.SlotReceipt, Seed: history.Seed, SeedReceiptRevision: prepared.SeedReceiptRevision,
			ContainerID: verified.Created.ContainerID, ImageReference: placement.ImageReference, ImageID: placement.ImageID,
			Network: prepared.Network, NetworkID: prepared.NetworkID, SourceEndpointID: prepared.SourceEndpointID,
			SourceAddress: prepared.SourceAddress, StandbyAddress: prepared.StandbyAddress,
			ProtectedAccess: prepared.ProtectedAccess, ProtectedAccessRevision: verified.CreatedRevision,
		},
		ConfirmStandby: func(ctx context.Context, standby composehelper.PostgresReplicationStandbyInput,
			expected backingchange.PostgresReplicationStandbyPlacement,
		) error {
			if expected != placement {
				return invalidInterruptedPostgresBridgeRetirement()
			}
			return composehelper.ConfirmInterruptedPostgresReplicationWriterFenceStandby(
				ctx, session.rollback, standby, storage, history.StandbyCreate, history.TLS,
			)
		},
	}
	confirmClaim := func(ctx context.Context, forward workexecution.Attempt) error {
		if !workexecution.SameAssignment(forward, scope.Forward) || scope.Replacement != workers.identity {
			return invalidInterruptedPostgresBridgeRetirement()
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		return workers.ownership.Check()
	}
	input := composehelper.PostgresReplicationWriterFenceInterruptionInput{
		Fence: composehelper.PostgresReplicationWriterFence{
			Probe: probe, Intent: history.FenceIntent(), ConfirmClaim: confirmClaim,
		},
		Grant: history.Grant, Isolation: history.Isolation, IsolationRevision: history.IsolationRevision,
		DrainGrant: history.DrainGrant, Drain: history.Drain, DrainRevision: history.DrainRevision, Actor: scope.Replacement,
	}
	if history.VerifyFinalData != nil {
		if history.VerifyFinalData.BeforeEnable != nil {
			if history.VerifyFinalData.BeforeEnable.Promotion != nil {
				confirmPromoted := func(ctx context.Context, standby composehelper.PostgresReplicationStandbyInput,
					expected backingchange.PostgresReplicationStandbyPlacement,
				) error {
					if expected != placement {
						return invalidInterruptedPostgresBridgeRetirement()
					}
					return composehelper.ConfirmInterruptedPostgresReplicationPromotedStandby(ctx, session.rollback,
						standby, storage, history.StandbyCreate, history.TLS)
				}
				return recoverInterruptedPostgresPrivatePromotion(
					ctx,
					session,
					input,
					scope,
					wire,
					storage,
					confirmPromoted,
				)
			}
			return recordInterruptedPostgresBeforeEnable(ctx, session, input, scope, wire)
		}
		return recordInterruptedPostgresVerifyFinalData(ctx, session, input, history.VerifyFinalData, wire)
	}
	if history.Cutoff != nil {
		return recordInterruptedPostgresWriterFenceCutoff(ctx, session, input, history, wire)
	}
	if history.DrainRecovery != nil {
		return recoverInterruptedWriterDrain(ctx, session, input, history.DrainRecovery, wire)
	}
	if history.Attached != nil {
		return recoverInterruptedPostgresWriterDisconnect(ctx, session, input, scope, wire)
	}
	if history.DisconnectRetry != nil {
		return recoverInterruptedPostgresWriterDisconnectRetry(ctx, session, input, scope, wire)
	}
	if history.IsolationRevision == 0 &&
		history.Grant.Recovery != (backingchange.PostgresReplicationWriterFenceGrantRecovery{}) &&
		time.Now().Before(history.Grant.ExpiresAt) {
		return nil // The admitted worker is still within its disconnect window.
	}
	observed, err := composehelper.ObserveInterruptedPostgresReplicationWriterFence(ctx, session.rollback, input)
	if err != nil {
		return err
	}
	if err := confirmClaim(ctx, scope.Forward); err != nil {
		return err
	}
	request, err := executionplan.EncodePostgresReplicationWriterFenceRecoveryObservationRequest(wire, observed)
	if err != nil {
		return err
	}
	reply, err := session.native.requestPostgresBridgeRetirement(ctx, request, scope.Replacement)
	if err != nil {
		return err
	}
	if reply.WriterFenceRecoveryObservation == nil || !reply.WriterFenceRecoveryObservation.Equal(observed) {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	return nil
}

func recordInterruptedPostgresWriterFenceCutoff(
	ctx context.Context,
	session *backingChangeSession,
	input composehelper.PostgresReplicationWriterFenceInterruptionInput,
	history *executionplan.PostgresReplicationWriterFenceRecovery,
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
) error {
	prior := history.Cutoff
	var recoveryGrant *backingchange.PostgresReplicationWriterRecoveryDrainGrant
	if history.DrainRecovery != nil {
		recoveryGrant = history.DrainRecovery.Grant
	}
	cutoff, err := composehelper.CaptureInterruptedPostgresReplicationCutoff(
		ctx, session.rollback, input, prior.Observation, prior.Revision, prior.Evidence, recoveryGrant,
	)
	if err != nil {
		return err
	}
	defer clear(cutoff.Proof)
	if err := input.Fence.ConfirmClaim(ctx, input.Fence.Probe.Standby.Scope.Attempt); err != nil {
		return err
	}
	request, err := executionplan.EncodePostgresReplicationWriterFenceCutoffRequest(wire, cutoff)
	if err != nil {
		return err
	}
	reply, err := session.native.requestPostgresBridgeRetirement(ctx, request, input.Actor)
	if err != nil {
		return err
	}
	if reply.WriterFenceRecoveryCutoff == nil || reply.Revision <= prior.Revision {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	return nil
}
