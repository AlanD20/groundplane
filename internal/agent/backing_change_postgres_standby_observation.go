package agent

import (
	"context"
	"errors"
	"path/filepath"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (workers *executionWorkers) observeInterruptedPostgresReplicationStandby(
	ctx context.Context,
	session *backingChangeSession,
	slot composehelper.PostgresReplicationSlotInput,
	scope executionplan.PostgresReplicationBridgeRetirementScope,
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
) error {
	return workers.withInterruptedPostgresReplicationStandby(
		ctx,
		session,
		slot,
		scope,
		func(ctx context.Context, input composehelper.PostgresReplicationStandbyInterruptionInput, confirmSeed func(context.Context) error) error {
			observed, err := composehelper.ObserveInterruptedPostgresReplicationStandby(
				ctx,
				session.rollback,
				input,
				confirmSeed,
			)
			if err != nil {
				return err
			}
			if err := observed.Validate(scope.Forward, input.Create, input.Created, input.CreatedRevision, input.Launch.Launch, input.Launch.Revision); err != nil {
				return err
			}
			if err := confirmSeed(ctx); err != nil {
				return err
			}
			report, err := executionplan.EncodePostgresReplicationStandbyRecoveryRequest(wire, observed)
			if err != nil {
				return err
			}
			result, err := session.native.requestPostgresBridgeRetirement(ctx, report, scope.Replacement)
			if err != nil {
				return err
			}
			if result.StandbyObservation == nil || !result.StandbyObservation.Equal(observed) ||
				result.Revision <= max(
					input.Create.Revision,
					input.CreatedRevision,
					input.Launch.Revision,
					input.StartupRevision,
				) {
				return invalidInterruptedPostgresBridgeRetirement()
			}
			return nil
		},
	)
}

func (workers *executionWorkers) withInterruptedPostgresReplicationStandby(
	ctx context.Context,
	session *backingChangeSession,
	slot composehelper.PostgresReplicationSlotInput,
	scope executionplan.PostgresReplicationBridgeRetirementScope,
	run func(context.Context, composehelper.PostgresReplicationStandbyInterruptionInput, func(context.Context) error) error,
) (resultErr error) {
	protected, attachment, seed, slotRecovery := scope.ProtectedSourceRecovery, scope.AttachRecovery, scope.SeedRecovery, scope.SlotRecovery
	if protected == nil || protected.Standby == nil || attachment == nil || attachment.AttachedRevision == 0 ||
		seed == nil || slotRecovery == nil {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	private := protected.Standby
	helperID, confirmSeed, err := workers.pinInterruptedPostgresProtectedSourceSeed(ctx, session, slot, scope)
	if err != nil {
		return err
	}
	if helperID != seed.Launch.HelperContainerID || helperID == "" {
		return invalidInterruptedPostgresBridgeRetirement()
	}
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
	tools := scope.Review.SeedTools
	executor, err := pginstancebackup.New(session.rollback, tools)
	if err != nil {
		return err
	}
	network, attached := scope.Review.Bridge, attachment.Attached
	placement := private.Create.Preflight.Placement
	slot.Source.EndpointID, slot.Source.Address = attached.SourceEndpointID, network.SourceAddress
	input := composehelper.PostgresReplicationStandbyInterruptionInput{
		Bridge: composehelper.PostgresReplicationPrivateBridge{
			Subnet: network.Subnet, Gateway: network.Gateway,
			Standby: composehelper.PostgresReplicationStandbyInput{
				Scope: slot, SlotReceipt: slotRecovery.Receipt, Seed: protected.SeedReceipt, SeedReceiptRevision: seed.SeedReceiptRevision,
				ImageReference: placement.ImageReference, ImageID: placement.ImageID, Network: network.Network,
				NetworkID: attached.Created.NetworkID, SourceEndpointID: attached.SourceEndpointID,
				SourceAddress: network.SourceAddress, StandbyAddress: network.StandbyAddress,
				ProtectedAccess: private.Create.Preflight.SourceReceiptEvidence, ProtectedAccessRevision: private.Create.Preflight.SourceReceiptRevision,
			},
		},
		Storage: composehelper.PostgresReplicationStandbyStorage{
			SeedExecutor: executor, SeedStage: stage,
			SeedRequest: pginstancebackup.ReplicationSeedRequest{
				Attempt: scope.Forward, Stage: stageSpec, Source: scope.Review.Source, Tools: tools, SlotReceipt: slotRecovery.Receipt,
				SlotReceiptRevision: slotRecovery.ReceiptRevision, SlotReceiptEvidence: seed.Launch.SlotReceiptEvidence,
			},
			AccessStage: composehelper.PostgresReplicationAccessStaging{
				Directory: filepath.Join(
					stageSpec.PostgresRestore.VolumeDir,
					placement.AccessVolume,
				), Storage: placement.AccessStorage,
			},
		},
		Create: private.Create, Created: private.Created, CreatedRevision: private.CreatedRevision,
		Launch: composehelper.PostgresReplicationStandbyAdmission{
			Launch: private.Launch, Revision: private.LaunchRevision, RecordedAt: private.LaunchRecordedAt, Replay: private.LaunchRevision != 0,
		},
		LaunchExpiresAt: private.LaunchExpiresAt, TLS: protected.Materials.TLS,
		Startup: private.Startup, StartupRevision: private.StartupRevision, Actor: scope.Replacement,
	}
	return run(ctx, input, confirmSeed)
}
