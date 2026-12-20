package agent

import (
	"context"
	"encoding/hex"
	"strings"

	"github.com/AlanD20/groundplane/internal/agent/backupconfiguration"
	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (exchange *nativeExchange) runFreshPostgresRuntimeChange(
	ctx context.Context,
	commands runner.Runner,
	attempt workexecution.Attempt,
	approved executionplan.PostgresRuntimeChangeAssignment,
	volumeRoot string,
	materializer backupconfiguration.ConfigFileMaterializer,
	confirmClaim func(context.Context, workexecution.Attempt) error,
) (_ workexecution.Attempt, resultErr error) {
	var zero workexecution.Attempt
	if ctx == nil || commands == nil || confirmClaim == nil {
		return zero, invalidNativePostgresCutover()
	}
	if err := confirmClaim(ctx, attempt); err != nil {
		return zero, err
	}
	commands = postgresRuntimeChangeAgentRunner{commands}
	runtime, err := openPostgresReplicationReplacement(attempt, approved)
	if err != nil {
		return zero, err
	}
	prepared, err := exchange.beginFreshPostgresReplicationChange(
		ctx,
		commands,
		attempt,
		approved,
		volumeRoot,
		confirmClaim,
	)
	if err != nil {
		return zero, err
	}
	slot, err := exchange.reservePostgresReplicationSlot(ctx, commands, prepared, false)
	if err != nil {
		return zero, err
	}
	seedInput, stage, err := openPostgresReplicationSeedStage(ctx, commands, prepared, approved, slot, false)
	if err != nil {
		return zero, err
	}
	defer func() {
		if err := stage.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindStorageUnavailable, resultErr, err)
		}
	}()
	executor, err := pginstancebackup.New(commands, seedInput.Tools)
	if err != nil {
		return zero, err
	}
	seed, err := exchange.seedPostgresReplicationStandby(ctx, commands, prepared, executor, seedInput, stage, false)
	if err != nil {
		return zero, err
	}
	attached := prepared.Attached.Acknowledgment.Receipt.Attached
	bridge := composehelper.PostgresReplicationPrivateBridge{
		Subnet: prepared.Bridge.Subnet, Gateway: prepared.Bridge.Gateway,
		Standby: composehelper.PostgresReplicationStandbyInput{
			Scope: prepared.Scope, SlotReceipt: seedInput.SlotReceipt, Seed: seed.Receipt, SeedReceiptRevision: seed.Ack.ReceiptRevision,
			ImageReference: runtime.GetImageReference(), ImageID: "sha256:" + hex.EncodeToString(runtime.GetLocalImageIdSha256()),
			Network: prepared.Bridge.Network, NetworkID: attached.Created.NetworkID, SourceEndpointID: attached.SourceEndpointID,
			SourceAddress: prepared.Bridge.SourceAddress, StandbyAddress: prepared.Bridge.StandbyAddress,
		},
	}
	access, err := exchange.prepareFreshPostgresReplicationAccess(ctx, commands, prepared, bridge)
	defer access.Clear()
	if err != nil {
		return zero, err
	}
	storage := composehelper.PostgresReplicationStandbyStorage{
		SeedExecutor: executor, SeedRequest: seedInput, SeedStage: stage, AccessStage: access.StandbyStage, Files: access.Files,
	}
	cutover, err := exchange.startFreshPostgresReplicationStandby(
		ctx,
		commands,
		prepared,
		bridge,
		storage,
		access,
		confirmClaim,
	)
	if err != nil {
		return zero, err
	}
	prepareConfiguration := func(ctx context.Context) error {
		started := prepared.Scope.Attempt
		if err := confirmClaim(ctx, started); err != nil {
			return err
		}
		bound := executionplan.BoundBackingChange{
			Attempt: started, Plan: approved.Plan, Runtime: runtime,
			ManagedEndpoint: approved.ManagedEndpoint, ManagedEndpointInput: approved.ManagedEndpointInput,
		}
		return exchange.materializeManagedPostgresCandidateConfiguration(
			ctx, approved.RuntimeInput, bound, started, volumeRoot, materializer,
		)
	}
	return cutover.finishFreshPostgresReplicationChange(
		ctx,
		exchange,
		commands,
		approved.RuntimeInput,
		approved.ManagedEndpoint,
		approved.ManagedEndpointInput,
		prepareConfiguration,
	)
}

// PostgreSQL runtime changes execute in the Agent parent. Compose helpers
// share the helper-container working directory, which the parent lacks.
// The seed and proxy adapters retain their own Docker invocation settings.
type postgresRuntimeChangeAgentRunner struct{ runner.Runner }

func (commands postgresRuntimeChangeAgentRunner) Run(
	ctx context.Context,
	options runner.RunCmdOpts,
) (runner.Result, error) {
	if options.Dir == composehelper.WorkDirectory {
		return composehelper.PostgresAgentDockerRunner(commands.Runner).Run(ctx, options)
	}
	return commands.Runner.Run(ctx, options)
}

func openPostgresReplicationReplacement(
	attempt workexecution.Attempt,
	approved executionplan.PostgresRuntimeChangeAssignment,
) (
	*agentpb.BackingInstanceRuntime, error,
) {
	if approved.ManagedEndpoint == nil {
		return executionplan.OpenBackingInstanceRuntime(approved.RuntimeInput, approved.Plan)
	}
	return executionplan.OpenManagedPostgresPreparation(
		approved.Plan,
		*approved.ManagedEndpoint,
		approved.ManagedEndpointInput,
		attempt.Executor.HostID,
		approved.RuntimeInput,
	)
}

func (exchange *nativeExchange) startFreshPostgresReplicationStandby(ctx context.Context, commands runner.Runner,
	prepared nativePostgresReplicationPreparation, bridge composehelper.PostgresReplicationPrivateBridge,
	storage composehelper.PostgresReplicationStandbyStorage, access nativePostgresReplicationAccessPreparation,
	confirmClaim func(context.Context, workexecution.Attempt) error,
) (nativePostgresReplicationCutover, error) {
	var zero nativePostgresReplicationCutover
	attempt, standby := prepared.Scope.Attempt, bridge.Standby
	standby.ProtectedAccess, standby.ProtectedAccessRevision = access.Source.Receipt.Evidence, access.Source.Receipt.Revision
	bridge.Standby = standby
	seed := standby.Seed
	expected := backingchange.PostgresReplicationStandbyCreatePreflight{
		MaterialRevision: access.Source.Materials.Revision, MaterialEvidence: access.Source.Materials.Evidence,
		SourceReceiptRevision: access.Source.Receipt.Revision, SourceReceiptEvidence: access.Source.Receipt.Evidence,
		Placement: backingchange.PostgresReplicationStandbyPlacement{
			ImageReference: standby.ImageReference, ImageID: standby.ImageID, NetworkID: standby.NetworkID, Address: standby.StandbyAddress,
			StageVolume: seed.Launch.StageVolume, StageStorage: seed.Launch.StageStorage, DataStorage: seed.Data, ManifestSHA256: seed.ManifestSHA256,
			AccessVolume: "gp-pg-standby-access-" + strings.ToLower(
				attempt.ID,
			), AccessStorage: access.StandbyStage.Storage,
			StandbyConfig: access.Files.StandbyConfig,
		},
	}
	confirm := func(ctx context.Context) error { return confirmClaim(ctx, attempt) }
	created, err := exchange.runPreparedPostgresReplicationStandbyCreate(
		ctx,
		commands,
		bridge,
		prepared.VerifyCandidateRevision,
		false,
		expected,
		storage,
		confirm,
	)
	if err != nil {
		return zero, err
	}
	if created.Grant == nil {
		return zero, invalidPostgresStandbyCreateProgress()
	}
	storage.CreateGrant = *created.Grant
	request := executionplan.PostgresReplicationStandbyPreparationRequest{
		VerifyCandidateRevision: prepared.VerifyCandidateRevision, CreatedRevision: created.Receipt.Revision, CreatedEvidence: created.Receipt.Evidence,
	}
	running, err := exchange.runPreparedPostgresReplicationStandby(
		ctx,
		commands,
		prepared.Scope,
		request,
		false,
		storage,
		confirm,
	)
	if err != nil {
		return zero, err
	}
	progress, err := prepared.Scope.Cutover.Acknowledge(prepared.Scope.Plan, backingchange.Receipt{
		Effect: *prepared.Scope.Cutover.Pending, Observed: running.Generation, Proof: running.Receipt.Evidence,
	})
	if err != nil {
		return zero, err
	}
	return nativePostgresReplicationCutover{
		standby:      running.Input,
		storage:      storage,
		progress:     progress,
		confirmClaim: confirmClaim,
	}, nil
}
