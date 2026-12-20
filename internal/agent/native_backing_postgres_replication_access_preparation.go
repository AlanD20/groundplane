package agent

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
)

type nativePostgresReplicationAccessPreparation struct {
	Source       nativePostgresReplicationSourceProgress
	Files        composehelper.PostgresReplicationAccessFiles
	SourceStage  composehelper.PostgresReplicationAccessStaging
	StandbyStage composehelper.PostgresReplicationAccessStaging
}

func (progress *nativePostgresReplicationAccessPreparation) Clear() {
	progress.Files.Clear()
}

// prepareFreshPostgresReplicationAccess stages locally owned key and config
// bytes, then uses the authenticated one-use source install exchange. It only
// runs in the fresh sequence after the private bridge and seed are committed.
func (exchange *nativeExchange) prepareFreshPostgresReplicationAccess(ctx context.Context, commands runner.Runner,
	preparation nativePostgresReplicationPreparation, bridge composehelper.PostgresReplicationPrivateBridge,
) (nativePostgresReplicationAccessPreparation, error) {
	var progress nativePostgresReplicationAccessPreparation
	scope, standby := preparation.Scope, bridge.Standby
	attempt := scope.Attempt
	attached := preparation.Attached.Acknowledgment.Receipt.Attached
	attachedRevision := preparation.Attached.Acknowledgment.ReceiptRevision
	if ctx == nil || commands == nil || exchange == nil || exchange.ctx == nil || exchange.ctx.Err() != nil ||
		attempt.StartedAt == nil || attempt.Executor != exchange.identity || !time.Now().Before(attempt.Deadline) ||
		standby.Scope.Attempt.StartedAt == nil || !standby.Scope.Attempt.StartedAt.Equal(*attempt.StartedAt) ||
		!workexecution.SameAssignment(standby.Scope.Attempt, attempt) || attached == nil ||
		preparation.VerifyCandidateRevision <= 0 || attachedRevision <= preparation.VerifyCandidateRevision ||
		standby.SeedReceiptRevision <= attachedRevision || standby.ContainerID != "" ||
		standby.ProtectedAccess != (workexecution.Input{}) || standby.ProtectedAccessRevision != 0 ||
		standby.Network != preparation.Bridge.Network || standby.NetworkID != attached.Created.NetworkID ||
		standby.SourceEndpointID != attached.SourceEndpointID || standby.SourceEndpointID != scope.Source.EndpointID ||
		standby.SourceAddress != scope.Source.Address || standby.SourceAddress != preparation.Bridge.SourceAddress ||
		standby.StandbyAddress != preparation.Bridge.StandbyAddress ||
		bridge.Subnet != preparation.Bridge.Subnet || bridge.Gateway != preparation.Bridge.Gateway {
		return progress, invalidNativePostgresReplicationSourceSetup()
	}
	bridge.Standby.Scope = scope
	ctx, cancel := context.WithDeadline(ctx, attempt.Deadline)
	defer cancel()
	stop := context.AfterFunc(exchange.ctx, cancel)
	defer stop()
	staged, err := composehelper.PreparePostgresReplicationAccess(ctx, commands, bridge)
	progress.Files, progress.SourceStage, progress.StandbyStage = staged.Files, staged.SourceStage, staged.StandbyStage
	if err != nil {
		progress.Clear()
		return progress, err
	}
	progress.Source, err = exchange.installPreparedPostgresReplicationSource(
		ctx,
		commands,
		composehelper.PostgresReplicationProtectedAccess{
			Scope: scope, SlotReceipt: standby.SlotReceipt, SlotReceiptRevision: standby.Seed.Launch.SlotReceiptRevision,
			SourceAddress: standby.SourceAddress, StandbyAddress: standby.StandbyAddress, SeedWorkerID: standby.Seed.Launch.HelperContainerID,
		},
		preparation.VerifyCandidateRevision,
		progress.Files,
		progress.SourceStage,
		progress.StandbyStage,
		func(ctx context.Context) error {
			_, err := composehelper.ObservePostgresReplicationPrivateBridge(ctx, commands, bridge)
			return err
		},
	)
	if err != nil {
		progress.Clear()
	}
	return progress, err
}
