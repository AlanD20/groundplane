package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/runner"
)

type PostgresReplicationPreparedAccess struct {
	Files                     PostgresReplicationAccessFiles
	SourceStage, StandbyStage PostgresReplicationAccessStaging
}

// PreparePostgresReplicationAccess writes only fresh attempt-owned directories
// and leaves the live source config untouched. Failed partial staging retains
// the directory identities for recovery and clears its in-memory credentials.
func PreparePostgresReplicationAccess(
	ctx context.Context,
	commands runner.Runner,
	bridge PostgresReplicationPrivateBridge,
) (
	staged PostgresReplicationPreparedAccess, resultErr error,
) {
	if ctx == nil || commands == nil || !bridge.valid() {
		return staged, invalidReplicationProbe()
	}
	standby := bridge.Standby
	scope := standby.Scope
	ctx, cancel := context.WithDeadline(ctx, scope.Attempt.Deadline)
	defer cancel()
	provedBridge, err := ObservePostgresReplicationPrivateBridge(ctx, commands, bridge)
	if err != nil {
		return staged, err
	}
	if err := preflightPostgresReplicationSourceAccess(ctx, commands, scope.Source.Target.ContainerID, standby.SlotReceipt.Intent.Slot); err != nil {
		return staged, err
	}
	prior, err := ReadPostgresReplicationSourceConfigFiles(ctx, scope)
	if err != nil {
		return staged, err
	}
	defer prior.Clear()
	material, proof, err := GeneratePostgresReplicationTLS(
		scope,
		standby.SourceAddress,
		standby.StandbyAddress,
		time.Now().UTC(),
	)
	if err != nil {
		return staged, err
	}
	defer material.Clear()
	staged.Files, err = CompilePostgresReplicationAccessFiles(
		scope,
		provedBridge,
		prior.HBA,
		prior.Auto,
		false,
		material,
		time.Now().UTC(),
	)
	if err != nil {
		return staged, err
	}
	defer func() {
		if resultErr != nil {
			staged.Files.Clear()
		}
	}()
	if staged.Files.TLS != proof {
		return staged, invalidReplicationProbe()
	}
	staged.SourceStage, staged.StandbyStage, err = allocatePostgresReplicationAccessStages(ctx, scope)
	if err != nil {
		return staged, err
	}
	if err := StagePostgresReplicationAccess(ctx, staged.SourceStage, PostgresReplicationSourceAccess, staged.Files); err != nil {
		return staged, err
	}
	if err := StagePostgresReplicationAccess(ctx, staged.StandbyStage, PostgresReplicationStandbyAccess, staged.Files); err != nil {
		return staged, err
	}
	return staged, nil
}
