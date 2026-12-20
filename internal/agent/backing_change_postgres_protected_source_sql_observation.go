package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (workers *executionWorkers) observeInterruptedPostgresReplicationProtectedSourceSQL(
	ctx context.Context,
	session *backingChangeSession,
	slot composehelper.PostgresReplicationSlotInput,
	scope executionplan.PostgresReplicationBridgeRetirementScope,
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
) error {
	protected := scope.ProtectedSourceRecovery
	if protected == nil || protected.SQLRecovery == nil || scope.SlotRecovery == nil {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	sql := protected.SQLRecovery
	helperID, confirmSeed, err := workers.pinInterruptedPostgresProtectedSourceSeed(ctx, session, slot, scope)
	if err != nil {
		return err
	}
	if err := confirmInterruptedPostgresProtectedSourceFiles(ctx, session, slot, scope, helperID, confirmSeed); err != nil {
		return err
	}
	observed, err := composehelper.InspectPostgresReplicationSourceSQLRecovery(
		ctx, session.rollback, slot, scope.SlotRecovery.Receipt, protected.Install, helperID, confirmSeed,
	)
	if err != nil {
		return err
	}
	if err := confirmInterruptedPostgresProtectedSourceFiles(ctx, session, slot, scope, helperID, confirmSeed); err != nil {
		return err
	}
	if err := observed.Validate(scope.Forward, scope.SlotRecovery.Receipt, protected.Install, sql.Restored); err != nil {
		return err
	}
	report, err := executionplan.EncodePostgresReplicationProtectedSourceSQLRecoveryRequest(wire, observed)
	if err != nil {
		return err
	}
	result, err := session.native.requestPostgresBridgeRetirement(ctx, report, scope.Replacement)
	if err != nil {
		return err
	}
	if result.ProtectedSourceSQLObservation == nil || *result.ProtectedSourceSQLObservation != observed ||
		result.Revision <= sql.RestoredRevision {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	return nil
}

func confirmInterruptedPostgresProtectedSourceFiles(
	ctx context.Context,
	session *backingChangeSession,
	slot composehelper.PostgresReplicationSlotInput,
	scope executionplan.PostgresReplicationBridgeRetirementScope,
	helperID string,
	confirmSeed func(context.Context) error,
) error {
	protected := scope.ProtectedSourceRecovery
	sql := protected.SQLRecovery
	if !sql.Undo.Replay || sql.Continuation != nil && !sql.Continuation.Replay {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	var current backingchange.PostgresReplicationProtectedSourceFilesRestored
	var err error
	if sql.Continuation != nil {
		current, err = composehelper.ContinuePostgresReplicationSourceFileUndo(
			ctx, session.rollback, slot, protected.Materials.SourceFiles, protected.Install,
			sql.Undo, *sql.Continuation, scope.Replacement, helperID, confirmSeed,
		)
	} else {
		current, err = composehelper.RestorePostgresReplicationSourceConfigFiles(
			ctx, session.rollback, slot, protected.Materials.SourceFiles, protected.Install,
			sql.Undo, scope.Replacement, helperID, confirmSeed,
		)
	}
	if err != nil {
		return err
	}
	current.Actor, current.ObservedAt = sql.Restored.Actor, sql.Restored.ObservedAt
	if current != sql.Restored {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	return nil
}
