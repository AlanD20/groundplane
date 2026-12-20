package agent

import (
	"context"
	"errors"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (workers *executionWorkers) recoverInterruptedPostgresReplicationProtectedSourceReload(
	ctx context.Context,
	session *backingChangeSession,
	slot composehelper.PostgresReplicationSlotInput,
	scope executionplan.PostgresReplicationBridgeRetirementScope,
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
) error {
	protected := scope.ProtectedSourceRecovery
	if protected == nil || protected.SQLRecovery == nil || protected.SQLRecovery.Reload == nil ||
		scope.SlotRecovery == nil {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	sql := protected.SQLRecovery
	recovery := sql.Reload.Recovery
	if recovery == nil || !recovery.PriorGrant.Replay ||
		recovery.PriorGrant.FilesRestored != sql.Restored || recovery.PriorGrant.FilesRestoredRevision != sql.RestoredRevision ||
		recovery.PriorGrant.FilesRestoredEvidence != sql.RestoredEvidence {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	helperID, confirmSeed, err := workers.pinInterruptedPostgresProtectedSourceSeed(ctx, session, slot, scope)
	if err != nil {
		return err
	}
	input := composehelper.PostgresReplicationProtectedSourceReloadInput{
		Scope: slot, Slot: scope.SlotRecovery.Receipt, Manifest: protected.Materials.SourceFiles, Install: protected.Install,
		FileUndo: sql.Undo, Continuation: sql.Continuation, SeedHelperID: helperID,
	}
	prior := recovery.PriorGrant
	if recovery.Observation == nil {
		reloaded, readbackErr := composehelper.ReloadPostgresReplicationProtectedSource(
			ctx, session.rollback, input, prior, scope.Replacement, confirmSeed,
		)
		if readbackErr == nil {
			return reportInterruptedPostgresProtectedSourceReloadRecovery(
				ctx,
				session,
				scope,
				wire,
				input,
				prior,
				reloaded,
				confirmSeed,
			)
		}
		if ctx.Err() != nil {
			return errors.Join(readbackErr, ctx.Err())
		}
		observed, err := composehelper.ObservePostgresReplicationProtectedSourceReloadRecovery(
			ctx, session.rollback, input, prior, scope.Replacement, confirmSeed,
		)
		if err != nil {
			return errors.Join(readbackErr, err)
		}
		if err := confirmSeed(ctx); err != nil {
			return err
		}
		report, err := executionplan.EncodePostgresReplicationProtectedSourceReloadRecoveryRequest(wire, &observed, nil)
		if err != nil {
			return err
		}
		result, err := session.native.requestPostgresBridgeRetirement(ctx, report, scope.Replacement)
		if err != nil {
			return err
		}
		if result.ProtectedSourceReloadRecoveryObservation == nil ||
			*result.ProtectedSourceReloadRecoveryObservation != observed || result.Revision <= prior.Revision {
			return invalidInterruptedPostgresBridgeRetirement()
		}
		return nil
	}
	request, err := executionplan.EncodePostgresReplicationProtectedSourceReloadRecoveryRequest(wire, nil, nil)
	if err != nil {
		return err
	}
	result, err := session.native.requestPostgresBridgeRetirement(ctx, request, scope.Replacement)
	if err != nil {
		return err
	}
	grant := result.ProtectedSourceReloadGrant
	if grant == nil || grant.FilesRestored != sql.Restored || grant.FilesRestoredRevision != sql.RestoredRevision ||
		grant.FilesRestoredEvidence != sql.RestoredEvidence || grant.Observation != recovery.Observation.Observation ||
		grant.ObservationRevision != recovery.ObservationRevision || grant.ObservationEvidence != recovery.ObservationEvidence ||
		grant.Revision <= prior.Revision {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	reloaded, err := composehelper.ReloadPostgresReplicationProtectedSource(
		ctx, session.rollback, input, *grant, scope.Replacement, confirmSeed,
	)
	if err != nil {
		return err
	}
	return reportInterruptedPostgresProtectedSourceReloadRecovery(
		ctx,
		session,
		scope,
		wire,
		input,
		*grant,
		reloaded,
		confirmSeed,
	)
}

func reportInterruptedPostgresProtectedSourceReloadRecovery(
	ctx context.Context,
	session *backingChangeSession,
	scope executionplan.PostgresReplicationBridgeRetirementScope,
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
	input composehelper.PostgresReplicationProtectedSourceReloadInput,
	grant backingchange.PostgresReplicationProtectedSourceReloadGrant,
	reloaded backingchange.PostgresReplicationProtectedSourceReloaded,
	confirmSeed func(context.Context) error,
) error {
	if err := reloaded.Validate(scope.Forward, input.Slot, input.Install, grant, scope.Replacement); err != nil {
		return err
	}
	if err := confirmSeed(ctx); err != nil {
		return err
	}
	report, err := executionplan.EncodePostgresReplicationProtectedSourceReloadRecoveryRequest(wire, nil, &reloaded)
	if err != nil {
		return err
	}
	result, err := session.native.requestPostgresBridgeRetirement(ctx, report, scope.Replacement)
	if err != nil {
		return err
	}
	if result.ProtectedSourceReloaded == nil || *result.ProtectedSourceReloaded != reloaded ||
		result.Revision <= grant.Revision {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	return nil
}
