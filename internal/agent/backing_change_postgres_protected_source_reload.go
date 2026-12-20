package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (workers *executionWorkers) reloadInterruptedPostgresReplicationProtectedSource(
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
	observation := sql.Reload
	helperID, confirmSeed, err := workers.pinInterruptedPostgresProtectedSourceSeed(ctx, session, slot, scope)
	if err != nil {
		return err
	}
	request, err := executionplan.EncodePostgresReplicationProtectedSourceReloadRequest(wire, nil)
	if err != nil {
		return err
	}
	result, err := session.native.requestPostgresBridgeRetirement(ctx, request, scope.Replacement)
	if err != nil {
		return err
	}
	grant := result.ProtectedSourceReloadGrant
	if grant == nil || grant.FilesRestored != sql.Restored || grant.FilesRestoredRevision != sql.RestoredRevision ||
		grant.FilesRestoredEvidence != sql.RestoredEvidence || grant.Observation != observation.Observation ||
		grant.ObservationRevision != observation.Revision || grant.ObservationEvidence != observation.Evidence {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	input := composehelper.PostgresReplicationProtectedSourceReloadInput{
		Scope: slot, Slot: scope.SlotRecovery.Receipt, Manifest: protected.Materials.SourceFiles, Install: protected.Install,
		FileUndo: sql.Undo, Continuation: sql.Continuation, SeedHelperID: helperID,
	}
	reloaded, err := composehelper.ReloadPostgresReplicationProtectedSource(
		ctx, session.rollback, input, *grant, scope.Replacement, confirmSeed,
	)
	if err != nil {
		return err
	}
	if err := reloaded.Validate(scope.Forward, input.Slot, protected.Install, *grant, scope.Replacement); err != nil {
		return err
	}
	if err := confirmSeed(ctx); err != nil {
		return err
	}
	report, err := executionplan.EncodePostgresReplicationProtectedSourceReloadRequest(wire, &reloaded)
	if err != nil {
		return err
	}
	result, err = session.native.requestPostgresBridgeRetirement(ctx, report, scope.Replacement)
	if err != nil {
		return err
	}
	if result.ProtectedSourceReloaded == nil || *result.ProtectedSourceReloaded != reloaded ||
		result.Revision <= grant.Revision {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	return nil
}
