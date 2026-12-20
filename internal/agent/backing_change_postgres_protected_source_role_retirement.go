package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (workers *executionWorkers) retireInterruptedPostgresReplicationProtectedSourceRole(
	ctx context.Context,
	session *backingChangeSession,
	slot composehelper.PostgresReplicationSlotInput,
	scope executionplan.PostgresReplicationBridgeRetirementScope,
	wire *agentpb.BackingChangePostgresReplicationBridgeRetirementScope,
) error {
	protected := scope.ProtectedSourceRecovery
	if protected == nil || protected.SQLRecovery == nil || protected.SQLRecovery.Reload == nil ||
		protected.SQLRecovery.Reload.RoleRetirement == nil || scope.SlotRecovery == nil {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	sql := protected.SQLRecovery
	role := sql.Reload.RoleRetirement
	helperID, confirmSeed, err := workers.pinInterruptedPostgresProtectedSourceSeed(ctx, session, slot, scope)
	if err != nil {
		return err
	}
	if err := confirmInterruptedPostgresProtectedSourceFiles(ctx, session, slot, scope, helperID, confirmSeed); err != nil {
		return err
	}
	request, err := executionplan.EncodePostgresReplicationProtectedSourceRoleRetirementRequest(wire, nil)
	if err != nil {
		return err
	}
	result, err := session.native.requestPostgresBridgeRetirement(ctx, request, scope.Replacement)
	if err != nil {
		return err
	}
	grant := result.ProtectedSourceRoleRetirementGrant
	if grant == nil || grant.Reloaded != role.Reloaded || grant.ReloadedRevision != role.ReloadedRevision ||
		grant.ReloadedEvidence != role.ReloadedEvidence {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	input := composehelper.PostgresReplicationProtectedSourceReloadInput{
		Scope: slot, Slot: scope.SlotRecovery.Receipt, Manifest: protected.Materials.SourceFiles, Install: protected.Install,
		FileUndo: sql.Undo, Continuation: sql.Continuation, SeedHelperID: helperID,
	}
	retired, err := composehelper.RetirePostgresReplicationProtectedSourceRole(
		ctx, session.rollback, input, role.ReloadGrant, *grant, scope.Replacement, confirmSeed,
	)
	if err != nil {
		return err
	}
	if err := retired.Validate(scope.Forward, input.Slot, protected.Install, role.ReloadGrant, *grant, scope.Replacement); err != nil {
		return err
	}
	if err := confirmSeed(ctx); err != nil {
		return err
	}
	report, err := executionplan.EncodePostgresReplicationProtectedSourceRoleRetirementRequest(wire, &retired)
	if err != nil {
		return err
	}
	result, err = session.native.requestPostgresBridgeRetirement(ctx, report, scope.Replacement)
	if err != nil {
		return err
	}
	if result.ProtectedSourceRoleRetired == nil || *result.ProtectedSourceRoleRetired != retired ||
		result.Revision <= grant.Revision {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	return nil
}
