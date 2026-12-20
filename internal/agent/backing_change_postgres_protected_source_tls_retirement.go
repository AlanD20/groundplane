package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (workers *executionWorkers) retireInterruptedPostgresReplicationProtectedSourceTLS(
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
	tls := role.TLSRetirement
	if tls == nil {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	helperID, confirmSeed, err := workers.pinInterruptedPostgresProtectedSourceSeed(ctx, session, slot, scope)
	if err != nil {
		return err
	}
	request, err := executionplan.EncodePostgresReplicationProtectedSourceTLSRetirementRequest(wire, nil)
	if err != nil {
		return err
	}
	result, err := session.native.requestPostgresBridgeRetirement(ctx, request, scope.Replacement)
	if err != nil {
		return err
	}
	grant := result.ProtectedSourceTLSRetirementGrant
	if grant == nil || grant.RoleRetired != tls.RoleRetired || grant.RoleRetiredRevision != tls.RoleRetiredRevision ||
		grant.RoleRetiredEvidence != tls.RoleRetiredEvidence {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	input := composehelper.PostgresReplicationSourceTLSRetirementInput{
		PostgresReplicationProtectedSourceReloadInput: composehelper.PostgresReplicationProtectedSourceReloadInput{
			Scope: slot, Slot: scope.SlotRecovery.Receipt, Manifest: protected.Materials.SourceFiles, Install: protected.Install,
			FileUndo: sql.Undo, Continuation: sql.Continuation, SeedHelperID: helperID,
		},
		Reload: role.ReloadGrant, Role: tls.RoleGrant,
	}
	retired, err := composehelper.RetirePostgresReplicationSourceTLS(
		ctx, session.rollback, input, *grant, scope.Replacement, confirmSeed,
	)
	if err != nil {
		return err
	}
	if err := retired.Validate(scope.Forward, input.Slot, protected.Install, input.Reload, input.Role, *grant, scope.Replacement); err != nil {
		return err
	}
	if err := confirmSeed(ctx); err != nil {
		return err
	}
	report, err := executionplan.EncodePostgresReplicationProtectedSourceTLSRetirementRequest(wire, &retired)
	if err != nil {
		return err
	}
	result, err = session.native.requestPostgresBridgeRetirement(ctx, report, scope.Replacement)
	if err != nil {
		return err
	}
	if result.ProtectedSourceTLSRetired == nil || *result.ProtectedSourceTLSRetired != retired ||
		result.Revision <= grant.Revision {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	return nil
}
