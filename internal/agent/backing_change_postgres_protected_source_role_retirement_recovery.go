package agent

import (
	"context"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (workers *executionWorkers) recoverInterruptedPostgresReplicationProtectedSourceRoleRetirement(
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
	recovery := role.Recovery
	if recovery == nil || !recovery.PriorGrant.Replay ||
		recovery.PriorGrant.Reloaded != role.Reloaded || recovery.PriorGrant.ReloadedRevision != role.ReloadedRevision ||
		recovery.PriorGrant.ReloadedEvidence != role.ReloadedEvidence {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	helperID, confirmSeed, err := workers.pinInterruptedPostgresProtectedSourceSeed(ctx, session, slot, scope)
	if err != nil {
		return err
	}
	confirmFiles := func(ctx context.Context) error {
		return confirmInterruptedPostgresProtectedSourceFiles(ctx, session, slot, scope, helperID, confirmSeed)
	}
	if err := confirmFiles(ctx); err != nil {
		return err
	}
	input := composehelper.PostgresReplicationProtectedSourceReloadInput{
		Scope: slot, Slot: scope.SlotRecovery.Receipt, Manifest: protected.Materials.SourceFiles, Install: protected.Install,
		FileUndo: sql.Undo, Continuation: sql.Continuation, SeedHelperID: helperID,
	}
	reportRetired := func(grant backingchange.PostgresReplicationProtectedSourceRoleRetirementGrant,
		retired backingchange.PostgresReplicationProtectedSourceRoleRetired,
	) error {
		if err := retired.Validate(scope.Forward, input.Slot, protected.Install, role.ReloadGrant, grant, scope.Replacement); err != nil {
			return err
		}
		if err := confirmSeed(ctx); err != nil {
			return err
		}
		request, err := executionplan.EncodePostgresReplicationProtectedSourceRoleRetirementRecoveryRequest(
			wire,
			nil,
			&retired,
		)
		if err != nil {
			return err
		}
		result, err := session.native.requestPostgresBridgeRetirement(ctx, request, scope.Replacement)
		if err != nil {
			return err
		}
		if result.ProtectedSourceRoleRetired == nil || *result.ProtectedSourceRoleRetired != retired ||
			result.Revision <= grant.Revision {
			return invalidInterruptedPostgresBridgeRetirement()
		}
		return nil
	}
	prior := recovery.PriorGrant
	if recovery.Observation == nil {
		readback, err := composehelper.InspectPostgresReplicationProtectedSourceRoleRetirement(
			ctx, session.rollback, input, role.ReloadGrant, prior, scope.Replacement, confirmFiles,
		)
		if err != nil {
			return err
		}
		if readback.RoleOID == 0 {
			retired := backingchange.PostgresReplicationProtectedSourceRoleRetired{
				GrantRevision: prior.Revision, Actor: scope.Replacement,
				PriorRoleOID: prior.Reloaded.Observation.RoleOID, Observation: readback,
			}
			return reportRetired(prior, retired)
		}
		observed := backingchange.PostgresReplicationProtectedSourceRoleRetirementRecoveryObservation{
			GrantRevision: prior.Revision, Observation: readback,
		}
		if err := observed.Validate(scope.Forward, input.Slot, protected.Install, role.ReloadGrant, prior, scope.Replacement); err != nil {
			return err
		}
		if err := confirmSeed(ctx); err != nil {
			return err
		}
		report, err := executionplan.EncodePostgresReplicationProtectedSourceRoleRetirementRecoveryRequest(
			wire,
			&observed,
			nil,
		)
		if err != nil {
			return err
		}
		result, err := session.native.requestPostgresBridgeRetirement(ctx, report, scope.Replacement)
		if err != nil {
			return err
		}
		if result.ProtectedSourceRoleRetirementRecoveryObservation == nil ||
			*result.ProtectedSourceRoleRetirementRecoveryObservation != observed || result.Revision <= prior.Revision {
			return invalidInterruptedPostgresBridgeRetirement()
		}
		return nil
	}
	request, err := executionplan.EncodePostgresReplicationProtectedSourceRoleRetirementRecoveryRequest(wire, nil, nil)
	if err != nil {
		return err
	}
	result, err := session.native.requestPostgresBridgeRetirement(ctx, request, scope.Replacement)
	if err != nil {
		return err
	}
	grant := result.ProtectedSourceRoleRetirementGrant
	if grant == nil || grant.Reloaded != role.Reloaded || grant.ReloadedRevision != role.ReloadedRevision ||
		grant.ReloadedEvidence != role.ReloadedEvidence || grant.RecoveryObservation != *recovery.Observation ||
		grant.RecoveryRevision != recovery.ObservationRevision || grant.RecoveryEvidence != recovery.ObservationEvidence ||
		grant.Revision <= prior.Revision {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	retired, err := composehelper.RetirePostgresReplicationProtectedSourceRole(
		ctx, session.rollback, input, role.ReloadGrant, *grant, scope.Replacement, confirmSeed,
	)
	if err != nil {
		return err
	}
	return reportRetired(*grant, retired)
}
