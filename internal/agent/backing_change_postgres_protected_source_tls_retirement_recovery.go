package agent

import (
	"context"
	"errors"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func (workers *executionWorkers) recoverInterruptedPostgresReplicationProtectedSourceTLSRetirement(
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
	if tls == nil || tls.Recovery == nil {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	recovery, prior := tls.Recovery, tls.Recovery.PriorGrant
	if !prior.Replay || prior.RoleRetired != tls.RoleRetired || prior.RoleRetiredRevision != tls.RoleRetiredRevision ||
		prior.RoleRetiredEvidence != tls.RoleRetiredEvidence {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	helperID, confirmSeed, err := workers.pinInterruptedPostgresProtectedSourceSeed(ctx, session, slot, scope)
	if err != nil {
		return err
	}
	input := composehelper.PostgresReplicationSourceTLSRetirementInput{
		PostgresReplicationProtectedSourceReloadInput: composehelper.PostgresReplicationProtectedSourceReloadInput{
			Scope: slot, Slot: scope.SlotRecovery.Receipt, Manifest: protected.Materials.SourceFiles, Install: protected.Install,
			FileUndo: sql.Undo, Continuation: sql.Continuation, SeedHelperID: helperID,
		},
		Reload: role.ReloadGrant, Role: tls.RoleGrant,
	}
	reportRetired := func(grant backingchange.PostgresReplicationProtectedSourceTLSRetirementGrant,
		retired backingchange.PostgresReplicationProtectedSourceTLSRetired,
	) error {
		if err := retired.Validate(scope.Forward, input.Slot, protected.Install, input.Reload, input.Role, grant, scope.Replacement); err != nil {
			return err
		}
		if err := confirmSeed(ctx); err != nil {
			return err
		}
		report, err := executionplan.EncodePostgresReplicationProtectedSourceTLSRetirementRecoveryRequest(
			wire,
			nil,
			&retired,
		)
		if err != nil {
			return err
		}
		result, err := session.native.requestPostgresBridgeRetirement(ctx, report, scope.Replacement)
		if err != nil {
			return err
		}
		if result.ProtectedSourceTLSRetired == nil || *result.ProtectedSourceTLSRetired != retired ||
			result.Revision <= grant.Revision {
			return invalidInterruptedPostgresBridgeRetirement()
		}
		return nil
	}
	if recovery.Observation == nil {
		retired, readbackErr := composehelper.RetirePostgresReplicationSourceTLS(
			ctx, session.rollback, input, prior, scope.Replacement, confirmSeed,
		)
		if readbackErr == nil {
			return reportRetired(prior, retired)
		}
		if ctx.Err() != nil {
			return errors.Join(readbackErr, ctx.Err())
		}
		observed, err := composehelper.ObserveUnsealedPostgresReplicationSourceTLSRetirement(
			ctx, session.rollback, input, prior, scope.Replacement, confirmSeed,
		)
		if err != nil {
			return errors.Join(readbackErr, err)
		}
		if err := observed.Validate(scope.Forward, input.Slot, protected.Install, input.Reload, input.Role, prior, scope.Replacement); err != nil {
			return err
		}
		if err := confirmSeed(ctx); err != nil {
			return err
		}
		report, err := executionplan.EncodePostgresReplicationProtectedSourceTLSRetirementRecoveryRequest(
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
		if result.ProtectedSourceTLSRetirementRetryObservation == nil ||
			*result.ProtectedSourceTLSRetirementRetryObservation != observed || result.Revision <= prior.Revision {
			return invalidInterruptedPostgresBridgeRetirement()
		}
		return nil
	}
	request, err := executionplan.EncodePostgresReplicationProtectedSourceTLSRetirementRecoveryRequest(wire, nil, nil)
	if err != nil {
		return err
	}
	result, err := session.native.requestPostgresBridgeRetirement(ctx, request, scope.Replacement)
	if err != nil {
		return err
	}
	grant := result.ProtectedSourceTLSRetirementGrant
	if grant == nil || grant.RoleRetired != tls.RoleRetired || grant.RoleRetiredRevision != tls.RoleRetiredRevision ||
		grant.RoleRetiredEvidence != tls.RoleRetiredEvidence || grant.Retry == nil || *grant.Retry != *recovery.Observation ||
		grant.RetryRevision != recovery.ObservationRevision || grant.RetryEvidence != recovery.ObservationEvidence ||
		grant.Revision <= prior.Revision {
		return invalidInterruptedPostgresBridgeRetirement()
	}
	retired, err := composehelper.RetirePostgresReplicationSourceTLS(
		ctx, session.rollback, input, *grant, scope.Replacement, confirmSeed,
	)
	if err != nil {
		return err
	}
	return reportRetired(*grant, retired)
}
