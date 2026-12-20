package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

type PostgresReplicationSourceTLSRetirementInput struct {
	PostgresReplicationProtectedSourceReloadInput
	Reload backingchange.PostgresReplicationProtectedSourceReloadGrant
	Role   backingchange.PostgresReplicationProtectedSourceRoleRetirementGrant
}

// RetirePostgresReplicationSourceTLS reclaims only the exact retained source
// journal after verifying the original files and the live SQL baseline.
func RetirePostgresReplicationSourceTLS(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationSourceTLSRetirementInput,
	grant backingchange.PostgresReplicationProtectedSourceTLSRetirementGrant,
	actor workexecution.Identity,
	confirmClaim func(context.Context) error,
) (result backingchange.PostgresReplicationProtectedSourceTLSRetired, resultErr error) {
	now := time.Now().UTC()
	if ctx == nil || commands == nil || confirmClaim == nil ||
		grant.Validate(input.Scope.Attempt, input.Slot, input.Install, input.Reload, input.Role, actor) != nil ||
		!validPostgresReplicationRestoredFilesReceipt(
			input.PostgresReplicationProtectedSourceReloadInput,
			input.Reload.FilesRestored,
		) ||
		now.Before(grant.AdmittedAt) || grant.Replay == now.Before(grant.ExpiresAt) {
		return result, invalidReplicationProbe()
	}
	resultErr = withPostgresReplicationSourceUndoReadback(
		ctx,
		commands,
		input.Scope,
		input.Manifest,
		input.Install,
		time.Time{},
		input.SeedHelperID,
		confirmClaim,
		func(ctx context.Context, intent postgresReplicationSourceFileIntent, attest func(context.Context) error) error {
			observe := func(ctx context.Context) (backingchange.PostgresReplicationProtectedSourceTLSRetired, error) {
				observation, err := inspectPostgresReplicationRetiredSourceRole(ctx, commands,
					input.PostgresReplicationProtectedSourceReloadInput, input.Reload, input.Role, actor, confirmClaim)
				if err != nil {
					return backingchange.PostgresReplicationProtectedSourceTLSRetired{}, err
				}
				retired := backingchange.PostgresReplicationProtectedSourceTLSRetired{
					GrantRevision: grant.Revision,
					Actor:         actor,
					Journal:       input.Reload.FilesRestored.Journal,
					Observation:   observation,
				}
				if err := retired.Validate(input.Scope.Attempt, input.Slot, input.Install, input.Reload, input.Role, grant, actor); err != nil {
					return backingchange.PostgresReplicationProtectedSourceTLSRetired{}, err
				}
				return retired, nil
			}
			if _, err := observe(ctx); err != nil {
				return err
			}
			if err := retirePostgresReplicationSourceTLS(ctx, input, intent, grant, attest); err != nil {
				return err
			}
			retired, err := observe(ctx)
			if err != nil {
				return err
			}
			if err := confirmPostgresReplicationSourceTLSRetired(input, intent); err != nil {
				return err
			}
			result = retired
			return nil
		},
	)
	return result, resultErr
}
