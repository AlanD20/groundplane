package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

// ObserveUnsealedPostgresReplicationSourceTLSRetirement proves the expired
// retirement left the exact journal active and unsealed. It performs no
// filesystem or database mutations.
func ObserveUnsealedPostgresReplicationSourceTLSRetirement(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationSourceTLSRetirementInput,
	previous backingchange.PostgresReplicationProtectedSourceTLSRetirementGrant,
	actor workexecution.Identity,
	confirmClaim func(context.Context) error,
) (result backingchange.PostgresReplicationProtectedSourceTLSRetirementRetryObservation, resultErr error) {
	if ctx == nil || commands == nil || confirmClaim == nil || !previous.Replay ||
		time.Now().Before(previous.ExpiresAt) ||
		previous.Validate(input.Scope.Attempt, input.Slot, input.Install, input.Reload, input.Role, actor) != nil ||
		!validPostgresReplicationRestoredFilesReceipt(
			input.PostgresReplicationProtectedSourceReloadInput,
			input.Reload.FilesRestored,
		) ||
		!input.Reload.FilesRestored.Journal.Valid() {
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
			inspectSQL := func(ctx context.Context) error {
				observation, err := inspectPostgresReplicationRetiredSourceRole(ctx, commands,
					input.PostgresReplicationProtectedSourceReloadInput, input.Reload, input.Role, actor, confirmClaim)
				if err != nil {
					return err
				}
				result.Observation = observation
				return attest(ctx)
			}
			files, digest, err := inspectUnsealedPostgresReplicationSourceTLSRetirement(
				ctx,
				input,
				intent,
				previous,
				inspectSQL,
			)
			if err != nil {
				return err
			}
			result.PreviousGrantRevision, result.Actor = previous.Revision, actor
			result.Files, result.JournalInventorySHA256 = files, digest
			return result.Validate(
				input.Scope.Attempt,
				input.Slot,
				input.Install,
				input.Reload,
				input.Role,
				previous,
				actor,
			)
		},
	)
	if resultErr != nil {
		return backingchange.PostgresReplicationProtectedSourceTLSRetirementRetryObservation{}, resultErr
	}
	return result, nil
}
