package composehelper

import (
	"context"
	"errors"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
)

// RestorePostgresReplicationSourceConfigFiles reverses the exact file
// exchanges under a fresh grant. Replay only verifies completed placement.
// PostgreSQL reload and journal, TLS, and role cleanup follow separately.
func RestorePostgresReplicationSourceConfigFiles(
	ctx context.Context,
	commands runner.Runner,
	scope PostgresReplicationSlotInput,
	manifest backingchange.PostgresReplicationSourceFileManifest,
	install backingchange.PostgresReplicationProtectedSourceInstallGrant,
	undo backingchange.PostgresReplicationProtectedSourceFileUndoGrant,
	actor workexecution.Identity,
	seedHelperID string,
	confirmClaim func(context.Context) error,
) (_ backingchange.PostgresReplicationProtectedSourceFilesRestored, resultErr error) {
	var zero backingchange.PostgresReplicationProtectedSourceFilesRestored
	now := time.Now().UTC()
	if ctx == nil || commands == nil || confirmClaim == nil || undo.Validate(scope.Attempt, install, actor) != nil ||
		now.Before(
			undo.AdmittedAt,
		) || (!undo.Replay && !now.Before(undo.ExpiresAt)) || (actor != undo.Actor && now.Before(undo.ExpiresAt)) {
		return zero, invalidReplicationProbe()
	}
	intent, err := postgresReplicationSourceIntentFromManifest(scope, manifest, install)
	if err != nil {
		return zero, err
	}
	ctx, cancel := context.WithTimeout(ctx, backingchange.PostgresReplicationProtectedSourceFileUndoWindow)
	defer cancel()
	if !undo.Replay {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, undo.ExpiresAt)
		defer cancel()
	}
	fence, err := backingfence.New(scope.VolumeRoot)
	if err != nil {
		return zero, err
	}
	defer func() { resultErr = errors.Join(resultErr, fence.Close()) }()
	attest := func(ctx context.Context) error {
		if err := confirmClaim(ctx); err != nil {
			return err
		}
		return attestPostgresSlotSourceWithSeed(ctx, commands, scope, fence.Inspect, seedHelperID)
	}
	if err := attest(ctx); err != nil {
		return zero, err
	}
	return restorePostgresReplicationSourceFiles(ctx, scope, intent, manifest, install, undo, actor, attest)
}
