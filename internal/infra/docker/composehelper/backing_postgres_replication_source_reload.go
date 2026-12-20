package composehelper

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

type PostgresReplicationProtectedSourceReloadInput struct {
	Scope        PostgresReplicationSlotInput
	Slot         backingchange.PostgresReplicationSlotReceipt
	Manifest     backingchange.PostgresReplicationSourceFileManifest
	Install      backingchange.PostgresReplicationProtectedSourceInstallGrant
	FileUndo     backingchange.PostgresReplicationProtectedSourceFileUndoGrant
	Continuation *backingchange.PostgresReplicationProtectedSourceContinueUndoGrant
	SeedHelperID string
}

// ReloadPostgresReplicationProtectedSource verifies restored file custody and
// applies one bounded reload. Replay can only verify the loaded baseline.
func ReloadPostgresReplicationProtectedSource(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationProtectedSourceReloadInput,
	grant backingchange.PostgresReplicationProtectedSourceReloadGrant,
	actor workexecution.Identity,
	confirmClaim func(context.Context) error,
) (backingchange.PostgresReplicationProtectedSourceReloaded, error) {
	var zero backingchange.PostgresReplicationProtectedSourceReloaded
	if ctx == nil || commands == nil || confirmClaim == nil ||
		grant.Validate(input.Scope.Attempt, input.Slot, input.Install, actor) != nil ||
		!validPostgresReplicationRestoredFilesReceipt(input, grant.FilesRestored) {
		return zero, invalidReplicationProbe()
	}
	now := time.Now().UTC()
	if now.Before(grant.AdmittedAt) || grant.Replay && now.Before(grant.ExpiresAt) {
		return zero, invalidReplicationProbe()
	}
	ctx, cancel := context.WithTimeout(ctx, backingchange.PostgresReplicationProtectedSourceReloadWindow)
	defer cancel()
	observe := func(ctx context.Context) (PostgresReplicationSourceSQLRecoveryObservation, error) {
		return observePostgresReplicationProtectedSourceReload(ctx, commands, input, grant, actor, confirmClaim)
	}
	dispatch := func(ctx context.Context) error {
		if err := confirmClaim(ctx); err != nil {
			return err
		}
		return dispatchPostgresReplicationProtectedSourceReload(
			ctx,
			commands,
			input.Scope.Source.Target.ContainerID,
			grant,
		)
	}
	return applyPostgresReplicationProtectedSourceRecoveryReload(ctx, input, grant, actor, observe, dispatch)
}

// ObservePostgresReplicationProtectedSourceReloadRecovery proves that an
// expired grant left the source in its pre-reload state. Its observation can
// support a separate grant, with the old backend unable to issue a reload.
func ObservePostgresReplicationProtectedSourceReloadRecovery(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationProtectedSourceReloadInput,
	expired backingchange.PostgresReplicationProtectedSourceReloadGrant,
	actor workexecution.Identity,
	confirmClaim func(context.Context) error,
) (backingchange.PostgresReplicationProtectedSourceReloadRecoveryObservation, error) {
	var zero backingchange.PostgresReplicationProtectedSourceReloadRecoveryObservation
	if ctx == nil || commands == nil || confirmClaim == nil || !expired.Replay ||
		time.Now().Before(expired.ExpiresAt) ||
		expired.Validate(input.Scope.Attempt, input.Slot, input.Install, actor) != nil ||
		!validPostgresReplicationRestoredFilesReceipt(input, expired.FilesRestored) {
		return zero, invalidReplicationProbe()
	}
	ctx, cancel := context.WithTimeout(ctx, backingchange.PostgresReplicationProtectedSourceReloadWindow)
	defer cancel()
	state, err := observePostgresReplicationProtectedSourceReload(ctx, commands, input, expired, actor, confirmClaim)
	if err != nil {
		return zero, err
	}
	result := backingchange.PostgresReplicationProtectedSourceReloadRecoveryObservation{
		GrantRevision: expired.Revision,
		Observation:   state,
	}
	if err := result.Validate(input.Scope.Attempt, input.Slot, input.Install, expired, actor); err != nil {
		return zero, err
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	return result, nil
}

func observePostgresReplicationProtectedSourceReload(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationProtectedSourceReloadInput,
	grant backingchange.PostgresReplicationProtectedSourceReloadGrant,
	actor workexecution.Identity,
	confirmClaim func(context.Context) error,
) (PostgresReplicationSourceSQLRecoveryObservation, error) {
	var zero PostgresReplicationSourceSQLRecoveryObservation
	if err := recheckPostgresReplicationRestoredFiles(ctx, commands, input, grant.FilesRestored, actor, confirmClaim); err != nil {
		return zero, err
	}
	name := postgresReplicationSourceReloadName(grant)
	var replayCutoff time.Time
	if grant.Replay {
		replayCutoff = grant.ExpiresAt
	}
	state, err := inspectPostgresReplicationSourceSQLRecovery(ctx, commands, input.Scope, input.Slot, input.Install,
		input.SeedHelperID, name, postgresReplicationSourcePredecessorReloadName(grant), replayCutoff, confirmClaim)
	if err != nil {
		return zero, err
	}
	if err := recheckPostgresReplicationRestoredFiles(ctx, commands, input, grant.FilesRestored, actor, confirmClaim); err != nil {
		return zero, err
	}
	return state, nil
}

func validPostgresReplicationRestoredFilesReceipt(input PostgresReplicationProtectedSourceReloadInput,
	restored backingchange.PostgresReplicationProtectedSourceFilesRestored,
) bool {
	if input.Continuation == nil {
		return restored.Validate(input.FileUndo, restored.Actor) == nil
	}
	return restored.ValidateContinuation(input.FileUndo, *input.Continuation, restored.Actor) == nil
}

func recheckPostgresReplicationRestoredFiles(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationProtectedSourceReloadInput,
	sealed backingchange.PostgresReplicationProtectedSourceFilesRestored,
	actor workexecution.Identity,
	confirmClaim func(context.Context) error,
) error {
	undo := input.FileUndo
	undo.Replay = true
	var current backingchange.PostgresReplicationProtectedSourceFilesRestored
	var err error
	if input.Continuation == nil {
		current, err = RestorePostgresReplicationSourceConfigFiles(ctx, commands, input.Scope, input.Manifest,
			input.Install, undo, actor, input.SeedHelperID, confirmClaim)
	} else {
		continuation := *input.Continuation
		continuation.Replay = true
		current, err = ContinuePostgresReplicationSourceFileUndo(ctx, commands, input.Scope, input.Manifest,
			input.Install, undo, continuation, actor, input.SeedHelperID, confirmClaim)
	}
	if err != nil {
		return err
	}
	current.Actor, current.ObservedAt = sealed.Actor, sealed.ObservedAt
	if current != sealed {
		return invalidReplicationProbe()
	}
	return nil
}

func applyPostgresReplicationProtectedSourceRecoveryReload(
	ctx context.Context,
	input PostgresReplicationProtectedSourceReloadInput,
	grant backingchange.PostgresReplicationProtectedSourceReloadGrant,
	actor workexecution.Identity,
	observe func(context.Context) (PostgresReplicationSourceSQLRecoveryObservation, error),
	dispatch func(context.Context) error,
) (backingchange.PostgresReplicationProtectedSourceReloaded, error) {
	var zero backingchange.PostgresReplicationProtectedSourceReloaded
	var dispatchErr error
	if !grant.Replay {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, grant.ExpiresAt)
		defer cancel()
		state, err := observe(ctx)
		if err != nil ||
			state.Validate(input.Scope.Attempt, input.Slot, input.Install, grant.FilesRestored) != nil {
			return zero, errors.Join(err, invalidReplicationProbe())
		}
		if !grant.MatchesPreload(state) || ctx.Err() != nil {
			return zero, invalidReplicationProbe()
		}
		dispatchErr = dispatch(ctx)
	}
	for {
		state, err := observe(ctx)
		if err != nil {
			return zero, errors.Join(dispatchErr, err)
		}
		result := backingchange.PostgresReplicationProtectedSourceReloaded{
			GrantRevision: grant.Revision,
			Actor:         actor,
			Observation:   state,
			Recovered:     grant.Replay,
		}
		if grant.Replay && state.ConfigLoadedAt.Before(grant.AdmittedAt) {
			result.RecoveredFromRevision = grant.RetryPredecessorRevision
		}
		if err := result.Validate(input.Scope.Attempt, input.Slot, input.Install, grant, actor); err == nil &&
			ctx.Err() == nil {
			return result, nil
		}
		if grant.Replay || !state.SameRole(grant.Observation) || !state.DiskHBAParseOK || state.DiskHBAHasRole {
			return zero, errors.Join(dispatchErr, invalidReplicationProbe())
		}
		timer := time.NewTimer(100 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return zero, errors.Join(dispatchErr, ctx.Err())
		case <-timer.C:
		}
	}
}

const postgresReplicationSourceReloadPrefix = "gp_rl_"

func postgresReplicationSourceReloadName(grant backingchange.PostgresReplicationProtectedSourceReloadGrant) string {
	digest := sha256.Sum256([]byte(grant.Observation.Role + "\x00" + strconv.FormatInt(grant.Revision, 10)))
	return postgresReplicationSourceReloadPrefix + hex.EncodeToString(digest[:24])
}

func postgresReplicationSourcePredecessorReloadName(
	grant backingchange.PostgresReplicationProtectedSourceReloadGrant,
) string {
	if grant.RetryPredecessorRevision == 0 {
		return ""
	}
	grant.Revision = grant.RetryPredecessorRevision
	return postgresReplicationSourceReloadName(grant)
}

func validPostgresReplicationSourceReloadName(name string) bool {
	suffix, ok := strings.CutPrefix(name, postgresReplicationSourceReloadPrefix)
	decoded, err := hex.DecodeString(suffix)
	return ok && err == nil && len(decoded) == 24 && hex.EncodeToString(decoded) == suffix
}

func dispatchPostgresReplicationProtectedSourceReload(ctx context.Context, commands runner.Runner, id string,
	grant backingchange.PostgresReplicationProtectedSourceReloadGrant,
) error {
	startsBefore := grant.ExpiresAt.Add(-postgresReplicationSlotStatementTimeout).UTC().Truncate(time.Microsecond)
	role, name := grant.Observation.Role, postgresReplicationSourceReloadName(grant)
	lineage := grant.Observation.Source
	if grant.Replay || !validReplicationSlot(role) || lineage.Validate() != nil ||
		!time.Now().Before(startsBefore) || ctx.Err() != nil {
		return invalidReplicationProbe()
	}
	systemID, _ := strconv.ParseUint(lineage.SystemID, 10, 64)
	// A Docker exec can be accepted before expiry but start later. The same
	// server clock cutoff and pre-reload timestamp apply inside PostgreSQL.
	sql := `SELECT pg_catalog.pg_reload_conf()
	 WHERE current_setting('application_name') = '` + name + `'
	  AND pg_catalog.pg_conf_load_time() = '` + grant.Observation.ConfigLoadedAt.Format(time.RFC3339Nano) + `'::timestamptz
	  AND NOT pg_catalog.pg_is_in_recovery()
	  AND pg_catalog.current_setting('server_version_num')::integer / 10000 = 16
	  AND (SELECT system_identifier FROM pg_catalog.pg_control_system()) = '` + strconv.FormatInt(int64(systemID), 10) + `'::bigint
	  AND (SELECT timeline_id FROM pg_catalog.pg_split_walfile_name(
	    pg_catalog.pg_walfile_name(pg_catalog.pg_current_wal_insert_lsn()))) = ` + strconv.FormatUint(uint64(lineage.Timeline), 10) + `
	  AND pg_catalog.current_setting('data_directory') = '` + postgresReplicationSourcePGData + `'
	  AND pg_catalog.current_setting('config_file') = pg_catalog.current_setting('data_directory') || '/postgresql.conf'
	  AND pg_catalog.current_setting('hba_file') = pg_catalog.current_setting('data_directory') || '/pg_hba.conf'
	  AND NOT EXISTS(SELECT 1 FROM pg_catalog.pg_file_settings WHERE error IS NOT NULL)
	  AND NOT EXISTS(SELECT 1 FROM pg_catalog.pg_hba_file_rules
	    WHERE error IS NOT NULL OR '` + role + `' = ANY(user_name) OR '+` + role + `' = ANY(user_name))
	  AND NOT EXISTS(SELECT 1 FROM pg_catalog.pg_stat_activity
	    WHERE application_name IN ('` + role + `', '` + name + `') AND pid <> pg_catalog.pg_backend_pid())
	  AND pg_catalog.clock_timestamp() < '` + startsBefore.Format(time.RFC3339Nano) + `'::timestamptz`
	return requirePostgresReplicationTrue(ctx, commands, id, name, sql, false)
}
