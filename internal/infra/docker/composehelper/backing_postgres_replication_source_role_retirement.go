package composehelper

import (
	"context"
	"strconv"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// RetirePostgresReplicationProtectedSourceRole consumes a fresh grant only
// after the restored files and reloaded source are still exact. It leaves the
// protected TLS files and rollback journal in custody for separate retirement.
func RetirePostgresReplicationProtectedSourceRole(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationProtectedSourceReloadInput,
	reload backingchange.PostgresReplicationProtectedSourceReloadGrant,
	grant backingchange.PostgresReplicationProtectedSourceRoleRetirementGrant,
	actor workexecution.Identity,
	confirmClaim func(context.Context) error,
) (backingchange.PostgresReplicationProtectedSourceRoleRetired, error) {
	var zero backingchange.PostgresReplicationProtectedSourceRoleRetired
	now := time.Now().UTC()
	if ctx == nil || commands == nil || confirmClaim == nil ||
		grant.Validate(input.Scope.Attempt, input.Slot, input.Install, reload, actor) != nil ||
		!validPostgresReplicationRestoredFilesReceipt(input, reload.FilesRestored) ||
		now.Before(grant.AdmittedAt) || grant.Replay && now.Before(grant.ExpiresAt) {
		return zero, invalidReplicationProbe()
	}
	ctx, cancel := context.WithTimeout(ctx, backingchange.PostgresReplicationProtectedSourceRoleRetirementWindow)
	defer cancel()
	attestFiles := func(ctx context.Context) error {
		return recheckPostgresReplicationRestoredFiles(ctx, commands, input, reload.FilesRestored, actor, confirmClaim)
	}
	observe := func(ctx context.Context) (PostgresReplicationSourceSQLRecoveryObservation, error) {
		if err := attestFiles(ctx); err != nil {
			return PostgresReplicationSourceSQLRecoveryObservation{}, err
		}
		return observePostgresReplicationSourceRole(ctx, commands, input, reload, grant, attestFiles)
	}
	dispatch := func(ctx context.Context) error {
		if err := attestFiles(ctx); err != nil {
			return err
		}
		return dropPostgresReplicationProtectedSourceRole(ctx, commands, input, reload, grant)
	}
	return retirePostgresReplicationProtectedSourceRole(ctx, input, reload, grant, actor, observe, dispatch)
}

func retirePostgresReplicationProtectedSourceRole(
	ctx context.Context,
	input PostgresReplicationProtectedSourceReloadInput,
	reload backingchange.PostgresReplicationProtectedSourceReloadGrant,
	grant backingchange.PostgresReplicationProtectedSourceRoleRetirementGrant,
	actor workexecution.Identity,
	observe func(context.Context) (PostgresReplicationSourceSQLRecoveryObservation, error),
	dispatch func(context.Context) error,
) (backingchange.PostgresReplicationProtectedSourceRoleRetired, error) {
	var zero backingchange.PostgresReplicationProtectedSourceRoleRetired
	current, err := observe(ctx)
	if err != nil {
		return zero, err
	}
	var dispatchErr error
	if current.RoleOID != 0 && !grant.Replay {
		if grant.ValidateReadback(input.Scope.Attempt, input.Slot, input.Install, reload, current, actor) != nil ||
			!current.ObservedAt.Before(grant.ExpiresAt) {
			return zero, invalidReplicationProbe()
		}
		dispatchCtx, cancel := context.WithDeadline(ctx, grant.ExpiresAt)
		dispatchErr = dispatch(dispatchCtx)
		cancel()
		current, err = observe(ctx)
		if err != nil {
			return zero, errs.WrapJoined(errs.KindStateConflict, dispatchErr, err)
		}
	}
	retired := backingchange.PostgresReplicationProtectedSourceRoleRetired{GrantRevision: grant.Revision, Actor: actor,
		PriorRoleOID: grant.Reloaded.Observation.RoleOID, Observation: current}
	if err := retired.Validate(input.Scope.Attempt, input.Slot, input.Install, reload, grant, actor); err != nil {
		return zero, errs.WrapJoined(errs.KindStateConflict, dispatchErr, err)
	}
	return retired, ctx.Err()
}

func observePostgresReplicationSourceRole(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationProtectedSourceReloadInput,
	reload backingchange.PostgresReplicationProtectedSourceReloadGrant,
	grant backingchange.PostgresReplicationProtectedSourceRoleRetirementGrant,
	confirmClaim func(context.Context) error,
) (PostgresReplicationSourceSQLRecoveryObservation, error) {
	anchor := grant.Reloaded.Observation
	guard := postgresReplicationSourceRoleReadback{
		PriorOID:    anchor.RoleOID,
		BackendName: postgresReplicationSourceRoleRetirementName(anchor.Role),
	}
	if grant.Replay {
		guard.ExpiresAt = grant.ExpiresAt
	}
	return inspectGuardedPostgresReplicationSourceSQLRecovery(
		ctx,
		commands,
		input.Scope,
		input.Slot,
		input.Install,
		input.SeedHelperID,
		postgresReplicationSourceReloadName(reload),
		postgresReplicationSourcePredecessorReloadName(reload),
		time.Time{},
		&guard,
		confirmClaim,
	)
}

// inspectPostgresReplicationRetiredSourceRole rechecks loaded authority and
// old OID sessions independently of the files used to install the role.
func inspectPostgresReplicationRetiredSourceRole(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationProtectedSourceReloadInput,
	reload backingchange.PostgresReplicationProtectedSourceReloadGrant,
	grant backingchange.PostgresReplicationProtectedSourceRoleRetirementGrant,
	actor workexecution.Identity,
	confirmClaim func(context.Context) error,
) (PostgresReplicationSourceSQLRecoveryObservation, error) {
	current, err := InspectPostgresReplicationProtectedSourceRoleRetirement(
		ctx,
		commands,
		input,
		reload,
		grant,
		actor,
		confirmClaim,
	)
	if err != nil {
		return PostgresReplicationSourceSQLRecoveryObservation{}, err
	}
	if current.RoleOID != 0 {
		return PostgresReplicationSourceSQLRecoveryObservation{}, invalidReplicationProbe()
	}
	return current, nil
}

// InspectPostgresReplicationProtectedSourceRoleRetirement proves the exact
// post-window role state without repeating DROP or needing the old TLS journal.
func InspectPostgresReplicationProtectedSourceRoleRetirement(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationProtectedSourceReloadInput,
	reload backingchange.PostgresReplicationProtectedSourceReloadGrant,
	grant backingchange.PostgresReplicationProtectedSourceRoleRetirementGrant,
	actor workexecution.Identity,
	confirmClaim func(context.Context) error,
) (PostgresReplicationSourceSQLRecoveryObservation, error) {
	grant.Replay = true
	if grant.Validate(input.Scope.Attempt, input.Slot, input.Install, reload, actor) != nil ||
		time.Now().Before(grant.ExpiresAt) {
		return PostgresReplicationSourceSQLRecoveryObservation{}, invalidReplicationProbe()
	}
	current, err := observePostgresReplicationSourceRole(ctx, commands, input, reload, grant, confirmClaim)
	if err != nil {
		return PostgresReplicationSourceSQLRecoveryObservation{}, err
	}
	if err := grant.ValidateReadback(input.Scope.Attempt, input.Slot, input.Install, reload, current, actor); err != nil {
		return PostgresReplicationSourceSQLRecoveryObservation{}, err
	}
	return current, nil
}

type postgresReplicationSourceRoleReadback struct {
	PriorOID    uint32
	BackendName string
	ExpiresAt   time.Time
}

func (guard postgresReplicationSourceRoleReadback) condition(role string) (string, error) {
	if !validReplicationSlot(role) || !validReplicationSlot(guard.BackendName) ||
		guard.BackendName != postgresReplicationSourceRoleRetirementName(role) {
		return "", invalidReplicationProbe()
	}
	condition := `
	 AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_stat_activity
	  WHERE usename = '` + role + `' OR application_name = '` + guard.BackendName + `'`
	if guard.PriorOID != 0 {
		condition += " OR usesysid = " + strconv.FormatUint(uint64(guard.PriorOID), 10) + "::oid"
	}
	condition += ")"
	if !guard.ExpiresAt.IsZero() {
		condition += "\n AND pg_catalog.statement_timestamp() >= '" + guard.ExpiresAt.UTC().
			Format(time.RFC3339Nano) +
			"'::timestamptz"
	}
	return condition, nil
}

func postgresReplicationSourceRoleRetirementName(role string) string { return role + "_drop" }

func dropPostgresReplicationProtectedSourceRole(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationProtectedSourceReloadInput,
	reload backingchange.PostgresReplicationProtectedSourceReloadGrant,
	grant backingchange.PostgresReplicationProtectedSourceRoleRetirementGrant,
) error {
	anchor := grant.Reloaded.Observation
	role, name := anchor.Role, postgresReplicationSourceRoleRetirementName(anchor.Role)
	marker, err := postgresReplicationSourceRoleMarker(
		input.Scope.Attempt.ID,
		input.Install.Revision,
		input.Install.SourceConfig,
	)
	startsBefore := grant.ExpiresAt.Add(-postgresReplicationSlotStatementTimeout).UTC().Truncate(time.Microsecond)
	if err != nil || grant.Replay || anchor.RoleOID == 0 || !validReplicationSlot(role) ||
		!validReplicationSlot(name) ||
		!time.Now().Before(startsBefore) ||
		ctx.Err() != nil {
		return invalidReplicationProbe()
	}
	oid := strconv.FormatUint(uint64(anchor.RoleOID), 10)
	cutoff := startsBefore.Format(time.RFC3339Nano)
	// The bounded catalog locks keep the name/OID, marker, memberships and
	// role settings from being replaced between the final check and DROP.
	sql := `BEGIN;
	 DO $groundplane$
	 BEGIN
	  IF pg_catalog.clock_timestamp() >= '` + cutoff + `'::timestamptz THEN
	   RAISE EXCEPTION 'replication role retirement window has closed';
	  END IF;
	  LOCK TABLE pg_catalog.pg_authid, pg_catalog.pg_auth_members, pg_catalog.pg_db_role_setting,
	   pg_catalog.pg_shdescription IN SHARE ROW EXCLUSIVE MODE;
	  IF current_setting('application_name') <> '` + name + `'
	   OR pg_catalog.pg_is_in_recovery() OR current_setting('server_version_num')::integer / 10000 <> 16
	   OR (SELECT system_identifier::text FROM pg_catalog.pg_control_system()) <> '` + anchor.Source.SystemID + `'
	   OR pg_catalog.pg_conf_load_time() <> '` + anchor.ConfigLoadedAt.Format(time.RFC3339Nano) + `'::timestamptz
	   OR current_setting('data_directory') <> '` + postgresReplicationSourcePGData + `'
	   OR current_setting('config_file') <> current_setting('data_directory') || '/postgresql.conf'
	   OR current_setting('hba_file') <> current_setting('data_directory') || '/pg_hba.conf'
	   OR current_setting('ssl') <> 'off' OR current_setting('ssl_ca_file') <> ''
	   OR EXISTS (SELECT 1 FROM pg_catalog.pg_file_settings WHERE error IS NOT NULL)
	   OR EXISTS (SELECT 1 FROM pg_catalog.pg_hba_file_rules WHERE error IS NOT NULL
	    OR '` + role + `' = ANY(user_name) OR '+` + role + `' = ANY(user_name)
	    OR (type IN ('host', 'hostnossl', 'hostgssenc', 'hostnogssenc')
	     AND auth_method NOT IN ('reject', 'scram-sha-256', 'md5', 'password')
	     AND EXISTS (SELECT 1 FROM unnest(user_name) AS users(token)
	      WHERE token = 'all' OR left(token,1) IN ('+', '/', '@'))))
	   OR NOT EXISTS (SELECT 1 FROM pg_catalog.pg_authid r WHERE r.oid = ` + oid + `::oid AND r.rolname = '` + role + `'
	    AND pg_catalog.shobj_description(r.oid, 'pg_authid') = '` + marker + `'
	    AND ` + postgresReplicationRoleRestrictedSQL + `
	    AND NOT ` + postgresReplicationRoleMembershipsSQL + `
	    AND NOT ` + postgresReplicationRoleDependenciesSQL + `
	    AND NOT ` + postgresReplicationRoleSettingsSQL + `)
	   OR EXISTS (SELECT 1 FROM pg_catalog.pg_stat_activity WHERE pid <> pg_catalog.pg_backend_pid() AND (
	    usesysid = ` + oid + `::oid OR usename = '` + role + `'
	    OR application_name IN ('` + role + `', '` + postgresReplicationSourceReloadName(reload) + `', '` + name + `')))
	   OR pg_catalog.clock_timestamp() >= '` + cutoff + `'::timestamptz THEN
	   RAISE EXCEPTION 'replication role retirement authority changed';
	  END IF;
	  DROP ROLE "` + role + `";
	 END;
	 $groundplane$;
	 COMMIT`
	raw, err := runNamedPostgresReplicationSQL(
		ctx,
		commands,
		input.Scope.Source.Target.ContainerID,
		sql,
		false,
		2*1024,
		name,
	)
	clear(raw)
	return err
}
