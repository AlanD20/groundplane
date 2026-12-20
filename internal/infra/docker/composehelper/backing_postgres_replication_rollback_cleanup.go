package composehelper

import (
	"context"
	"strconv"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const postgresReplicationRollbackCleanupWindow = 25 * time.Second

// RetirePostgresReplicationRollbackArtifacts removes the forward change's
// replication login and slot from the confirmed, restarted original primary.
// Independent readback resolves a lost Docker reply or a partially applied drop.
func RetirePostgresReplicationRollbackArtifacts(
	ctx context.Context,
	commands runner.Runner,
	volumeRoot, containerID string,
	identity backingchange.PostgresRollbackReplicationCleanup,
	confirmOriginal func(context.Context) error,
) error {
	return reconcilePostgresReplicationRollbackArtifacts(
		ctx,
		commands,
		volumeRoot,
		containerID,
		identity,
		confirmOriginal,
		true,
	)
}

// VerifyPostgresReplicationRollbackArtifactsRetired observes the original
// primary after a rollback checkpoint that already required cleanup.
func VerifyPostgresReplicationRollbackArtifactsRetired(
	ctx context.Context,
	commands runner.Runner,
	volumeRoot, containerID string,
	identity backingchange.PostgresRollbackReplicationCleanup,
	confirmOriginal func(context.Context) error,
) error {
	return reconcilePostgresReplicationRollbackArtifacts(
		ctx,
		commands,
		volumeRoot,
		containerID,
		identity,
		confirmOriginal,
		false,
	)
}

func reconcilePostgresReplicationRollbackArtifacts(
	ctx context.Context,
	commands runner.Runner,
	volumeRoot, containerID string,
	identity backingchange.PostgresRollbackReplicationCleanup,
	confirmOriginal func(context.Context) error,
	retire bool,
) error {
	if ctx == nil || commands == nil || confirmOriginal == nil || !validReplicationDockerID(containerID) ||
		identity.Validate() != nil {
		return invalidReplicationProbe()
	}
	ctx, cancel := context.WithTimeout(ctx, postgresReplicationRollbackCleanupWindow)
	defer cancel()
	commands = PostgresAgentDockerRunner(commands)
	if err := retireRollbackSeed(ctx, commands, containerID, identity, confirmOriginal, retire); err != nil {
		return err
	}
	return withPostgresReplicationRollbackSourceFiles(ctx, volumeRoot, identity, confirmOriginal, retire,
		func(ctx context.Context, confirmFiles func(context.Context) error, exchanged bool) error {
			return reconcileRollbackCatalog(ctx, commands, containerID, identity, confirmFiles, retire, exchanged)
		})
}

// The forward seed keeps the source socket mounted even after exit. Only
// retire the exact accepted helper. Never force removal or remove its stage.
func retireRollbackSeed(ctx context.Context, commands runner.Runner, source string,
	identity backingchange.PostgresRollbackReplicationCleanup, confirm func(context.Context) error, retire bool) error {
	id := identity.SeedHelperID
	if !validReplicationDockerID(id) || id == source ||
		source != identity.Standby.Preparation.Source.Target.ContainerID {
		return invalidReplicationProbe()
	}
	if err := confirm(ctx); err != nil {
		return err
	}
	present := func() (bool, error) {
		result, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
			Args: []string{"container", "ls", "--all", "--quiet", "--no-trunc", "--filter=id=" + id}})
		if err != nil {
			return false, err
		}
		defer clear(result.Stdout)
		switch strings.TrimSpace(string(result.Stdout)) {
		case "":
			return false, nil
		case id:
			return true, nil
		default:
			return false, invalidReplicationProbe()
		}
	}
	if exists, err := present(); err != nil || !exists {
		return err
	}
	if !retire {
		return invalidReplicationProbe()
	}
	const format = `{{.Id}} {{.State.Status}} {{.State.ExitCode}} {{.HostConfig.RestartPolicy.Name}} ` +
		`{{index .Config.Labels "com.groundplane.pg-instance-backup.attempt"}} ` +
		`{{index .Config.Labels "com.groundplane.pg-replication-seed.slot"}} ` +
		`{{index .Config.Labels "com.groundplane.pg-replication-seed.source"}}`
	result, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"container", "inspect", "--format", format, id}})
	if err != nil {
		return err
	}
	defer clear(result.Stdout)
	if strings.TrimSpace(
		string(result.Stdout),
	) != strings.Join(
		[]string{id, "exited", "0", "no", identity.Standby.AttemptID, identity.Slot, source},
		" ",
	) {
		return invalidReplicationProbe()
	}
	if err := confirm(ctx); err != nil {
		return err
	}
	_, removeErr := runEntryCommand(
		ctx,
		commands,
		runner.RunCmdOpts{Name: DockerExecutable, Args: []string{"container", "rm", id}},
	)
	if exists, err := present(); err != nil {
		return err
	} else if exists {
		if removeErr != nil {
			return removeErr
		}
		return invalidReplicationProbe()
	}
	return nil
}

const rollbackTLSBaseline = "current_setting('ssl') = 'off' AND current_setting('ssl_ca_file') = ''"

func reconcileRollbackCatalog(ctx context.Context, commands runner.Runner, containerID string,
	identity backingchange.PostgresRollbackReplicationCleanup, confirmOriginal func(context.Context) error,
	retire, exchanged bool) error {
	diskGuard := postgresReplicationRollbackArtifactGuard(identity)
	guard := diskGuard + " AND " + rollbackTLSBaseline
	observe := func(ctx context.Context) (string, bool, error) {
		return observePostgresReplicationRollbackArtifacts(ctx, commands, containerID, identity, guard)
	}
	if err := confirmOriginal(ctx); err != nil {
		return err
	}
	postmaster, present, err := observe(ctx)
	if retire && (exchanged || err != nil) {
		// A crash between file exchange and reload can leave a running server
		// using the forward overlay even when both files are already restored.
		pinned, reloadErr := reloadRollbackBaseline(ctx, commands, containerID, identity, diskGuard, confirmOriginal)
		if reloadErr != nil {
			return reloadErr
		}
		for {
			postmaster, present, err = observe(ctx)
			if err == nil {
				if postmaster != pinned {
					return postgresReplicationRollbackArtifactsRemain()
				}
				break
			}
			select {
			case <-ctx.Done():
				return errs.New(
					errs.KindStateConflict,
					"PostgreSQL did not confirm the restored replication configuration",
				)
			case <-time.After(150 * time.Millisecond):
			}
		}
	}
	if err != nil {
		return err
	}
	if !present {
		return confirmOriginal(ctx)
	}
	if !retire {
		return postgresReplicationRollbackArtifactsRemain()
	}
	if err := confirmOriginal(ctx); err != nil {
		return err
	}
	deadline, _ := ctx.Deadline()
	startsBefore := deadline.Add(-postgresReplicationSlotStatementTimeout).UTC().Truncate(time.Microsecond)
	if !time.Now().Before(startsBefore) {
		return postgresReplicationRollbackArtifactsRemain()
	}
	dispatchErr := dropPostgresReplicationRollbackArtifacts(
		ctx,
		commands,
		containerID,
		identity,
		guard,
		postmaster,
		startsBefore,
	)
	current, present, err := observe(ctx)
	if err == nil && (present || current != postmaster) {
		err = postgresReplicationRollbackArtifactsRemain()
	}
	if err == nil {
		err = confirmOriginal(ctx)
	}
	if err != nil {
		return errs.WrapJoined(errs.KindStateConflict, dispatchErr, err)
	}
	return ctx.Err()
}

// Reload only the attested source's original HBA and auto.conf. Pin the
// postmaster in PostgreSQL as Docker may start an exec after the host check.
func reloadRollbackBaseline(ctx context.Context, commands runner.Runner, containerID string,
	identity backingchange.PostgresRollbackReplicationCleanup, diskGuard string,
	confirmOriginal func(context.Context) error) (string, error) {
	directory := postgresReplicationSourceDirectory(identity.Standby.AttemptID)
	guard := diskGuard + " AND ((" + rollbackTLSBaseline + `) OR (
        current_setting('ssl') = 'on'
        AND current_setting('ssl_ca_file') = '` + directory + `/source-ca.crt'
        AND current_setting('ssl_cert_file') = '` + directory + `/server.crt'
        AND current_setting('ssl_key_file') = '` + directory + `/server.key'))`
	stamp, _, err := observePostgresReplicationRollbackArtifacts(ctx, commands, containerID, identity, guard)
	if err != nil {
		return "", err
	}
	if err := confirmOriginal(ctx); err != nil {
		return "", err
	}
	deadline, _ := ctx.Deadline()
	cutoff := deadline.Add(-postgresReplicationSlotStatementTimeout).UTC().Truncate(time.Microsecond)
	name := postgresReplicationSourceRoleRetirementName(identity.Role)
	sql := `SELECT pg_catalog.pg_reload_conf()
        WHERE pg_catalog.pg_postmaster_start_time() = '` + stamp + `'::timestamptz
        AND pg_catalog.clock_timestamp() < '` + cutoff.Format(time.RFC3339Nano) + `'::timestamptz
        AND current_setting('application_name') = '` + name + `' AND ` + guard
	if err := requirePostgresReplicationTrue(ctx, commands, containerID, name, sql, false); err != nil {
		return "", err
	}
	return stamp, nil
}

func postgresReplicationRollbackArtifactGuard(identity backingchange.PostgresRollbackReplicationCleanup) string {
	role, slot := "'"+identity.Role+"'", "'"+identity.Slot+"'"
	// Historical successful forward receipts contain the role's exact comment
	// provenance. New receipts also pin its OID and forbid reuse under any name.
	roleMatch, roleOIDMatch, sessionOIDMatch := "r.rolname = "+role, "", ""
	if identity.RoleOID != 0 {
		oid := strconv.FormatUint(uint64(identity.RoleOID), 10) + "::oid"
		roleMatch += " OR r.oid = " + oid
		roleOIDMatch = " AND r.oid = " + oid
		sessionOIDMatch = " OR usesysid = " + oid
	}
	systemID, _ := strconv.ParseUint(identity.SystemID, 10, 64)
	return `current_setting('server_version_num')::integer / 10000 = 16
	 AND NOT pg_catalog.pg_is_in_recovery()
	 AND (SELECT system_identifier FROM pg_catalog.pg_control_system()) = '` + strconv.FormatInt(int64(systemID), 10) + `'::bigint
	 AND current_setting('data_directory') = '` + postgresReplicationSourcePGData + `'
	 AND ` + postgresReplicationSourceConfigMatchesSQL + `
	 AND current_setting('hba_file') = current_setting('data_directory') || '/pg_hba.conf'
	 AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_file_settings WHERE error IS NOT NULL)
	 AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_hba_file_rules WHERE error IS NOT NULL
	  OR ` + role + ` = ANY(user_name) OR '+` + identity.Role + `' = ANY(user_name)
	  OR (type IN ('host', 'hostnossl', 'hostgssenc', 'hostnogssenc')
	   AND auth_method NOT IN ('reject', 'scram-sha-256', 'md5', 'password')
	   AND (auth_method = 'trust' AND ((address = '127.0.0.1' AND netmask = '255.255.255.255')
            OR (address = '::1' AND netmask = 'ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff'))) IS NOT TRUE
       AND EXISTS (SELECT 1 FROM unnest(user_name) AS users(token)
	    WHERE token = 'all' OR left(token,1) IN ('+', '/', '@'))))
	 AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_stat_activity WHERE pid <> pg_catalog.pg_backend_pid() AND (
	  usename = ` + role + sessionOIDMatch + ` OR application_name IN (` + role + `, '` + postgresReplicationSourceRoleRetirementName(identity.Role) + `')))
	 AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_authid r WHERE (` + roleMatch + `) AND (
	  r.rolname = ` + role + roleOIDMatch + ` AND pg_catalog.shobj_description(r.oid, 'pg_authid') = '` + identity.RoleMarker + `'
	  AND ` + postgresReplicationRoleRestrictedSQL + `
	  AND NOT ` + postgresReplicationRoleMembershipsSQL + `
	  AND NOT ` + postgresReplicationRoleDependenciesSQL + `
	  AND NOT ` + postgresReplicationRoleSettingsSQL + `) IS NOT TRUE)
	 AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_replication_slots WHERE slot_name = ` + slot + ` AND (
	  ` + postgresReplicationRollbackSlotMatches(identity.RestartLSN) + `) IS NOT TRUE)`
}

func postgresReplicationRollbackSlotMatches(restartLSN string) string {
	return `slot_type = 'physical' AND NOT temporary AND NOT active AND active_pid IS NULL
	  AND plugin IS NULL AND datoid IS NULL AND confirmed_flush_lsn IS NULL AND NOT two_phase
	  AND wal_status IN ('reserved', 'extended', 'unreserved', 'lost')
	  AND (restart_lsn BETWEEN '` + restartLSN + `'::pg_lsn AND pg_catalog.pg_current_wal_flush_lsn()
	   OR wal_status = 'lost' AND restart_lsn IS NULL)`
}

func observePostgresReplicationRollbackArtifacts(
	ctx context.Context,
	commands runner.Runner,
	containerID string,
	identity backingchange.PostgresRollbackReplicationCleanup,
	guard string,
) (string, bool, error) {
	sql := `SELECT to_char(pg_catalog.pg_postmaster_start_time() AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'),
	 EXISTS (SELECT 1 FROM pg_catalog.pg_authid WHERE rolname = '` + identity.Role + `')
	 OR EXISTS (SELECT 1 FROM pg_catalog.pg_replication_slots WHERE slot_name = '` + identity.Slot + `')
	 WHERE ` + guard
	raw, err := runPostgresSlotSQL(ctx, commands, containerID, sql, true)
	defer clear(raw)
	if err != nil {
		return "", false, err
	}
	line, terminated := strings.CutSuffix(string(raw), "\n")
	stamp, present, separated := strings.Cut(line, "|")
	const timeFormat = "2006-01-02T15:04:05.000000Z"
	startedAt, err := time.Parse(timeFormat, stamp)
	if !terminated || !separated || err != nil || startedAt.IsZero() || startedAt.Format(timeFormat) != stamp ||
		(present != "t" && present != "f") {
		return "", false, postgresReplicationRollbackArtifactsRemain()
	}
	return stamp, present == "t", nil
}

func dropPostgresReplicationRollbackArtifacts(
	ctx context.Context,
	commands runner.Runner,
	containerID string,
	identity backingchange.PostgresRollbackReplicationCleanup,
	guard, postmaster string,
	startsBefore time.Time,
) error {
	// Hold the same role catalog locks as interrupted role retirement while
	// rechecking authority. Slot removal is immediate, so verify both effects
	// independently of the transaction's outcome.
	name := postgresReplicationSourceRoleRetirementName(identity.Role)
	sql := `BEGIN;
	 DO $groundplane$
	 BEGIN
	  LOCK TABLE pg_catalog.pg_authid, pg_catalog.pg_auth_members, pg_catalog.pg_db_role_setting,
	   pg_catalog.pg_shdescription IN SHARE ROW EXCLUSIVE MODE;
	  IF (current_setting('application_name') = '` + name + `'
	   AND pg_catalog.pg_postmaster_start_time() = '` + postmaster + `'::timestamptz
	   AND pg_catalog.clock_timestamp() < '` + startsBefore.Format(time.RFC3339Nano) + `'::timestamptz
	   AND ` + guard + `) IS NOT TRUE THEN
	   RAISE EXCEPTION 'rollback replication cleanup authority changed';
	  END IF;
	  IF EXISTS (SELECT 1 FROM pg_catalog.pg_replication_slots WHERE slot_name = '` + identity.Slot + `') THEN
	   PERFORM pg_catalog.pg_drop_replication_slot(slot_name) FROM pg_catalog.pg_replication_slots
	    WHERE slot_name = '` + identity.Slot + `' AND ` + postgresReplicationRollbackSlotMatches(identity.RestartLSN) + `;
	   IF NOT FOUND THEN
	    RAISE EXCEPTION 'rollback replication slot changed';
	   END IF;
	  END IF;
	  DROP ROLE IF EXISTS "` + identity.Role + `";
	 END;
	 $groundplane$;
	 COMMIT`
	raw, err := runNamedPostgresReplicationSQL(ctx, commands, containerID, sql, false, 2*1024, name)
	clear(raw)
	return err
}

func postgresReplicationRollbackArtifactsRemain() error {
	return errs.New(
		errs.KindStateConflict,
		"could not confirm retirement of the original PostgreSQL replication role and slot",
	)
}
