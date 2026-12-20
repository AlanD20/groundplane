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
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
)

// PostgresReplicationSourceSQLRecoveryObservation describes the original
// primary. Disk HBA flags say nothing about the HBA rules loaded by PostgreSQL.
type PostgresReplicationSourceSQLRecoveryObservation = backingchange.PostgresReplicationSourceSQLRecoveryObservation

// InspectPostgresReplicationSourceSQLRecovery reads a stable SQL snapshot
// bracketed by source identity, lineage, and replacement claim checks.
func InspectPostgresReplicationSourceSQLRecovery(
	ctx context.Context,
	commands runner.Runner,
	scope PostgresReplicationSlotInput,
	slot backingchange.PostgresReplicationSlotReceipt,
	install backingchange.PostgresReplicationProtectedSourceInstallGrant,
	seedHelperID string,
	confirmClaim func(context.Context) error,
) (PostgresReplicationSourceSQLRecoveryObservation, error) {
	return inspectPostgresReplicationSourceSQLRecovery(
		ctx,
		commands,
		scope,
		slot,
		install,
		seedHelperID,
		"",
		"",
		time.Time{},
		confirmClaim,
	)
}

func inspectPostgresReplicationSourceSQLRecovery(
	ctx context.Context,
	commands runner.Runner,
	scope PostgresReplicationSlotInput,
	slot backingchange.PostgresReplicationSlotReceipt,
	install backingchange.PostgresReplicationProtectedSourceInstallGrant,
	seedHelperID, reloadName, predecessorReloadName string,
	reloadExpiredAt time.Time,
	confirmClaim func(context.Context) error,
) (PostgresReplicationSourceSQLRecoveryObservation, error) {
	return inspectGuardedPostgresReplicationSourceSQLRecovery(
		ctx,
		commands,
		scope,
		slot,
		install,
		seedHelperID,
		reloadName,
		predecessorReloadName,
		reloadExpiredAt,
		nil,
		confirmClaim,
	)
}

func inspectGuardedPostgresReplicationSourceSQLRecovery(
	ctx context.Context,
	commands runner.Runner,
	scope PostgresReplicationSlotInput,
	slot backingchange.PostgresReplicationSlotReceipt,
	install backingchange.PostgresReplicationProtectedSourceInstallGrant,
	seedHelperID, reloadName, predecessorReloadName string,
	reloadExpiredAt time.Time,
	roleGuard *postgresReplicationSourceRoleReadback,
	confirmClaim func(context.Context) error,
) (_ PostgresReplicationSourceSQLRecoveryObservation, resultErr error) {
	var zero PostgresReplicationSourceSQLRecoveryObservation
	intent, err := scope.intent()
	marker, markerErr := postgresReplicationSourceRoleMarker(scope.Attempt.ID, install.Revision, install.SourceConfig)
	now := time.Now().UTC()
	if ctx == nil || commands == nil || confirmClaim == nil || err != nil || markerErr != nil ||
		reloadName != "" && !validPostgresReplicationSourceReloadName(reloadName) ||
		predecessorReloadName != "" && (reloadName == "" || predecessorReloadName == reloadName ||
			!validPostgresReplicationSourceReloadName(predecessorReloadName)) ||
		!reloadExpiredAt.IsZero() && reloadName == "" ||
		scope.Attempt.StartedAt == nil || now.Before(scope.Attempt.Deadline) || install.ExpiresAt.After(scope.Attempt.Deadline) ||
		install.MaterialEvidence.Validate() != nil || install.Revision <= install.MaterialRevision ||
		!install.AdmittedAt.Before(install.ExpiresAt) || install.MaterialRevision <= slot.GrantRevision ||
		slot.GrantRevision <= 0 || slot.Intent != intent ||
		slot.Source.Validate() != nil || !usablePrivateStandbySlotReceipt(slot) || install.AdmittedAt.Before(slot.ObservedAt) {
		return zero, invalidReplicationProbe()
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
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
	id := scope.Source.Target.ContainerID
	query := func(ctx context.Context, id string, kind replicationQuery) ([]byte, error) {
		return runPostgresReplicationQuery(ctx, commands, id, kind)
	}
	before, err := replicationIdentity(ctx, query, id)
	if err != nil || !samePostgresReplicationLineage(before, slot.Source) {
		return zero, invalidReplicationProbe()
	}
	sql := postgresReplicationSourceSQLRecoveryQuery(
		intent.Slot,
		postgresReplicationSourceDirectory(scope.Attempt.ID),
		marker,
		install.ExpiresAt,
	)
	for _, name := range []string{reloadName, predecessorReloadName} {
		if name != "" {
			sql += "\n AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_stat_activity WHERE application_name = '" + name + "')"
		}
	}
	if !reloadExpiredAt.IsZero() {
		sql += "\n AND pg_catalog.statement_timestamp() >= '" + reloadExpiredAt.UTC().
			Format(time.RFC3339Nano) +
			"'::timestamptz"
	}
	if roleGuard != nil {
		clause, err := roleGuard.condition(intent.Slot)
		if err != nil {
			return zero, err
		}
		sql += clause
	}
	first, err := readPostgresReplicationSourceSQLRecovery(ctx, commands, id, sql)
	if err != nil {
		return zero, err
	}
	last, err := readPostgresReplicationSourceSQLRecovery(ctx, commands, id, sql)
	if err != nil || first != last {
		return zero, invalidReplicationProbe()
	}
	after, err := replicationIdentity(ctx, query, id)
	if err != nil || !samePostgresReplicationLineage(before, after) {
		return zero, invalidReplicationProbe()
	}
	beforeLSN, _ := postgres16protocol.ParseWALLSN(before.FlushLSN)
	afterLSN, _ := postgres16protocol.ParseWALLSN(after.FlushLSN)
	reservedLSN, _ := postgres16protocol.ParseWALLSN(slot.Source.FlushLSN)
	if beforeLSN < reservedLSN || afterLSN < beforeLSN {
		return zero, invalidReplicationProbe()
	}
	if err := attest(ctx); err != nil {
		return zero, err
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	last.InstallRevision, last.Source, last.Role = install.Revision, after, intent.Slot
	last.ObservedAt = time.Now().UTC()
	if last.ConfigLoadedAt.After(last.ObservedAt) {
		return zero, invalidReplicationProbe()
	}
	return last, nil
}

// The role comment is public provenance. The forward CREATE and COMMENT must
// commit together before this marker can distinguish the task's role.
func postgresReplicationSourceRoleMarker(
	attemptID string,
	installRevision int64,
	sourceConfig workexecution.Input,
) (string, error) {
	if ids.Validate(ids.KindAttempt, attemptID) != nil || installRevision <= 0 || sourceConfig.Validate() != nil {
		return "", invalidReplicationProbe()
	}
	domain := strings.Join(
		[]string{"groundplane-postgres-replication-role-v1", attemptID, strconv.FormatInt(installRevision, 10),
			sourceConfig.ID, sourceConfig.SHA256},
		"\x00",
	)
	digest := sha256.Sum256([]byte(domain))
	return "groundplane-replication:" + hex.EncodeToString(digest[:]), nil
}

const (
	postgresReplicationRoleRestrictedSQL = `r.rolcanlogin AND r.rolreplication AND NOT r.rolinherit AND NOT r.rolsuper
	 AND NOT r.rolcreaterole AND NOT r.rolcreatedb AND NOT r.rolbypassrls AND r.rolpassword IS NULL
	 AND r.rolconnlimit = -1 AND r.rolvaliduntil IS NULL`
	postgresReplicationRoleMembershipsSQL  = `EXISTS(SELECT 1 FROM pg_catalog.pg_auth_members m WHERE r.oid IN (m.roleid, m.member, m.grantor))`
	postgresReplicationRoleDependenciesSQL = `EXISTS(SELECT 1 FROM pg_catalog.pg_shdepend d
	 WHERE d.refclassid = 'pg_catalog.pg_authid'::regclass AND d.refobjid = r.oid)`
	postgresReplicationRoleSettingsSQL = `EXISTS(SELECT 1 FROM pg_catalog.pg_db_role_setting s WHERE s.setrole = r.oid)`
)

func postgresReplicationSourceSQLRecoveryQuery(role, directory, marker string, installExpiresAt time.Time) string {
	// Each interpolated value is derived from the validated attempt, install,
	// and slot intent, whose closed encodings have no SQL metacharacters.
	return `WITH role_state AS MATERIALIZED (
	 SELECT r.oid, pg_catalog.shobj_description(r.oid, 'pg_authid') = '` + marker + `' AS marked,
	  ` + postgresReplicationRoleRestrictedSQL + ` AS restricted,
	  ` + postgresReplicationRoleMembershipsSQL + ` AS memberships,
	  ` + postgresReplicationRoleDependenciesSQL + ` AS dependencies,
	  ` + postgresReplicationRoleSettingsSQL + ` AS settings,
	  EXISTS(SELECT 1 FROM pg_catalog.pg_stat_activity a WHERE a.usesysid = r.oid OR a.usename = r.rolname) AS sessions
	 FROM pg_catalog.pg_authid r WHERE r.rolname = '` + role + `'
	 ) SELECT to_char(pg_conf_load_time() AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'), coalesce(r.oid,0::oid),
	 current_setting('ssl') = 'off' AND current_setting('ssl_ca_file') = '' AND current_setting('ssl_crl_file') = ''
	  AND current_setting('ssl_crl_dir') = '' AND current_setting('ssl_passphrase_command') = ''
	  AND strpos(current_setting('ssl_cert_file'), '` + directory + `/') = 0
	  AND strpos(current_setting('ssl_key_file'), '` + directory + `/') = 0,
	 current_setting('ssl') = 'on' AND current_setting('ssl_ca_file') = '` + directory + `/source-ca.crt'
	  AND current_setting('ssl_cert_file') = '` + directory + `/server.crt'
	  AND current_setting('ssl_key_file') = '` + directory + `/server.key'
	  AND current_setting('ssl_min_protocol_version') IN ('TLSv1.2','TLSv1.3'),
	 NOT EXISTS(SELECT 1 FROM pg_catalog.pg_hba_file_rules WHERE error IS NOT NULL),
	 EXISTS(SELECT 1 FROM pg_catalog.pg_hba_file_rules WHERE '` + role + `' = ANY(user_name)
	  OR '+` + role + `' = ANY(user_name)),
	 coalesce(r.marked,false), coalesce(r.restricted,false), coalesce(r.memberships,false),
	 coalesce(r.dependencies,false), coalesce(r.settings,false), coalesce(r.sessions,false)
	 FROM (VALUES (1)) AS one(dummy) LEFT JOIN role_state r ON true
	 WHERE pg_catalog.statement_timestamp() >= '` + installExpiresAt.UTC().Format(time.RFC3339Nano) + `'::timestamptz
	  AND NOT EXISTS(SELECT 1 FROM pg_catalog.pg_stat_activity WHERE application_name = '` + role + `')
	  AND NOT EXISTS(SELECT 1 FROM pg_catalog.pg_file_settings WHERE error IS NOT NULL)
	  AND current_setting('server_version_num')::integer / 10000 = 16 AND NOT pg_is_in_recovery()
	  AND current_setting('data_directory') = '` + postgresReplicationSourcePGData + `'
	  AND current_setting('config_file') = current_setting('data_directory') || '/postgresql.conf'
	  AND current_setting('hba_file') = current_setting('data_directory') || '/pg_hba.conf'`
}

func readPostgresReplicationSourceSQLRecovery(ctx context.Context, commands runner.Runner, id, sql string,
) (PostgresReplicationSourceSQLRecoveryObservation, error) {
	raw, err := runPostgresSlotSQL(ctx, commands, id, sql, true)
	defer clear(raw)
	if err != nil {
		return PostgresReplicationSourceSQLRecoveryObservation{}, err
	}
	return parsePostgresReplicationSourceSQLRecovery(raw)
}

func parsePostgresReplicationSourceSQLRecovery(raw []byte) (PostgresReplicationSourceSQLRecoveryObservation, error) {
	var observed, zero PostgresReplicationSourceSQLRecoveryObservation
	line, terminated := strings.CutSuffix(string(raw), "\n")
	fields := strings.Split(line, "|")
	if !terminated || len(fields) != 12 {
		return zero, invalidReplicationProbe()
	}
	const loadTimeFormat = "2006-01-02T15:04:05.000000Z"
	loadedAt, err := time.Parse(loadTimeFormat, fields[0])
	oid, oidErr := strconv.ParseUint(fields[1], 10, 32)
	if err != nil || loadedAt.IsZero() || loadedAt.Format(loadTimeFormat) != fields[0] || oidErr != nil ||
		strconv.FormatUint(oid, 10) != fields[1] {
		return zero, invalidReplicationProbe()
	}
	observed.ConfigLoadedAt, observed.RoleOID = loadedAt, uint32(oid)
	flags := []*bool{&observed.BaselineTLS, &observed.ProtectedTLS, &observed.DiskHBAParseOK, &observed.DiskHBAHasRole,
		&observed.RoleMarked, &observed.RoleRestricted, &observed.RoleMemberships,
		&observed.RoleDepends, &observed.RoleSettings, &observed.RoleSessions}
	for index, field := range fields[2:] {
		if field != "t" && field != "f" || oid == 0 && index >= 4 && field == "t" {
			return zero, invalidReplicationProbe()
		}
		*flags[index] = field == "t"
	}
	if observed.BaselineTLS && observed.ProtectedTLS {
		return zero, invalidReplicationProbe()
	}
	return observed, nil
}
