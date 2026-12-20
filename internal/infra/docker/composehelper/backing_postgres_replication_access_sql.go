package composehelper

import (
	"context"
	"encoding/json"
	"slices"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

type postgresProtectedSourceRules struct {
	RoleOID              uint32
	TLSReady, HBAParseOK bool
	LoadedAt             time.Time
	Rules                []postgresProtectedSourceRule
}

type postgresProtectedSourceRule struct {
	Number              int
	Type, Address, Mask string
	Database, Users     []string
	Auth                string
	Options             []string
}

func readPostgresProtectedSourceAccess(
	ctx context.Context,
	taskRunner runner.Runner,
	input PostgresReplicationProtectedAccess,
	role string,
	verify func(context.Context) error,
) (PostgresReplicationAccessObservation, error) {
	var zero PostgresReplicationAccessObservation
	id := input.Scope.Source.Target.ContainerID
	if err := verify(ctx); err != nil {
		return zero, err
	}
	query := func(ctx context.Context, id string, kind replicationQuery) ([]byte, error) {
		return runPostgresReplicationQuery(ctx, taskRunner, id, kind)
	}
	before, err := replicationIdentity(ctx, query, id)
	if err != nil || !samePostgresReplicationLineage(before, input.SlotReceipt.Source) {
		return zero, invalidReplicationProbe()
	}
	marker, err := postgresReplicationSourceRoleMarker(
		input.Scope.Attempt.ID,
		input.AppliedRevision,
		input.SourceConfig,
	)
	if err != nil {
		return zero, err
	}
	raw, err := readPostgresProtectedSourceRules(ctx, taskRunner, id, role, input.Scope.Attempt.ID, marker)
	if err != nil {
		return zero, err
	}
	defer clear(raw)
	var rules postgresProtectedSourceRules
	if json.Unmarshal(raw, &rules) != nil ||
		!matchesPostgresProtectedSourceRules(rules, input, role, time.Now().UTC()) {
		return zero, invalidReplicationProbe()
	}
	after, err := replicationIdentity(ctx, query, id)
	if err != nil || !samePostgresReplicationLineage(after, before) {
		return zero, invalidReplicationProbe()
	}
	beforeLSN, _ := postgres16protocol.ParseWALLSN(before.FlushLSN)
	afterLSN, _ := postgres16protocol.ParseWALLSN(after.FlushLSN)
	reservedLSN, _ := postgres16protocol.ParseWALLSN(input.SlotReceipt.Source.FlushLSN)
	if beforeLSN < reservedLSN || afterLSN < beforeLSN {
		return zero, invalidReplicationProbe()
	}
	if err := verify(ctx); err != nil {
		return zero, err
	}
	return PostgresReplicationAccessObservation{
		AppliedRevision: input.AppliedRevision,
		SourceConfig:    input.SourceConfig,
		Role:            role,
		RoleOID:         rules.RoleOID,
		Source:          after,
		InstalledAt:     input.InstalledAt,
		ConfigLoadedAt:  rules.LoadedAt,
		ObservedAt:      time.Now().UTC(),
	}, nil
}

func readPostgresProtectedSourceRules(
	ctx context.Context,
	taskRunner runner.Runner,
	id, role, attemptID, marker string,
) ([]byte, error) {
	if !validReplicationSlot(role) || ids.Validate(ids.KindAttempt, attemptID) != nil {
		return nil, invalidReplicationProbe()
	}
	directory := postgresReplicationSourceDirectory(attemptID)
	// The Agent derives role from the reviewed slot. Its closed syntax has
	// no quote, backslash, whitespace, or identifier metacharacters.
	sql := `SELECT json_build_object(
 'RoleOID', COALESCE((
   SELECT r.oid::bigint FROM pg_catalog.pg_authid r WHERE r.rolname = '` + role + `'
   AND ` + postgresReplicationRoleRestrictedSQL + `
   AND pg_catalog.shobj_description(r.oid, 'pg_authid') = '` + marker + `'
   AND NOT ` + postgresReplicationRoleMembershipsSQL + `
   AND NOT ` + postgresReplicationRoleDependenciesSQL + `
   AND NOT ` + postgresReplicationRoleSettingsSQL + `
 ), 0),
 'TLSReady', current_setting('server_version_num')::integer / 10000 = 16 AND NOT pg_is_in_recovery()
   AND current_setting('ssl') = 'on' AND current_setting('ssl_ca_file') = '` + directory + `/source-ca.crt'
   AND current_setting('ssl_cert_file') = '` + directory + `/server.crt'
   AND current_setting('ssl_key_file') = '` + directory + `/server.key'
   AND current_setting('ssl_min_protocol_version') IN ('TLSv1.2','TLSv1.3'),
 'LoadedAt', to_char(pg_conf_load_time() AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'),
 'HBAParseOK', NOT EXISTS (SELECT 1 FROM pg_catalog.pg_hba_file_rules WHERE error IS NOT NULL),
 'Rules', (
   SELECT json_agg(json_build_object(
    'Number', rule_number, 'Type', type, 'Database', database, 'Users', user_name,
    'Address', address, 'Mask', netmask, 'Auth', auth_method, 'Options', options
   ) ORDER BY rule_number)
   FROM pg_catalog.pg_hba_file_rules WHERE rule_number BETWEEN 1 AND 5
 ))`
	return runPostgresSlotSQL(ctx, taskRunner, id, sql, true)
}

func matchesPostgresProtectedSourceRules(
	observed postgresProtectedSourceRules,
	input PostgresReplicationProtectedAccess,
	role string,
	now time.Time,
) bool {
	if observed.RoleOID == 0 || !observed.TLSReady || !observed.HBAParseOK || observed.LoadedAt.IsZero() ||
		observed.LoadedAt.Before(input.InstalledAt) || observed.LoadedAt.After(now) || len(observed.Rules) != 5 {
		return false
	}
	expected := []postgresProtectedSourceRule{
		{
			Type:     "hostssl",
			Database: []string{"replication"},
			Address:  input.StandbyAddress.String(),
			Mask:     "255.255.255.255",
			Auth:     "cert",
			// PostgreSQL 16 reports this implicit requirement for cert authentication.
			Options: []string{"clientcert=verify-full"},
		},
		{Type: "host", Database: []string{"replication"}, Address: "all", Auth: "reject"},
		{Type: "host", Database: []string{"all"}, Address: "all", Auth: "reject"},
		{Type: "local", Database: []string{"replication"}, Auth: "reject"},
		{Type: "local", Database: []string{"all"}, Auth: "reject"},
	}
	for index, want := range expected {
		got := observed.Rules[index]
		if got.Number != index+1 || got.Type != want.Type || got.Address != want.Address || got.Mask != want.Mask ||
			got.Auth != want.Auth || !slices.Equal(got.Options, want.Options) || !slices.Equal(got.Database, want.Database) || !slices.Equal(got.Users, []string{role}) {
			return false
		}
	}
	return true
}
