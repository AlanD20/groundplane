package composehelper

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/mysql84protocol"
)

const mysqlPrivateRestorePolicy = `CURRENT_USER() = 'root@localhost' AND @@global.general_log = 0
AND @@global.slow_query_log = 0 AND @@global.log_raw = 0 AND @@global.require_secure_transport = 1
AND @@global.event_scheduler = 'OFF' AND @@global.bind_address = '127.0.0.1' AND @@global.skip_name_resolve = 1
AND COALESCE(@@global.mandatory_roles, '') = '' AND @@global.lower_case_table_names = 0
AND NOT EXISTS (SELECT 1 FROM information_schema.plugins WHERE PLUGIN_STATUS = 'ACTIVE' AND PLUGIN_TYPE = 'AUDIT')
AND NOT EXISTS (SELECT 1 FROM mysql.component)`

// Observe the raw database grant keys. With partial_revokes disabled, a
// backslash in a stored key distinguishes a literal underscore from a wildcard.
const mysqlPrivateRestoreCatalog = `SELECT JSON_OBJECT(
 'version', VERSION(), 'uuid', @@global.server_uuid,
 'policy', IF((` + mysqlPrivateRestorePolicy + `), 1, 0), 'partial_revokes', IF(@@global.partial_revokes, 1, 0),
 'databases', COALESCE((SELECT JSON_ARRAYAGG(s.SCHEMA_NAME) FROM information_schema.schemata s WHERE BINARY s.SCHEMA_NAME IN (($OWNERS))), JSON_ARRAY()),
 'accounts', COALESCE((SELECT JSON_ARRAYAGG(JSON_OBJECT(
  'user', u.User, 'host', u.Host, 'plugin', u.plugin,
  'flags', 128 + IF(u.account_locked='Y', 1, 0)
   + IF(JSON_CONTAINS_PATH(u.User_attributes, 'one', '$.additional_password'), 2, 0)
   + IF((u.Grant_priv='Y' OR EXISTS (SELECT 1 FROM mysql.global_grants g WHERE g.User = u.User AND g.Host = u.Host)
       OR EXISTS (SELECT 1 FROM information_schema.user_privileges p
                  WHERE p.GRANTEE = CONCAT(QUOTE(u.User), '@', QUOTE(u.Host)) AND p.PRIVILEGE_TYPE <> 'USAGE')), 4, 0)
   + IF((EXISTS (SELECT 1 FROM mysql.role_edges r WHERE (r.FROM_USER = u.User AND r.FROM_HOST = u.Host) OR (r.TO_USER = u.User AND r.TO_HOST = u.Host))
       OR EXISTS (SELECT 1 FROM mysql.proxies_priv p WHERE (p.User = u.User AND p.Host = u.Host) OR (p.Proxied_user = u.User AND p.Proxied_host = u.Host))), 8, 0)
   + IF(u.ssl_type <> '' OR COALESCE(JSON_LENGTH(JSON_REMOVE(u.User_attributes, '$.additional_password', '$.metadata')), 0) <> 0, 16, 0)
   + IF((EXISTS (SELECT 1 FROM mysql.tables_priv p WHERE p.User = u.User AND p.Host = u.Host)
       OR EXISTS (SELECT 1 FROM mysql.columns_priv p WHERE p.User = u.User AND p.Host = u.Host)
       OR EXISTS (SELECT 1 FROM mysql.procs_priv p WHERE p.User = u.User AND p.Host = u.Host)), 32, 0),
  'grants', COALESCE((SELECT JSON_ARRAYAGG(JSON_OBJECT('database', d.Db, 'flags', 4
   + IF(d.Select_priv='Y' AND d.Insert_priv='Y' AND d.Update_priv='Y' AND d.Delete_priv='Y'
        AND d.Create_priv='Y' AND d.Drop_priv='Y' AND d.References_priv='Y' AND d.Index_priv='Y'
        AND d.Alter_priv='Y' AND d.Create_tmp_table_priv='Y' AND d.Lock_tables_priv='Y'
        AND d.Create_view_priv='Y' AND d.Show_view_priv='Y' AND d.Create_routine_priv='Y'
        AND d.Alter_routine_priv='Y' AND d.Execute_priv='Y' AND d.Event_priv='Y' AND d.Trigger_priv='Y', 1, 0)
   + IF(d.Grant_priv='Y', 2, 0))) FROM mysql.db d WHERE d.User = u.User AND d.Host = u.Host), JSON_ARRAY())
 )) FROM mysql.user u WHERE BINARY u.User IN (($OWNERS))), JSON_ARRAY())
);
`

func mysqlPrivateRestoreCatalogQuery(review MySQLRestoreAccessReview) ([]byte, error) {
	if review.Closure.Validate() != nil || len(review.Credentials) == 0 ||
		len(review.Credentials) > maximumMySQLCandidateAccessOwners {
		return nil, invalidMySQLRestoreAccess()
	}
	owners := make([]string, len(review.Credentials))
	for i, owner := range review.Credentials {
		if !validMySQLRestoreCredential(owner) {
			return nil, invalidMySQLRestoreAccess()
		}
		owners[i] = "'" + owner.Account + "'"
	}
	return []byte(strings.ReplaceAll(mysqlPrivateRestoreCatalog, "($OWNERS)", strings.Join(owners, ","))), nil
}

type mysqlPrivateRestoreCatalogResult struct {
	Version        string                       `json:"version"`
	UUID           string                       `json:"uuid"`
	Policy         int                          `json:"policy"`
	PartialRevokes *uint8                       `json:"partial_revokes"`
	Databases      []string                     `json:"databases"`
	Accounts       []mysqlPrivateRestoreAccount `json:"accounts"`
}

type mysqlPrivateRestoreAccount struct {
	User   string                     `json:"user"`
	Host   string                     `json:"host"`
	Plugin string                     `json:"plugin"`
	Flags  uint8                      `json:"flags"`
	Grants []mysqlPrivateRestoreGrant `json:"grants"`
}

type mysqlPrivateRestoreGrant struct {
	Database string `json:"database"`
	Flags    uint8  `json:"flags"`
}

func (transport mysqlRestorePrivateTransport) readCatalog(
	ctx context.Context,
	query, password []byte,
) (MySQLRestoreAccessCatalog, error) {
	raw, err := transport.run(ctx, password, nil, query)
	if err != nil {
		return MySQLRestoreAccessCatalog{}, err
	}
	defer clear(raw)
	return transport.decodeCatalog(raw)
}

func (transport mysqlRestorePrivateTransport) decodeCatalog(raw []byte) (MySQLRestoreAccessCatalog, error) {
	var zero MySQLRestoreAccessCatalog
	var observed mysqlPrivateRestoreCatalogResult
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&observed) != nil || decoder.Decode(new(json.RawMessage)) != io.EOF || observed.Policy != 1 ||
		observed.UUID != transport.identity.ServerUUID || observed.Version != transport.input.Restored.Boot.ServerVersion ||
		mysql84protocol.ValidateObservedServerVersion(
			observed.Version,
		) != nil || observed.PartialRevokes == nil || *observed.PartialRevokes > 1 ||
		observed.Databases == nil || observed.Accounts == nil || len(observed.Databases) > len(transport.input.Review.Credentials) ||
		len(observed.Accounts) > 2*len(transport.input.Review.Credentials) {
		return zero, invalidMySQLRestoreAccess()
	}
	mode := MySQLRestoreEscapedDatabaseGrants
	if *observed.PartialRevokes != 0 {
		mode = MySQLRestoreLiteralDatabaseGrants
	}
	catalog := MySQLRestoreAccessCatalog{Identity: transport.identity, Complete: true, CredentialSQLRedacted: true,
		GrantMode: mode, Databases: observed.Databases}
	for _, account := range observed.Accounts {
		if account.User == "" || account.Host == "" || account.Plugin == "" || account.Flags < 128 ||
			account.Flags > 191 ||
			account.Grants == nil {
			return zero, invalidMySQLRestoreAccess()
		}
		target := MySQLRestoreAccessAccount{
			User:                  account.User,
			Host:                  account.Host,
			AuthenticationPlugin:  account.Plugin,
			Locked:                account.Flags&1 != 0,
			SecondaryPassword:     account.Flags&2 != 0,
			GlobalOrSystemAccess:  account.Flags&4 != 0,
			RoleOrProxy:           account.Flags&8 != 0,
			Restricted:            account.Flags&16 != 0,
			OtherObjectPrivileges: account.Flags&32 != 0,
		}
		for _, grant := range account.Grants {
			if grant.Flags < 4 || grant.Flags > 7 || grant.Database == "" {
				return zero, invalidMySQLRestoreAccess()
			}
			target.DatabaseGrants = append(
				target.DatabaseGrants,
				MySQLRestoreDatabaseGrant{
					DatabaseKey: grant.Database,
					All:         grant.Flags&1 != 0,
					GrantOption: grant.Flags&2 != 0,
				},
			)
		}
		catalog.Accounts = append(catalog.Accounts, target)
	}
	return catalog, nil
}

func (transport mysqlRestorePrivateTransport) apply(
	ctx context.Context,
	password, mutation []byte,
	mode MySQLRestoreGrantMode,
) error {
	// The fixed client aborts on a SQL error and has automatic reconnect
	// disabled. Assigning NULL to sql_log_bin rejects a different server or
	// logging configuration before reading any credential-bearing statement.
	partial := "0"
	if mode == MySQLRestoreLiteralDatabaseGrants {
		partial = "1"
	}
	guard := []byte("SET SESSION sql_log_bin = IF((" + mysqlPrivateRestorePolicy + ") AND @@global.server_uuid = '" +
		transport.identity.ServerUUID + "' AND @@global.partial_revokes = " + partial + ", 0, NULL);\n" +
		"SET SESSION sql_log_off = ON;\n" +
		"UPDATE performance_schema.threads SET INSTRUMENTED = 'NO', HISTORY = 'NO' WHERE PROCESSLIST_ID = CONNECTION_ID();\n" +
		"SET SESSION sql_log_bin = IF(@@global.performance_schema = 0 OR EXISTS (SELECT 1 FROM performance_schema.threads " +
		"WHERE PROCESSLIST_ID = CONNECTION_ID() AND INSTRUMENTED = 'NO' AND HISTORY = 'NO'), 0, NULL);\n")
	output, err := transport.run(ctx, password, guard, mutation)
	defer clear(output)
	if err != nil {
		return err
	}
	if len(output) != 0 {
		return invalidMySQLRestoreAccess()
	}
	return nil
}
