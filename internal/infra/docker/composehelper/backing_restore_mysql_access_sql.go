package composehelper

import (
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/AlanD20/groundplane/pkg/errs"
)

const mysqlRestorePasswordLimit = 256

// WithLockedSQL lends one private SQL input buffer to an authenticated stdin
// consumer. The consumer must abort on the first statement error and never
// echo input or raw diagnostics. This phase deliberately leaves every account
// locked until the exact rebuilt account and database grants are read back.
func (plan MySQLRestoreAccessPlan) WithLockedSQL(open func(MySQLRestoreCredentialGeneration, func([]byte) error) error,
	use func([]byte) error,
) error {
	if len(plan.owners) == 0 || open == nil || use == nil {
		return invalidMySQLRestoreAccess()
	}
	// Preallocate for the bounded owner and grant counts so appending secrets
	// cannot abandon older backing arrays containing a password.
	sql := make([]byte, 0, len(plan.owners)*4096)
	defer func() { clear(sql) }()
	sql = append(sql, "SET SESSION sql_log_bin=OFF;\nSET SESSION sql_mode='NO_BACKSLASH_ESCAPES';\n"...)
	for _, owner := range plan.owners {
		if owner.exists {
			sql = append(sql, "ALTER USER "+mysqlRestoreAccount(owner.credential.Account)+" ACCOUNT LOCK;\n"...)
		}
	}
	for _, owner := range plan.owners {
		account := mysqlRestoreAccount(owner.credential.Account)
		verb := "CREATE USER "
		if owner.exists {
			verb = "ALTER USER "
		}
		sql = append(sql, verb+account+" IDENTIFIED WITH caching_sha2_password BY '"...)
		var consumed bool
		var invalid bool
		if err := open(owner.credential.Generation, func(password []byte) error {
			if consumed || !validMySQLRestorePassword(password) {
				invalid = true
				return invalidMySQLRestoreAccess()
			}
			consumed = true
			for _, character := range password {
				if character == '\'' {
					sql = append(sql, '\'')
				}
				sql = append(sql, character)
			}
			return nil
		}); err != nil || invalid || !consumed {
			return invalidMySQLRestoreAccess()
		}
		sql = append(sql, "' ACCOUNT LOCK;\n"...)
		if owner.exists {
			if owner.before.SecondaryPassword {
				sql = append(sql, "ALTER USER "+account+" DISCARD OLD PASSWORD;\n"...)
			}
			sql = append(sql, "REVOKE IF EXISTS ALL PRIVILEGES, GRANT OPTION FROM "+account+";\n"...)
		}
		for _, database := range owner.databases {
			key := mysqlRestoreDatabaseKey(database, plan.mode)
			sql = append(sql, "GRANT ALL PRIVILEGES ON `"+key+"`.* TO "+account+";\n"...)
		}
	}
	if err := use(sql); err != nil {
		return errs.New(errs.KindStorageUnavailable, "MySQL candidate locked credential reconciliation failed")
	}
	return nil
}

// UnlockSQL returns a separate, nonsecret mutation only after the current
// private candidate proves the exact restricted access matrix while locked.
func (plan MySQLRestoreAccessPlan) UnlockSQL(catalog MySQLRestoreAccessCatalog) ([]byte, error) {
	if err := plan.validateAccessReadback(catalog, true); err != nil {
		return nil, err
	}
	sql := []byte("SET SESSION sql_log_bin=OFF;\n")
	for _, owner := range plan.owners {
		sql = append(sql, "ALTER USER "+mysqlRestoreAccount(owner.credential.Account)+" ACCOUNT UNLOCK;\n"...)
	}
	return sql, nil
}

// VerifyUnlocked validates final account and grant structure. Authentication
// with each current password remains a separate required private SQL probe.
func (plan MySQLRestoreAccessPlan) VerifyUnlocked(catalog MySQLRestoreAccessCatalog) error {
	return plan.validateAccessReadback(catalog, false)
}

func (plan MySQLRestoreAccessPlan) validateAccessReadback(catalog MySQLRestoreAccessCatalog, locked bool) error {
	if len(plan.owners) == 0 || !validMySQLRestoreAccessCatalog(catalog) || plan.mode != catalog.GrantMode ||
		!sameMySQLRestoreAccessIdentity(plan.identity, catalog.Identity) {
		return invalidMySQLRestoreAccess()
	}
	for _, owner := range plan.owners {
		var match *MySQLRestoreAccessAccount
		for index := range catalog.Accounts {
			account := &catalog.Accounts[index]
			if account.User == owner.credential.Account {
				if match != nil || !modifiableMySQLRestoreAccount(*account) {
					return invalidMySQLRestoreAccess()
				}
				match = account
			}
		}
		if match == nil || match.Locked != locked || match.AuthenticationPlugin != "caching_sha2_password" ||
			match.SecondaryPassword ||
			match.OtherObjectPrivileges ||
			len(match.DatabaseGrants) != len(owner.databases) {
			return invalidMySQLRestoreAccess()
		}
		for _, database := range owner.databases {
			if !slices.Contains(catalog.Databases, database) ||
				!slices.Contains(match.DatabaseGrants, MySQLRestoreDatabaseGrant{
					DatabaseKey: mysqlRestoreDatabaseKey(database, plan.mode), All: true,
				}) {
				return invalidMySQLRestoreAccess()
			}
		}
	}
	return nil
}

func sameMySQLRestoreAccessIdentity(left, right MySQLRestoreAccessIdentity) bool {
	return left.ContainerID == right.ContainerID && left.ServerUUID == right.ServerUUID &&
		left.StartedAt.Equal(right.StartedAt) &&
		left.DataDevice == right.DataDevice &&
		left.DataInode == right.DataInode
}

func mysqlRestoreAccount(user string) string { return "'" + user + "'@'%'" }

func mysqlRestoreDatabaseKey(database string, mode MySQLRestoreGrantMode) string {
	if mode == MySQLRestoreEscapedDatabaseGrants {
		return strings.ReplaceAll(database, "_", `\_`)
	}
	return database
}

func validMySQLRestorePassword(password []byte) bool {
	if len(password) == 0 || len(password) > mysqlRestorePasswordLimit || !utf8.Valid(password) {
		return false
	}
	for _, character := range password {
		if character < 0x20 || character == 0x7f {
			return false
		}
	}
	return true
}
