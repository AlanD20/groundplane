package composehelper

import (
	"bytes"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestMySQLRestoreAccessReconcilesAndUnlocksOnlyVerifiedCurrentGrants(t *testing.T) {
	review, before := mysqlRestoreAccessFixture(t)
	for _, mode := range []MySQLRestoreGrantMode{MySQLRestoreEscapedDatabaseGrants, MySQLRestoreLiteralDatabaseGrants} {
		before.GrantMode = mode
		plan, err := PrepareMySQLRestoreAccessPlan(review, before)
		if err != nil {
			t.Fatal(err)
		}
		first, next := review.Credentials[0], review.Credentials[1]
		secret := []byte("local-only'back\\slash")
		var consumed []byte
		opened := 0
		err = plan.WithLockedSQL(func(generation MySQLRestoreCredentialGeneration, consume func([]byte) error) error {
			if generation != review.Credentials[opened].Generation {
				t.Fatal("requested a different sealed credential generation")
			}
			opened++
			return consume(secret)
		}, func(sql []byte) error {
			consumed = sql
			account := mysqlRestoreAccount(first.Account)
			lock := bytes.Index(sql, []byte("ALTER USER "+account+" ACCOUNT LOCK;"))
			revoke := bytes.Index(sql, []byte("REVOKE IF EXISTS ALL PRIVILEGES, GRANT OPTION FROM "+account))
			database := next.Database
			if mode == MySQLRestoreEscapedDatabaseGrants {
				database = strings.ReplaceAll(database, "_", `\_`)
			}
			grant := bytes.Index(sql, []byte("GRANT ALL PRIVILEGES ON `"+database+"`.* TO "+account))
			if lock < 0 || revoke <= lock || grant <= revoke || !bytes.Contains(sql, []byte("DISCARD OLD PASSWORD;")) ||
				!bytes.Contains(sql, []byte("CREATE USER "+mysqlRestoreAccount(next.Account))) ||
				!bytes.Contains(
					sql,
					[]byte(`'local-only''back\slash'`),
				) || bytes.Contains(sql, []byte("ACCOUNT UNLOCK")) ||
				bytes.Contains(
					sql,
					[]byte("DROP USER"),
				) || bytes.Contains(sql, []byte("root")) || bytes.Contains(sql, []byte("archive-only")) {
				t.Fatal("private SQL omitted an approved operation or addressed an unreviewed account or grant")
			}
			return nil
		})
		if err != nil || opened != len(review.Credentials) || len(consumed) == 0 ||
			bytes.Count(consumed, []byte{0}) != len(consumed) {
			t.Fatalf("protected input was unavailable, incomplete, or left after use: %v", err)
		}
		if _, err := plan.UnlockSQL(before); err == nil {
			t.Fatal("archive-era account privileges allowed unlock")
		}
		locked := before
		locked.Accounts = []MySQLRestoreAccessAccount{
			{
				User:                 first.Account,
				Host:                 "%",
				Locked:               true,
				AuthenticationPlugin: "caching_sha2_password",
				DatabaseGrants: []MySQLRestoreDatabaseGrant{
					{
						DatabaseKey: mysqlRestoreDatabaseKey(first.Database, mode),
						All:         true,
					}, {DatabaseKey: mysqlRestoreDatabaseKey(next.Database, mode), All: true},
				},
			},
			{
				User:                 next.Account,
				Host:                 "%",
				Locked:               true,
				AuthenticationPlugin: "caching_sha2_password",
				DatabaseGrants: []MySQLRestoreDatabaseGrant{
					{DatabaseKey: mysqlRestoreDatabaseKey(next.Database, mode), All: true},
				},
			},
		}
		changed := locked
		changed.Identity.DataInode++
		if _, err := plan.UnlockSQL(changed); err == nil {
			t.Fatal("changed candidate storage received unlock SQL")
		}
		locked.Accounts[0].DatabaseGrants[0].GrantOption = true
		if _, err := plan.UnlockSQL(locked); err == nil {
			t.Fatal("retained grant option allowed unlock")
		}
		locked.Accounts[0].DatabaseGrants[0].GrantOption = false
		unlock, err := plan.UnlockSQL(locked)
		if err != nil || bytes.Count(unlock, []byte("ACCOUNT UNLOCK")) != 2 ||
			bytes.Contains(unlock, []byte("IDENTIFIED")) {
			t.Fatalf("approved locked cohort could not unlock: %v", err)
		}
		for index := range locked.Accounts {
			locked.Accounts[index].Locked = false
		}
		if err := plan.VerifyUnlocked(locked); err != nil {
			t.Fatal(err)
		}
	}
}

func TestMySQLRestoreAccessRejectsForeignPrincipalsAndProtectsDiagnostics(t *testing.T) {
	for _, trial := range []struct {
		name string
		edit func(*MySQLRestoreAccessReview, *MySQLRestoreAccessCatalog)
	}{
		{"wrong Attach generation", func(review *MySQLRestoreAccessReview, _ *MySQLRestoreAccessCatalog) {
			value := &review.Credentials[0]
			value.Account, value.Database = "root", "root"
		}},
		{"foreign host principal", func(_ *MySQLRestoreAccessReview, catalog *MySQLRestoreAccessCatalog) {
			catalog.Accounts = append(catalog.Accounts, MySQLRestoreAccessAccount{User: catalog.Accounts[0].User, Host: "localhost"})
		}},
		{"system privileges", func(_ *MySQLRestoreAccessReview, catalog *MySQLRestoreAccessCatalog) {
			catalog.Accounts[0].GlobalOrSystemAccess = true
		}},
		{"roles or proxy", func(_ *MySQLRestoreAccessReview, catalog *MySQLRestoreAccessCatalog) {
			catalog.Accounts[0].RoleOrProxy = true
		}},
		{"mandatory role", func(_ *MySQLRestoreAccessReview, catalog *MySQLRestoreAccessCatalog) { catalog.MandatoryRoles = true }},
		{"logging unverified", func(_ *MySQLRestoreAccessReview, catalog *MySQLRestoreAccessCatalog) {
			catalog.CredentialSQLRedacted = false
		}},
		{"missing approved database", func(_ *MySQLRestoreAccessReview, catalog *MySQLRestoreAccessCatalog) {
			catalog.Databases = catalog.Databases[:1]
		}},
	} {
		t.Run(trial.name, func(t *testing.T) {
			review, catalog := mysqlRestoreAccessFixture(t)
			trial.edit(&review, &catalog)
			if _, err := PrepareMySQLRestoreAccessPlan(review, catalog); err == nil {
				t.Fatal("unsafe catalog could be reconciled")
			}
		})
	}
	review, catalog := mysqlRestoreAccessFixture(t)
	plan, err := PrepareMySQLRestoreAccessPlan(review, catalog)
	if err != nil {
		t.Fatal(err)
	}
	const sensitive = "my fake credential"
	opener := func(_ MySQLRestoreCredentialGeneration, consume func([]byte) error) error {
		return consume([]byte(sensitive))
	}
	if err := plan.WithLockedSQL(opener, func([]byte) error { return errors.New(sensitive) }); err == nil ||
		strings.Contains(err.Error(), sensitive) {
		t.Fatal("raw diagnostic escaped the protected SQL boundary")
	}
	if err := plan.WithLockedSQL(func(_ MySQLRestoreCredentialGeneration, consume func([]byte) error) error {
		return consume([]byte("invalid\npassword"))
	}, func([]byte) error { t.Fatal("invalid password reached the SQL consumer"); return nil }); err == nil {
		t.Fatal("invalid password was accepted")
	}
}

func mysqlRestoreAccessFixture(t *testing.T) (MySQLRestoreAccessReview, MySQLRestoreAccessCatalog) {
	t.Helper()
	at := time.Unix(1_750_000_000, 0).UTC()
	first, next := ids.NewAt(ids.KindAttach, at, 1), ids.NewAt(ids.KindAttach, at, 2)
	name := func(service, attach string) string { return service + "_" + strings.ToLower(attach[14:20]) }
	firstName, nextName := name("app_Core", first), name("reporting", next)
	generation := func(attach string) MySQLRestoreCredentialGeneration {
		return MySQLRestoreCredentialGeneration{
			AttachID:         attach,
			Revision:         9,
			CiphertextSHA256: strings.Repeat("d", 64),
		}
	}
	return MySQLRestoreAccessReview{
			Closure: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("e", 64)},
			Credentials: []MySQLRestoreCredential{
				{
					Generation:     generation(first),
					Account:        firstName,
					Database:       firstName,
					GrantAttachIDs: []string{next},
				},
				{Generation: generation(next), Account: nextName, Database: nextName},
			},
		}, MySQLRestoreAccessCatalog{
			Identity: MySQLRestoreAccessIdentity{ContainerID: strings.Repeat("f", 64),
				ServerUUID: "11111111-2222-3333-4444-555555555555", StartedAt: at, DataDevice: 5, DataInode: 16},
			Complete:              true,
			CredentialSQLRedacted: true,
			GrantMode:             MySQLRestoreEscapedDatabaseGrants,
			Databases:             []string{firstName, nextName},
			Accounts: []MySQLRestoreAccessAccount{
				{User: firstName, Host: "%", SecondaryPassword: true, OtherObjectPrivileges: true,
					DatabaseGrants: []MySQLRestoreDatabaseGrant{{DatabaseKey: "archive-only", All: true}}},
				{User: "root", Host: "localhost", GlobalOrSystemAccess: true},
			},
		}
}
