package composehelper

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/mysqlinstancebackup"
	"github.com/AlanD20/groundplane/internal/infra/docker/mysqlrestorecandidate"
)

func TestPrivateMySQLRestoreAccessTransportSeparatesReadbackAndMutation(t *testing.T) {
	input, storage := privateMySQLAccessTransportFixture(t)
	var step int
	drift := false
	fake := runner.NewFake()
	fake.RunFunc = func(_ context.Context, options runner.RunCmdOpts) (runner.Result, error) {
		step++
		if !bytes.HasPrefix(options.Stdin, []byte("fixture-bootstrap\n")) || !options.ReplaceEnv ||
			strings.Contains(strings.Join(options.Args, " "), "fixture-private-pass") ||
			strings.Contains(strings.Join(options.Env, " "), "fixture-bootstrap") {
			t.Fatal("private SQL was not confined to stdin")
		}
		switch step {
		case 1:
			if bytes.Contains(options.Stdin, []byte("fixture-private-pass")) {
				t.Fatal("preflight catalog contained a consumer password")
			}
			return runner.Result{Stdout: privateMySQLAccessCatalogFixture(t, input, 0)}, nil
		case 2:
			if !bytes.Contains(options.Stdin, []byte("fixture-private-pass")) ||
				!bytes.Contains(options.Stdin, []byte("SET SESSION sql_log_bin = IF(")) ||
				!bytes.Contains(options.Stdin, []byte("INSTRUMENTED = 'NO', HISTORY = 'NO'")) ||
				bytes.Contains(options.Stdin, []byte("ACCOUNT UNLOCK")) {
				t.Fatal("password SQL did not follow its same-session logging guards")
			}
		case 3:
			return runner.Result{Stdout: privateMySQLAccessCatalogFixture(t, input, 1)}, nil
		case 4:
			if !bytes.Contains(options.Stdin, []byte("ACCOUNT UNLOCK")) ||
				bytes.Contains(options.Stdin, []byte("fixture-private-pass")) {
				t.Fatal("unlock did not consume only the verified locked catalog")
			}
		case 5:
			return runner.Result{Stdout: privateMySQLAccessCatalogFixture(t, input, 2)}, nil
		default:
			t.Fatal("unexpected additional private SQL call")
		}
		return runner.Result{}, nil
	}
	run := func() (MySQLRestoreAccessCatalog, error) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		return reconcilePrivateMySQLRestoreAccess(ctx, fake, input, func(context.Context) error { return nil },
			func(context.Context) (mysqlrestorecandidate.HandoffStorage, error) {
				observed := storage
				if drift && step == 2 {
					observed.Inode++
				}
				return observed, nil
			}, privateMySQLAccessBootstrap, privateMySQLAccessPassword)
	}
	catalog, err := run()
	if err != nil || step != 5 || len(catalog.Accounts) != 2 || catalog.Accounts[0].Locked ||
		catalog.Accounts[1].Locked {
		t.Fatalf("exact private restore grant matrix did not settle: %v", err)
	}
	step, drift = 0, true
	if _, err := run(); err == nil || step != 2 {
		t.Fatal("changed storage permitted a follow-up read or unlock")
	}
}

func TestPrivateMySQLRestoreAccessTransportMasksDiagnosticsAndRejectsUnsafeCatalog(t *testing.T) {
	input, storage := privateMySQLAccessTransportFixture(t)
	for _, fault := range []string{"raw failure", "raw logging", "missing identity"} {
		t.Run(fault, func(t *testing.T) {
			fake := runner.NewFake()
			calls := 0
			fake.RunFunc = func(context.Context, runner.RunCmdOpts) (runner.Result, error) {
				calls++
				switch fault {
				case "raw failure":
					return runner.Result{
							Stdout: []byte("fixture-private-pass"),
							Stderr: []byte("fixture-bootstrap"),
						}, errors.New(
							"fixture-private-pass",
						)
				case "raw logging":
					raw := privateMySQLAccessCatalogFixture(t, input, 0)
					return runner.Result{Stdout: bytes.Replace(raw, []byte(`"policy":1`), []byte(`"policy":0`), 1)}, nil
				default:
					raw := privateMySQLAccessCatalogFixture(t, input, 0)
					return runner.Result{
						Stdout: bytes.Replace(
							raw,
							[]byte(input.Restored.Boot.Runtime.ServerUUID),
							[]byte("another instance"),
							1,
						),
					}, nil
				}
			}
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			_, err := reconcilePrivateMySQLRestoreAccess(
				ctx,
				fake,
				input,
				func(context.Context) error { return nil },
				func(context.Context) (mysqlrestorecandidate.HandoffStorage, error) { return storage, nil },
				privateMySQLAccessBootstrap,
				func(MySQLRestoreCredentialGeneration, func([]byte) error) error {
					t.Fatal("unsafe catalog opened a current credential")
					return nil
				},
			)
			if err == nil || calls != 1 || strings.Contains(err.Error(), "fixture-") {
				t.Fatal("unsafe input reached a second phase or raw diagnostics escaped")
			}
		})
	}
}

func privateMySQLAccessTransportFixture(
	t *testing.T,
) (MySQLRestorePrivateAccess, mysqlrestorecandidate.HandoffStorage) {
	t.Helper()
	review, prior := mysqlRestoreAccessFixture(t)
	return MySQLRestorePrivateAccess{Review: review,
		Launch: mysqlrestorecandidate.Launch{ContainerID: prior.Identity.ContainerID, DataVolume: "private-data"},
		Restored: mysqlrestorecandidate.RestoredEvidence{
			Boot: mysqlrestorecandidate.BootEvidence{ServerVersion: "8.4.13",
				Runtime: mysqlinstancebackup.Runtime{
					ContainerID: prior.Identity.ContainerID,
					StartedAt:   prior.Identity.StartedAt,
					ServerUUID:  prior.Identity.ServerUUID,
				},
			},
		},
	}, mysqlrestorecandidate.HandoffStorage{VolumeName: "private-data", Device: prior.Identity.DataDevice, Inode: prior.Identity.DataInode}
}

func privateMySQLAccessCatalogFixture(t *testing.T, input MySQLRestorePrivateAccess, phase int) []byte {
	t.Helper()
	partial := uint8(0)
	first, next := input.Review.Credentials[0], input.Review.Credentials[1]
	catalog := mysqlPrivateRestoreCatalogResult{
		Version:        input.Restored.Boot.ServerVersion,
		UUID:           input.Restored.Boot.Runtime.ServerUUID,
		Policy:         1,
		PartialRevokes: &partial,
		Databases:      []string{first.Database, next.Database},
		Accounts:       []mysqlPrivateRestoreAccount{},
	}
	if phase == 0 {
		catalog.Accounts = []mysqlPrivateRestoreAccount{
			{User: first.Account, Host: "%", Plugin: "caching_sha2_password", Flags: 130,
				Grants: []mysqlPrivateRestoreGrant{{Database: "archive", Flags: 5}}},
		}
	} else {
		flags := uint8(128)
		if phase == 1 {
			flags++
		}
		grant := func(database string) mysqlPrivateRestoreGrant {
			return mysqlPrivateRestoreGrant{Database: mysqlRestoreDatabaseKey(database, MySQLRestoreEscapedDatabaseGrants), Flags: 5}
		}
		catalog.Accounts = []mysqlPrivateRestoreAccount{
			{User: first.Account, Host: "%", Plugin: "caching_sha2_password", Flags: flags, Grants: []mysqlPrivateRestoreGrant{grant(first.Database), grant(next.Database)}},
			{User: next.Account, Host: "%", Plugin: "caching_sha2_password", Flags: flags, Grants: []mysqlPrivateRestoreGrant{grant(next.Database)}},
		}
	}
	encoded, err := json.Marshal(catalog)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}

func privateMySQLAccessBootstrap(consume func([]byte) error) error {
	return consume([]byte("fixture-bootstrap"))
}

func privateMySQLAccessPassword(_ MySQLRestoreCredentialGeneration, consume func([]byte) error) error {
	return consume([]byte("fixture-private-pass"))
}
