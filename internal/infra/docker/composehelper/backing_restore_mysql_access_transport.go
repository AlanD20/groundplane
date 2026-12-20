package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/mysqlrestorecandidate"
	"github.com/AlanD20/groundplane/pkg/errs"
)

const mysqlAccessTransportReplyLimit = 64 * 1024

// MySQLRestorePrivateAccess binds reconciliation to the verified pre-handoff
// restore, while the candidate is running on its Task-owned isolated network.
// A dormant adopted replacement is not a valid input for this private phase.
type MySQLRestorePrivateAccess struct {
	Request  mysqlrestorecandidate.Request
	Launch   mysqlrestorecandidate.Launch
	Restored mysqlrestorecandidate.RestoredEvidence
	Review   MySQLRestoreAccessReview
}

// ReconcilePrivateMySQLRestoreAccess executes only generated reconciliation
// statements over a root socket on the exact accepted private candidate.
// confirm must recheck the authenticated, current VerifyCandidate authority.
// The two open callbacks lend plaintext only for their exact protected purpose.
func ReconcilePrivateMySQLRestoreAccess(
	ctx context.Context,
	commands runner.Runner,
	candidate *mysqlrestorecandidate.Executor,
	input MySQLRestorePrivateAccess,
	confirm func(context.Context) error,
	openBootstrap func(func([]byte) error) error,
	openCredential func(MySQLRestoreCredentialGeneration, func([]byte) error) error,
) (MySQLRestoreAccessCatalog, error) {
	if candidate == nil {
		return MySQLRestoreAccessCatalog{}, invalidMySQLRestoreAccess()
	}
	return reconcilePrivateMySQLRestoreAccess(
		ctx,
		commands,
		input,
		confirm,
		func(ctx context.Context) (mysqlrestorecandidate.HandoffStorage, error) {
			return candidate.ReadPrivateAccessStorage(ctx, input.Request, input.Launch, input.Restored)
		},
		openBootstrap,
		openCredential,
	)
}

func reconcilePrivateMySQLRestoreAccess(
	ctx context.Context,
	commands runner.Runner,
	input MySQLRestorePrivateAccess,
	confirm func(context.Context) error,
	inspect func(context.Context) (mysqlrestorecandidate.HandoffStorage, error),
	openBootstrap func(func([]byte) error) error,
	openCredential func(MySQLRestoreCredentialGeneration, func([]byte) error) error,
) (MySQLRestoreAccessCatalog, error) {
	var zero MySQLRestoreAccessCatalog
	if ctx == nil || commands == nil || confirm == nil || inspect == nil || openBootstrap == nil ||
		openCredential == nil {
		return zero, invalidMySQLRestoreAccess()
	}
	if _, bounded := ctx.Deadline(); !bounded || ctx.Err() != nil {
		return zero, invalidMySQLRestoreAccess()
	}
	query, err := mysqlPrivateRestoreCatalogQuery(input.Review)
	if err != nil {
		return zero, err
	}
	if err := confirm(ctx); err != nil {
		return zero, err
	}
	storage, err := inspect(ctx)
	if err != nil {
		return zero, err
	}
	boot := input.Restored.Boot.Runtime
	identity := MySQLRestoreAccessIdentity{ContainerID: input.Launch.ContainerID, StartedAt: boot.StartedAt,
		ServerUUID: boot.ServerUUID, DataDevice: storage.Device, DataInode: storage.Inode}
	if !validMySQLRestoreAccessIdentity(identity) || boot.ContainerID != input.Launch.ContainerID ||
		storage.VolumeName != input.Launch.DataVolume {
		return zero, invalidMySQLRestoreAccess()
	}
	transport := mysqlRestorePrivateTransport{
		commands: commands,
		input:    input,
		confirm:  confirm,
		inspect:  inspect,
		storage:  storage,
		identity: identity,
	}
	var catalog MySQLRestoreAccessCatalog
	var operationErr error
	called, valid := false, false
	if err := openBootstrap(func(password []byte) error {
		if called || !validMySQLRestorePassword(password) {
			called, valid = true, false
			return invalidMySQLRestoreAccess()
		}
		called = true
		catalog, operationErr = transport.reconcile(ctx, query, password, openCredential)
		valid = operationErr == nil
		return operationErr
	}); err != nil || !valid {
		if operationErr != nil {
			return zero, operationErr
		}
		return zero, errs.New(errs.KindStateConflict, "MySQL private candidate access reconciliation did not complete")
	}
	return catalog, nil
}

type mysqlRestorePrivateTransport struct {
	commands runner.Runner
	input    MySQLRestorePrivateAccess
	confirm  func(context.Context) error
	inspect  func(context.Context) (mysqlrestorecandidate.HandoffStorage, error)
	storage  mysqlrestorecandidate.HandoffStorage
	identity MySQLRestoreAccessIdentity
}

func (transport mysqlRestorePrivateTransport) reconcile(ctx context.Context, query, password []byte,
	openCredential func(MySQLRestoreCredentialGeneration, func([]byte) error) error,
) (MySQLRestoreAccessCatalog, error) {
	var zero MySQLRestoreAccessCatalog
	catalog, err := transport.readCatalog(ctx, query, password)
	if err != nil {
		return zero, err
	}
	plan, err := PrepareMySQLRestoreAccessPlan(transport.input.Review, catalog)
	if err != nil {
		return zero, err
	}
	if err := plan.WithLockedSQL(openCredential, func(sql []byte) error {
		return transport.apply(ctx, password, sql, catalog.GrantMode)
	}); err != nil {
		return zero, err
	}
	locked, err := transport.readCatalog(ctx, query, password)
	if err != nil {
		return zero, err
	}
	unlock, err := plan.UnlockSQL(locked)
	if err != nil {
		return zero, err
	}
	if err := transport.apply(ctx, password, unlock, catalog.GrantMode); err != nil {
		return zero, err
	}
	catalog, err = transport.readCatalog(ctx, query, password)
	if err != nil {
		return zero, err
	}
	if err := plan.VerifyUnlocked(catalog); err != nil {
		return zero, err
	}
	return catalog, nil
}

func (transport mysqlRestorePrivateTransport) inspectAuthority(ctx context.Context) error {
	if err := transport.confirm(ctx); err != nil {
		return err
	}
	storage, err := transport.inspect(ctx)
	if err != nil || storage != transport.storage {
		return invalidMySQLRestoreAccess()
	}
	return nil
}

// The legacy bootstrap client places its password in MYSQL_PWD. This closed
// path instead opens a root-only option file on the attested container tmpfs,
// unlinks it, then passes just the file descriptor path to the fixed client.
const mysqlRestorePrivateClient = `
umask 077
unset MYSQL_PWD MYSQL_TEST_LOGIN_FILE MYSQL_HISTFILE
option=$(mktemp /run/gp-mysql-candidate/.gp-account.XXXXXXXX)
trap 'if [[ -n "$option" ]]; then rm -f -- "$option"; fi' EXIT
exec 8<>"$option"
rm -f -- "$option"
option=
IFS= read -r password
escaped=${password//\\/\\\\}
escaped=${escaped//\"/\\\"}
printf '[client]\npassword="%s"\n' "$escaped" >&8
unset password escaped
exec mysql --defaults-file=/proc/self/fd/8 --no-login-paths --skip-reconnect --protocol=socket \
  --socket=/run/gp-mysql-candidate/mysql.sock --user=root --connect-timeout=3 --batch --skip-column-names \
  --raw --binary-mode --default-character-set=utf8mb4
`

func (transport mysqlRestorePrivateTransport) run(ctx context.Context, password, prefix, sql []byte) ([]byte, error) {
	if err := transport.inspectAuthority(ctx); err != nil {
		return nil, err
	}
	payload := make([]byte, 0, len(password)+1+len(prefix)+len(sql))
	payload = append(append(append(append(payload, password...), '\n'), prefix...), sql...)
	defer clear(payload)
	result, err := transport.commands.Run(ctx, runner.RunCmdOpts{
		Name: "/usr/local/bin/docker", Args: []string{"--host=unix:///var/run/docker.sock", "container", "exec", "--interactive", "--user", "0:0",
			transport.identity.ContainerID, "/usr/bin/env", "-i", "PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin", "LC_ALL=C",
			"/bin/bash", "-euc", mysqlRestorePrivateClient, "groundplane-mysql-private-access"},
		Env: []string{
			"PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
			"LC_ALL=C",
		}, ReplaceEnv: true,
		Stdin: payload, Timeout: 30 * time.Second, CaptureLimitBytes: mysqlAccessTransportReplyLimit,
	})
	defer clear(result.Stderr)
	if err != nil || result.ExitCode != 0 || len(result.Stderr) > 0 ||
		len(result.Stdout) >= mysqlAccessTransportReplyLimit {
		clear(result.Stdout)
		return nil, errs.New(
			errs.KindStorageUnavailable,
			"MySQL private candidate SQL did not acknowledge the exact scope",
		)
	}
	if err := transport.inspectAuthority(ctx); err != nil {
		clear(result.Stdout)
		return nil, err
	}
	return result.Stdout, nil
}
