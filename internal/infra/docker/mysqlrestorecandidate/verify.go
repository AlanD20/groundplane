package mysqlrestorecandidate

import (
	"bytes"
	"context"
	"slices"
	"strings"
	"time"

	"github.com/AlanD20/groundplane/internal/common/mysql84protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/mysqlinstancebackup"
)

// LoadVerifier reconciles a durably recorded loader after it completes its
// integrity and recovered catalog checks. An implementation must never start
// the loader again while proving its result.
type LoadVerifier interface {
	VerifyRestore(context.Context, mysqlinstancebackup.Request, mysqlinstancebackup.Launch) error
}

type RestoredEvidence struct {
	Boot                   BootEvidence
	LoaderContainerID      string
	CatalogInventorySHA256 string
	UserDatabases          uint64
}

// VerifyRestored connects the exact recovered catalog proof from the stopped
// loader to the same running and still-isolated MySQL runtime.
func (executor *Executor) VerifyRestored(
	ctx context.Context,
	request Request,
	launch Launch,
	boot BootEvidence,
	password []byte,
	loader LoadVerifier,
	loaderRequest mysqlinstancebackup.Request,
	loaderLaunch mysqlinstancebackup.Launch,
) (RestoredEvidence, error) {
	if loader == nil || !bootstrapSecret.Match(password) ||
		!mysql84protocol.ValidInstanceUUID(boot.Runtime.ServerUUID) ||
		mysql84protocol.ValidateObservedServerVersion(boot.ServerVersion) != nil {
		return RestoredEvidence{}, invalid("MySQL restore verification lacks the accepted boot and loader authority")
	}
	expected, err := executor.RestoreRequest(ctx, request, launch, boot,
		loaderRequest.ToolImageReference, loaderRequest.ToolImageID, loaderRequest.ExcludedUsers)
	if err != nil {
		return RestoredEvidence{}, err
	}
	if !sameLoadRequest(expected, loaderRequest) || !dockerID.MatchString(loaderLaunch.HelperID) ||
		loaderLaunch.HelperID == launch.ContainerID {
		return RestoredEvidence{}, invalid(
			"MySQL restore loader differs from the accepted candidate and recovery point",
		)
	}
	if err := loader.VerifyRestore(ctx, expected, loaderLaunch); err != nil {
		return RestoredEvidence{}, err
	}
	readback, ready, err := executor.probe(ctx, launch.ContainerID, password)
	if err != nil {
		return RestoredEvidence{}, err
	}
	if !ready || readback.version != boot.ServerVersion || readback.uuid != boot.Runtime.ServerUUID {
		return RestoredEvidence{}, stateError(
			ctx,
			"recovered MySQL candidate no longer matches the original verified boot",
		)
	}
	if _, err := executor.RestoreRequest(ctx, request, launch, boot,
		loaderRequest.ToolImageReference, loaderRequest.ToolImageID, loaderRequest.ExcludedUsers); err != nil {
		return RestoredEvidence{}, err
	}
	return RestoredEvidence{Boot: boot, LoaderContainerID: loaderLaunch.HelperID,
		CatalogInventorySHA256: request.ExpectedCatalogInventorySHA256, UserDatabases: readback.schemas}, nil
}

func sameLoadRequest(expected, actual mysqlinstancebackup.Request) bool {
	return expected.Operation == actual.Operation && expected.TaskID == actual.TaskID &&
		expected.AttemptID == actual.AttemptID &&
		expected.PointID == actual.PointID &&
		equalRuntime(expected.Runtime, actual.Runtime) &&
		expected.StagingVolume == actual.StagingVolume &&
		expected.ExpectedCatalogInventorySHA256 == actual.ExpectedCatalogInventorySHA256 &&
		expected.ToolImageReference == actual.ToolImageReference &&
		expected.ToolImageID == actual.ToolImageID &&
		slices.Equal(expected.ExcludedUsers, actual.ExcludedUsers)
}

// ConsumerProbe is owned by an authorized consumer connection. Its password
// is transient input and is never retained in a candidate report.
type ConsumerProbe struct {
	Database, User string
	Password       []byte
}

const consumerScript = `
IFS= read -r MYSQL_PWD
export MYSQL_PWD
exec mysql --no-defaults --protocol=tcp --host=127.0.0.1 --port=3306 --ssl-mode=REQUIRED \
    --database="$1" --user="$2" --connect-timeout=3 --batch --skip-column-names --raw \
    --execute="SELECT DATABASE(), SUBSTRING_INDEX(CURRENT_USER(), '@', 1); SHOW SESSION STATUS LIKE 'Ssl_cipher'" 2>/dev/null
`

// VerifyConsumer proves that an approved consumer can authenticate over the
// database protocol and select its expected database before endpoint promotion.
// Both the SQL client and database remain within the candidate namespace.
func (executor *Executor) VerifyConsumer(ctx context.Context, request Request, launch Launch,
	verified RestoredEvidence, consumer ConsumerProbe,
) error {
	if err := validateLaunch(request, launch); err != nil {
		return err
	}
	if verified.Boot.Runtime.ContainerID != launch.ContainerID ||
		verified.CatalogInventorySHA256 != request.ExpectedCatalogInventorySHA256 || !dockerID.MatchString(verified.LoaderContainerID) ||
		!mysql84protocol.ValidGeneratedIdentity(
			consumer.Database,
		) || !mysql84protocol.ValidGeneratedIdentity(consumer.User) ||
		consumer.User == "root" || len(consumer.Password) == 0 || len(consumer.Password) > 1024 ||
		bytes.ContainsAny(consumer.Password, "\r\n\x00") {
		return invalid("MySQL restore consumer connection probe authority is invalid")
	}
	before, err := executor.observe(ctx, request, launch)
	if err != nil {
		return err
	}
	if !before.running || !before.startedAt.Equal(verified.Boot.Runtime.StartedAt) {
		return stateError(ctx, "MySQL restore consumer candidate changed before connection verification")
	}
	input := append(append([]byte(nil), consumer.Password...), '\n')
	defer clear(input)
	result, err := executor.commands.Run(ctx, runner.RunCmdOpts{
		Name: dockerCLI, Args: []string{"--host=unix:///var/run/docker.sock", "container", "exec", "--interactive",
			launch.ContainerID, "/bin/bash", "-euc", consumerScript, "groundplane-mysql-restore-consumer", consumer.Database, consumer.User},
		Env: []string{
			"PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
			"LC_ALL=C",
		}, ReplaceEnv: true,
		Stdin: input, Timeout: 5 * time.Second, CaptureLimitBytes: 1024,
	})
	defer clear(result.Stdout)
	defer clear(result.Stderr)
	lines := strings.Split(strings.TrimSuffix(string(result.Stdout), "\n"), "\n")
	if err != nil || result.ExitCode != 0 || len(lines) != 2 || lines[0] != consumer.Database+"\t"+consumer.User ||
		!strings.HasPrefix(lines[1], "Ssl_cipher\t") || strings.TrimPrefix(lines[1], "Ssl_cipher\t") == "" {
		return stateError(ctx, "MySQL restore candidate rejected the approved consumer connection")
	}
	after, err := executor.observe(ctx, request, launch)
	if err != nil {
		return err
	}
	if !after.running || !after.startedAt.Equal(before.startedAt) {
		return stateError(ctx, "MySQL restore consumer candidate changed during connection verification")
	}
	return nil
}
