package composehelper

import (
	"context"
	"encoding/json"
	"maps"
	"strconv"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

const postgresReplicationAccessGrantLabel = "com.groundplane.pg-replication-access.grant-revision"

func requirePostgresReplicationAccessVolumeVacancy(ctx context.Context, commands runner.Runner, name string) error {
	list, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable, CaptureLimitBytes: 4096,
		Args: []string{"volume", "ls", "--quiet", "--filter", "name=" + name}})
	defer clear(list.Stdout)
	if err != nil || len(list.Stdout) != 0 {
		return invalidReplicationProbe()
	}
	return confirmPostgresReplicationVolumeConsumers(ctx, commands, name, "", "", "created")
}

func createPostgresReplicationAccessVolume(
	ctx context.Context,
	commands runner.Runner,
	input PostgresReplicationStandbyInput,
	stage PostgresReplicationAccessStaging,
	grant backingchange.PostgresReplicationStandbyCreateGrant,
) error {
	placement := grant.Preflight.Placement
	if ctx.Err() != nil || grant.Replay || !validPostgresReplicationCreateGrant(input, grant) ||
		placement.AccessStorage != stage.Storage {
		return invalidReplicationProbe()
	}
	if err := requirePostgresReplicationAccessVolumeVacancy(ctx, commands, placement.AccessVolume); err != nil {
		return err
	}
	labels := postgresReplicationAccessVolumeLabels(input.Scope.Attempt.ID, grant)
	args := []string{
		"volume",
		"create",
		"--driver",
		"local",
		"--opt",
		"type=none",
		"--opt",
		"o=bind",
		"--opt",
		"device=" + stage.Directory,
	}
	for _, key := range []string{"com.groundplane.managed", "com.groundplane.attempt-id", "com.groundplane.pg-replication-access.config-sha256",
		"com.groundplane.pg-replication-access.proof-sha256", postgresReplicationAccessGrantLabel} {
		args = append(args, "--label", key+"="+labels[key])
	}
	// Read back the exact grant labels and bind target even if Docker's reply
	// is lost. No command repeats creation or removes a conflicting volume.
	result, _ := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
		Args: append(args, placement.AccessVolume), CaptureLimitBytes: 4096})
	clear(result.Stdout)
	return confirmPostgresReplicationAccessVolume(ctx, commands, input.Scope.Attempt.ID, stage, grant)
}

func postgresReplicationAccessVolumeLabels(
	attemptID string,
	grant backingchange.PostgresReplicationStandbyCreateGrant,
) map[string]string {
	return map[string]string{
		"com.groundplane.managed":                             "true",
		"com.groundplane.attempt-id":                          attemptID,
		"com.groundplane.pg-replication-access.config-sha256": grant.Preflight.Placement.StandbyConfig.SHA256,
		"com.groundplane.pg-replication-access.proof-sha256":  grant.Preflight.SourceReceiptEvidence.SHA256,
		postgresReplicationAccessGrantLabel:                   strconv.FormatInt(grant.Revision, 10),
	}
}

func confirmPostgresReplicationAccessVolume(ctx context.Context, commands runner.Runner, attemptID string,
	stage PostgresReplicationAccessStaging, grant backingchange.PostgresReplicationStandbyCreateGrant,
) error {
	preflight := grant.Preflight
	placement := preflight.Placement
	if preflight.SourceReceiptRevision <= 0 || grant.Revision <= preflight.SourceReceiptRevision ||
		preflight.SourceReceiptEvidence.Validate() != nil || stage.Storage != placement.AccessStorage {
		return invalidReplicationProbe()
	}
	volume, err := runEntryCommand(ctx, commands, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{
			"volume",
			"inspect",
			"--format",
			"{{json .}}",
			placement.AccessVolume,
		}, CaptureLimitBytes: 16 * 1024})
	defer clear(volume.Stdout)
	var actual struct {
		Name, Driver, Scope string
		Options, Labels     map[string]string
	}
	if err != nil || json.Unmarshal(volume.Stdout, &actual) != nil || actual.Name != placement.AccessVolume ||
		actual.Driver != "local" || actual.Scope != "local" || len(actual.Options) != 3 ||
		actual.Options["type"] != "none" || actual.Options["o"] != "bind" || actual.Options["device"] != stage.Directory ||
		!maps.Equal(actual.Labels, postgresReplicationAccessVolumeLabels(attemptID, grant)) {
		return invalidReplicationProbe()
	}
	return ctx.Err()
}
