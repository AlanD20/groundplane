package composehelper

import (
	"time"

	"github.com/AlanD20/groundplane/internal/common/runner"
)

const (
	postgresStandbyAttemptLabel  = "com.groundplane.pg-replication-standby.attempt"
	postgresStandbyManifestLabel = "com.groundplane.pg-replication-standby.manifest-sha256"
)

// PlanPostgresReplicationStandbyCreate returns the fixed Create request for a
// previously verified seed, private bridge and installed protected access. It
// grants no Docker authority. The caller must attest both existing mounts, the
// local image ID, private bridge and current execution claim under a separate
// create permission before dispatch. A retained container ID must be observed,
// not created again.
func PlanPostgresReplicationStandbyCreate(
	input PostgresReplicationStandbyInput,
	bridge PostgresReplicationPrivateBridgeObservation,
) (runner.RunCmdOpts, error) {
	if input.ContainerID != "" || !input.validPreparation() || !bridge.matches(input, time.Now()) {
		return runner.RunCmdOpts{}, invalidReplicationProbe()
	}
	data := "type=volume,source=" + input.Seed.Launch.StageVolume + ",target=" + privateStandbyDataMount + ",volume-nocopy"
	protected := "type=volume,source=" + privatePostgresStandbyAccessVolume(
		input,
	) + ",target=" + privateStandbyAccess + ",readonly,volume-nocopy"
	args := []string{"container", "create", "--name=" + privatePostgresStandbyName(input),
		"--pull=never", "--network=" + input.NetworkID, "--ip=" + input.StandbyAddress.String(), "--ipc=private",
		"--user=70:70", "--read-only", "--cap-drop=ALL", "--security-opt=no-new-privileges:true", "--restart=no", "--no-healthcheck",
		"--label=" + postgresStandbyAttemptLabel + "=" + input.Scope.Attempt.ID,
		"--label=" + postgresStandbyManifestLabel + "=" + input.Seed.ManifestSHA256,
		"--mount", data, "--mount", protected, "--tmpfs", privateStandbySocket + ":" + privateStandbyTmpfs,
		"--entrypoint=/bin/sh", input.ImageReference}
	return runner.RunCmdOpts{
		Name:              DockerExecutable,
		Args:              append(args, privatePostgresStandbyCommand(input)...),
		CaptureLimitBytes: 1024,
	}, nil
}

func privatePostgresStandbyName(input PostgresReplicationStandbyInput) string {
	return input.Seed.Launch.StageVolume + "-standby"
}
