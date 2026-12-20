package composehelper

import (
	"context"
	"crypto/sha256"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

func openPostgresRollbackCandidateSpec(input PostgresRollbackInspectionInput) (dormantPostgresSpec, error) {
	restore := input.Restore
	if restore.Plan.Operation == backingchange.RestoreInstance ||
		restore.Plan.Operation == backingchange.ReplaceWithDatabase {
		return openDormantPostgresSpec(restore)
	}
	if restore.Plan.Operation != backingchange.ChangeRuntime || restore.Plan.Mode != backingchange.Direct {
		return dormantPostgresSpec{}, invalidPostgresRollbackInspection()
	}
	runtime, err := executionplan.OpenBackingInstanceRuntime(restore.RuntimeInput, restore.Plan)
	if err != nil {
		return dormantPostgresSpec{}, err
	}
	artifact := runtime.GetCompose()
	network, err := selectedPostgresRestoreNetwork(artifact, artifact.GetServices()[0])
	if err != nil {
		return dormantPostgresSpec{}, err
	}
	return openDormantPostgresRuntimeSpec(restore, runtime, network)
}

func openPreparedPostgresRollbackCandidate(
	ctx context.Context,
	commands runner.Runner,
	input PostgresRollbackInspectionInput,
) (dormantPostgresSpec, error) {
	prepared, restore := input.Serving.Observation.Candidate.Prepared, input.Restore
	if restore.Plan.Operation == backingchange.RestoreInstance ||
		restore.Plan.Operation == backingchange.ReplaceWithDatabase {
		return openPreparedPostgres(ctx, commands, restore, prepared)
	}
	if ctx == nil || commands == nil || !validComponentContainerID(prepared.ContainerID) ||
		prepared.Input != restore.Plan.CandidateInput ||
		prepared.DataVolumeID != restore.Adopted.VolumeID ||
		prepared.DataDockerName != restore.Adopted.DockerVolume ||
		prepared.DataDevice != restore.Adopted.DataDevice ||
		prepared.DataInode != restore.Adopted.DataInode ||
		prepared.ConfigSHA256 == ([sha256.Size]byte{}) {
		return dormantPostgresSpec{}, invalidPostgresRollbackInspection()
	}
	if _, bounded := ctx.Deadline(); !bounded {
		return dormantPostgresSpec{}, invalidPostgresRollbackInspection()
	}
	if err := ctx.Err(); err != nil {
		return dormantPostgresSpec{}, err
	}
	spec, err := openPostgresRollbackCandidateSpec(input)
	if err != nil {
		return dormantPostgresSpec{}, err
	}
	if spec.artifact.ArtifactId != prepared.ArtifactID || spec.image != prepared.LocalImageID {
		return dormantPostgresSpec{}, invalidPostgresRollbackInspection()
	}
	hash, err := dormantPostgresConfigHash(ctx, commands, spec)
	if err != nil {
		return dormantPostgresSpec{}, err
	}
	if hash != prepared.ConfigSHA256 {
		return dormantPostgresSpec{}, invalidPostgresRollbackInspection()
	}
	return spec, nil
}
