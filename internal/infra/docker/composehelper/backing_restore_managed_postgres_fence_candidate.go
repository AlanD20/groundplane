package composehelper

import (
	"context"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
)

// VerifyManagedPostgresFenceCandidate reopens the existing dormant candidate
// without a placement grant. The observation cannot create or start anything.
func VerifyManagedPostgresFenceCandidate(
	ctx context.Context,
	commands runner.Runner,
	bound executionplan.BoundBackingChange,
	runtimeInput []byte,
	volumeRoot string,
	candidate executionplan.DormantBackingCandidate,
	startedAt time.Time,
) error {
	prior := bound.ManagedPostgresPriorTopology()
	if ctx == nil || commands == nil || bound.ManagedEndpoint == nil || prior == nil || startedAt.IsZero() {
		return invalidPostgresDormantHelper()
	}
	plan, authority := bound.Plan, *bound.ManagedEndpoint
	if candidate.ContainerID == prior.Primary.ContainerID ||
		(candidate.DataDevice == prior.PrimaryStorage.Device && candidate.DataInode == prior.PrimaryStorage.Inode) {
		return foreignDormantPostgresRestore()
	}
	// This observer runs in the Agent, outside the Compose helper's scratch mount.
	commands = postgresRollbackAgentRunner{Runner: commands}
	if err := VerifyManagedPostgresRestoreConfiguration(plan, authority, bound.ManagedEndpointInput,
		bound.Attempt.Executor.HostID, volumeRoot, runtimeInput); err != nil {
		return err
	}
	runtime, err := executionplan.OpenManagedPostgresPreparation(plan, authority, bound.ManagedEndpointInput,
		bound.Attempt.Executor.HostID, runtimeInput)
	if err != nil {
		return err
	}
	network, err := networkname.New(authority.UpstreamNetwork.ID)
	if err != nil {
		return err
	}
	adopted := pginstancebackup.RestoreCandidateTransfer{
		VolumeID: candidate.DataVolumeID, DockerVolume: candidate.DataDockerName, DataDevice: candidate.DataDevice, DataInode: candidate.DataInode,
	}
	spec, err := openDormantPostgresRuntimeSpec(DormantPostgresRestoreInput{
		Plan: plan, RuntimeInput: runtimeInput, VolumeRoot: volumeRoot, Adopted: adopted,
	}, runtime, network)
	if err != nil {
		return err
	}
	if candidate.Input != plan.CandidateInput || candidate.ArtifactID != spec.artifact.GetArtifactId() ||
		candidate.LocalImageID != spec.image || candidate.ConfigSHA256 == ([32]byte{}) ||
		plan.Mode != backingchange.Managed {
		return foreignDormantPostgresRestore()
	}
	if err := verifyDormantPostgresInode(spec.artifact.GetAuthorizedVolumeDir(), spec.data.GetComposeName(), adopted); err != nil {
		return err
	}
	bridge, err := inspectPostgresRestoreNetwork(ctx, commands, spec)
	if err != nil {
		return err
	}
	if bridge != authority.UpstreamNetwork.DockerID {
		return foreignDormantPostgresRestore()
	}
	ids, err := listDormantPostgresContainers(ctx, commands, spec)
	if err != nil {
		return err
	}
	if len(ids) != 1 || ids[0] != candidate.ContainerID {
		return foreignDormantPostgresRestore()
	}
	if err := inspectManagedRestoreDormantContainer(ctx, commands, spec, candidate.ContainerID, candidate.ConfigSHA256, authority, startedAt); err != nil {
		return err
	}
	return verifyDormantPostgresInode(spec.artifact.GetAuthorizedVolumeDir(), spec.data.GetComposeName(), adopted)
}
