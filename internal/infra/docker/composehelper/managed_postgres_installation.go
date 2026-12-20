package composehelper

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// InspectManagedPostgresPrimary checks the installed Compose configuration
// and bound data directory of the exact selected primary.
func InspectManagedPostgresPrimary(ctx context.Context, taskRunner runner.Runner, volumeRoot string,
	topology backingchange.ManagedPostgresTopology, primaryArtifact []byte,
) error {
	if ctx == nil || taskRunner == nil || topology.Validate() != nil ||
		len(primaryArtifact) == 0 || len(primaryArtifact) > executionplan.MaximumPlanBytes {
		return invalidManagedPostgresPrimary()
	}
	target := topology.Primary
	digest := sha256.Sum256(primaryArtifact)
	if hex.EncodeToString(digest[:]) != topology.PrimaryArtifactSHA256 {
		return invalidManagedPostgresPrimary()
	}
	artifact, err := executionplan.OpenNativePredecessorArtifact(target.EnvironmentID, primaryArtifact)
	if err != nil {
		return err
	}
	directory, err := environmentpath.Derive(
		volumeRoot,
		environmentpath.Scope{ProjectKind: environmentpath.ProjectKindBacking,
			ProjectID: target.ProjectID, EnvironmentID: target.EnvironmentID},
	)
	if err != nil {
		return err
	}
	if artifact.ArtifactId != topology.PrimaryArtifactID || artifact.AuthorizedVolumeDir != directory ||
		executionplan.ValidateCapturedArtifact(target.AppliedPlanID, target.RenderGeneration, artifact) != nil {
		return invalidManagedPostgresPrimary()
	}
	matches := 0
	for _, service := range artifact.Services {
		if service.GetServiceId() == target.ServiceID && service.GetComposeName() == target.ComposeName &&
			service.GetExpectedReplicas() == 1 && (service.GetImageReference() == target.ImageID ||
			"sha256:"+hex.EncodeToString(service.GetImageConfigDigest()) == target.ImageID ||
			"sha256:"+hex.EncodeToString(service.GetImageChildDigest()) == target.ImageID) {
			matches++
		}
	}
	if matches != 1 {
		return invalidManagedPostgresPrimary()
	}
	matches = 0
	for _, volume := range artifact.Volumes {
		if volume.GetComposeName() == target.DataVolumeKey &&
			volume.GetDockerName() == "gp_vol_"+strings.ToLower(target.DataVolumeID) {
			matches++
		}
	}
	if matches != 1 {
		return invalidManagedPostgresPrimary()
	}
	hash, err := dormantDatabaseConfigHash(ctx, taskRunner, artifact, target.ComposeName)
	if err != nil {
		return err
	}
	const format = `{"id":{{json .Id}},"image":{{json .Image}},"hash":{{json (index .Config.Labels "com.docker.compose.config-hash")}}}`
	result, err := runEntryCommand(ctx, taskRunner, runner.RunCmdOpts{Name: DockerExecutable,
		Args: []string{"container", "inspect", "--format", format, target.ContainerID}})
	if err != nil {
		return err
	}
	defer clear(result.Stdout)
	var observed struct{ ID, Image, Hash string }
	if json.Unmarshal(result.Stdout, &observed) != nil || observed.ID != target.ContainerID ||
		observed.Image != target.ImageID || observed.Hash != hex.EncodeToString(hash[:]) {
		return invalidManagedPostgresPrimary()
	}
	storage, err := InspectPostgresRetainedData(ctx, volumeRoot, target)
	if err != nil {
		return err
	}
	if storage.Device != topology.PrimaryStorage.Device || storage.Inode != topology.PrimaryStorage.Inode {
		return invalidManagedPostgresPrimary()
	}
	return ctx.Err()
}

func invalidManagedPostgresPrimary() error {
	return errs.New(
		errs.KindStateConflict,
		"Managed PostgreSQL requires its exact installed primary Compose configuration and data directory",
	)
}
