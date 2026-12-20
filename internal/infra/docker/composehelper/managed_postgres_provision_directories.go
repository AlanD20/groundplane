package composehelper

import (
	"context"
	"encoding/hex"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingprovision"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/environmentdirectoryhelper"
)

// PrepareManagedPostgresProvisionDirectories creates or reopens the exact
// captured directory and empty data volume. A consumed grant allows readback only.
func PrepareManagedPostgresProvisionDirectories(ctx context.Context, volumeRoot string, attempt workexecution.Attempt,
	identity workexecution.Identity, wire []byte, replayOnly bool,
) (backingchange.PostgresStorageIdentity, error) {
	var zero backingchange.PostgresStorageIdentity
	plan, err := backingprovision.OpenManagedPostgresProvision(attempt, identity, wire)
	if err != nil {
		return zero, err
	}
	now := time.Now().UTC()
	if ctx == nil || plan.VolumeRoot != volumeRoot || now.Before(*attempt.StartedAt) || !now.Before(attempt.Deadline) {
		return zero, invalidManagedPostgresDormant()
	}
	ctx, cancel := context.WithDeadline(ctx, attempt.Deadline)
	defer cancel()
	spec, err := openManagedPostgresDormantSpec(plan)
	if err != nil {
		return zero, err
	}
	volumeDir := spec.artifact.AuthorizedVolumeDir
	creator := environmentdirectoryhelper.Creator{}
	if !replayOnly {
		at, err := ids.Timestamp(ids.KindWorkItem, attempt.WorkItemID)
		if err != nil {
			return zero, err
		}
		digest, err := hex.DecodeString(attempt.Input.SHA256)
		if err != nil {
			return zero, err
		}
		if err := creator.Create(ctx, volumeRoot, volumeDir); err != nil {
			return zero, err
		}
		if err := creator.EnsureManagedVolumes(ctx, environmentdirectoryhelper.ManagedVolumeEnsureRequest{
			TaskID: attempt.TaskID, OperationID: ids.DeriveAt(ids.KindOperation, at, attempt.WorkItemID, "managed-postgres-directories"),
			IntentSHA256: digest, VolumeRoot: volumeRoot, VolumeDir: volumeDir,
			Volumes: []environmentdirectoryhelper.ManagedVolume{{ID: spec.data.VolumeId, Key: spec.data.ComposeName}},
		}); err != nil {
			return zero, err
		}
	}
	observed, err := creator.InspectManagedVolume(ctx, environmentdirectoryhelper.ManagedVolumeInspectRequest{
		VolumeRoot: volumeRoot, VolumeDir: volumeDir, VolumeID: spec.data.VolumeId, ComposeKey: spec.data.ComposeName,
	})
	if err != nil {
		return zero, err
	}
	if !observed.Ready || observed.Absent {
		return zero, invalidManagedPostgresDormant()
	}
	return readManagedPostgresProvisionDirectories(spec)
}

func ManagedPostgresProvisionVolumeDirectory(plan backingprovision.ManagedPostgresProvision) (string, error) {
	spec, err := openManagedPostgresDormantSpec(plan)
	if err != nil {
		return "", err
	}
	return spec.artifact.AuthorizedVolumeDir, nil
}
