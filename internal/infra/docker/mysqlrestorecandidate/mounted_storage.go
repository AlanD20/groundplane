package mysqlrestorecandidate

import (
	"context"

	containerderrdefs "github.com/containerd/errdefs"
	"github.com/moby/moby/client"
)

// VerifyMountedTransferIdentity is the no-capability Compose helper's check
// of the exact approved Environment bind and the unbound adopted inode.
// The Agent parent verifies the complete tree independently before accepting
// a returned dormant observation.
func (executor *Executor) VerifyMountedTransferIdentity(
	ctx context.Context,
	request Request,
	expected StorageTransferEvidence,
	composeProject string,
) error {
	if ctx == nil || !validTransferredStorageRecord(expected) || composeProject == "" {
		return invalid("MySQL mounted transfer requires its original exact proof")
	}
	if err := executor.checkStoppedTransferSource(ctx, request, expected.Intent.Source, expected.Intent.Target); err != nil {
		return err
	}
	// A fenced helper may have created the exact managed volume immediately
	// before dying. It can be adopted without recreating it if unused.
	volume, err := executor.docker.VolumeInspect(ctx, expected.DockerVolume, client.VolumeInspectOptions{})
	if !containerderrdefs.IsNotFound(err) && (err != nil || !matchesDormantTransferVolume(volume.Volume, expected,
		DormantManagedStorage{ComposeProject: composeProject})) {
		return stateError(ctx, "MySQL mounted transfer has a foreign managed volume")
	}
	holders, err := executor.docker.ContainerList(ctx, client.ContainerListOptions{
		All: true, Filters: make(client.Filters).Add("volume", expected.DockerVolume),
	})
	if err != nil || len(holders.Items) != 0 {
		return stateError(ctx, "MySQL mounted transfer has an active or unproven owner")
	}
	return verifyMountedTransferInode(ctx, request, expected.Intent)
}

// VerifyMountedDormantIdentity also confirms the exact dormant Docker binding
// without opening the database data or starting the container.
func (executor *Executor) VerifyMountedDormantIdentity(
	ctx context.Context,
	request Request,
	expected StorageTransferEvidence,
	dormant DormantManagedStorage,
) error {
	if ctx == nil || !validTransferredStorageRecord(expected) || !validDormantManagedStorage(expected, dormant) {
		return invalid("MySQL mounted dormant restore requires its original exact proof")
	}
	if err := executor.checkStoppedTransferSource(ctx, request, expected.Intent.Source, expected.Intent.Target); err != nil {
		return err
	}
	if err := executor.checkDormantTransferBinding(ctx, request, expected, dormant); err != nil {
		return err
	}
	return verifyMountedTransferInode(ctx, request, expected.Intent)
}
