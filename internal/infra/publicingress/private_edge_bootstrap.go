package publicingress

import (
	"bytes"
	"context"
	"path/filepath"
	"time"

	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/containerd/errdefs"
	"github.com/moby/moby/client"
)

const neutralPrivateEdgeManifest = `{"generation":0,"publications":[]}`

// BootstrapPrivateEdge starts the opted-in managed edge with an empty journal
// before a Release exists. It never replaces an existing publication.
func (local *Local) BootstrapPrivateEdge(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	policy, err := local.privateEdgePolicy()
	if err != nil {
		return err
	}
	neutral, err := prepareNeutralPrivateEdge(ctx, policy)
	if err != nil {
		return err
	}
	if neutral {
		_, err = checkPrivateEdgeContainer(ctx, policy, ensureNeutralPrivateEdge)
	} else {
		_, err = InspectPrivateEdgeContainer(ctx, policy)
	}
	return err
}

func prepareNeutralPrivateEdge(ctx context.Context, policy PrivateEdgeContainerPolicy) (bool, error) {
	path, err := PrivateEdgeHostStateRoot(policy.HostID)
	if err != nil {
		return false, err
	}
	if _, err := privateEdgeStateStat(privateEdgeHostRoot); err != nil {
		return false, err
	}
	if _, err := privateEdgeStateStat(path); err != nil {
		return false, err
	}
	if _, err := privateEdgeStateStat(filepath.Join(localStateRoot, policy.HostID)); err != nil {
		return false, err
	}
	directory, err := (&Store{stateRoot: path}).open(ctx)
	if err != nil {
		return false, err
	}
	defer directory.close()
	binding, _, _, err := loadPrivateEdgePolicy(directory)
	if err != nil || binding != policy.Binding {
		return false, conflict("private edge staged binding differs from its approved Host policy")
	}
	raw, found, err := directory.read(privateEdgeManifestFile, maximumStateBytes)
	defer clear(raw)
	if err != nil {
		return false, err
	}
	if found {
		return isNeutralPrivateEdgeManifest(raw), directory.file.Sync()
	}
	engine, err := client.New(client.WithHost(hostDockerSocket))
	if err != nil {
		return false, errs.Wrap(errs.KindInternal, err)
	}
	defer engine.Close()
	if err := verifyPrivateEdgeBridge(ctx, engine, policy); err != nil {
		return false, err
	}
	name := privateEdgeContainerOptions(policy.HostID, "", "", "", "", nil).Name
	_, err = engine.ContainerInspect(ctx, name, client.ContainerInspectOptions{})
	if err == nil {
		return false, conflict("private edge runtime exists without its captured journal")
	}
	if !errdefs.IsNotFound(err) {
		return false, provisionError(ctx, "inspect the private edge", err)
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	return true, directory.replace(privateEdgeManifestFile, []byte(neutralPrivateEdgeManifest))
}

func isNeutralPrivateEdgeManifest(raw []byte) bool {
	return bytes.Equal(raw, []byte(neutralPrivateEdgeManifest))
}
