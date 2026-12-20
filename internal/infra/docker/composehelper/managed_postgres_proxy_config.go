package composehelper

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"io"
	"path"
	"path/filepath"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/serviceproxy"
	"github.com/AlanD20/groundplane/pkg/errs"
	containerderrdefs "github.com/containerd/errdefs"
	"github.com/moby/moby/client"
)

func validManagedPostgresProxyMounts(mounts []dormantPostgresMount) bool {
	return len(mounts) == 0 || len(mounts) == 1 && mounts[0].Type == "bind" && !mounts[0].Writable &&
		mounts[0].Destination == serviceproxy.EnvoyInitialConfigPath && filepath.IsAbs(mounts[0].Source)
}

func prepareManagedPostgresProxyConfig(
	ctx context.Context,
	container managedProvisionContainer,
	route backingendpoint.ManagedRoute,
) error {
	if !neverStartedPostgres(container.State) || !validManagedPostgresProxyMounts(container.Mounts) {
		return invalidManagedPostgresProxyConfig()
	}
	return confirmManagedPostgresProxyConfig(ctx, container.ID, route, len(container.Mounts) == 0)
}

// Only an operation's fresh create grant may pass allowCreate, after proving
// that this exact container has never started and has no external mount.
func confirmManagedPostgresProxyConfig(
	ctx context.Context,
	containerID string,
	route backingendpoint.ManagedRoute,
	allowCreate bool,
) (resultErr error) {
	if len(containerID) != 64 || !validComponentContainerID(containerID) {
		return invalidManagedPostgresProxyConfig()
	}
	manifest, err := backingendpoint.RenderManagedProxy(
		route.ReleaseID,
		route.Generation,
		backingchange.ManagedPostgresPort,
		route.Upstream,
	)
	if err != nil {
		return err
	}
	source, err := serviceproxy.PrepareRuntimeSource(serviceproxy.Envoy, manifest)
	if err != nil {
		return err
	}
	expected := source.Content
	if len(expected) == 0 || len(expected) > serviceproxy.MaximumObservationBytes {
		return invalidManagedPostgresProxyConfig()
	}
	docker, err := client.New(client.WithHost("unix:///var/run/docker.sock"))
	if err != nil {
		return errs.Wrap(errs.KindInternal, err)
	}
	defer func() {
		if err := docker.Close(); err != nil {
			resultErr = errs.WrapJoined(errs.KindRequestFailed, resultErr, err)
		}
	}()
	present, err := readManagedPostgresProxyConfig(ctx, docker, containerID, expected)
	if err != nil || present {
		return err
	}
	if !allowCreate {
		return invalidManagedPostgresProxyConfig()
	}
	directory := path.Dir(serviceproxy.EnvoyInitialConfigPath)
	parent, err := docker.ContainerStatPath(ctx, containerID, client.ContainerStatPathOptions{Path: directory})
	if err != nil || parent.Stat.Name != path.Base(directory) || !parent.Stat.Mode.IsDir() ||
		parent.Stat.LinkTarget != "" {
		return errs.WrapJoined(errs.KindStateConflict, invalidManagedPostgresProxyConfig(), err)
	}
	var archive bytes.Buffer
	writer := tar.NewWriter(&archive)
	if err := writer.WriteHeader(&tar.Header{Name: path.Base(serviceproxy.EnvoyInitialConfigPath),
		Typeflag: tar.TypeReg, Mode: 0444, Size: int64(len(expected))}); err != nil {
		return errs.Wrap(errs.KindInternal, err)
	}
	if _, err := writer.Write(expected); err != nil {
		return errs.Wrap(errs.KindInternal, err)
	}
	if err := writer.Close(); err != nil {
		return errs.Wrap(errs.KindInternal, err)
	}
	_, copyErr := docker.CopyToContainer(
		ctx,
		containerID,
		client.CopyToContainerOptions{DestinationPath: directory, Content: &archive},
	)
	present, readErr := readManagedPostgresProxyConfig(ctx, docker, containerID, expected)
	if !present || readErr != nil {
		return errs.WrapJoined(errs.KindStateConflict, invalidManagedPostgresProxyConfig(), copyErr, readErr)
	}
	// A lost archive acknowledgement is harmless after exact readback.
	return nil
}

func readManagedPostgresProxyConfig(
	ctx context.Context,
	docker *client.Client,
	containerID string,
	expected []byte,
) (bool, error) {
	copied, err := docker.CopyFromContainer(
		ctx,
		containerID,
		client.CopyFromContainerOptions{SourcePath: serviceproxy.EnvoyInitialConfigPath},
	)
	if containerderrdefs.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, errs.Wrap(errs.KindRequestFailed, err)
	}
	if copied.Content == nil {
		return false, invalidManagedPostgresProxyConfig()
	}
	err = verifyManagedPostgresProxyConfigArchive(copied, expected)
	return true, errors.Join(err, copied.Content.Close())
}

func verifyManagedPostgresProxyConfigArchive(copied client.CopyFromContainerResult, expected []byte) error {
	name, size := path.Base(serviceproxy.EnvoyInitialConfigPath), int64(len(expected))
	if copied.Stat.Name != name || !copied.Stat.Mode.IsRegular() || copied.Stat.LinkTarget != "" ||
		copied.Stat.Size != size {
		return invalidManagedPostgresProxyConfig()
	}
	bounded := &io.LimitedReader{R: copied.Content, N: size + 64*1024}
	archive := tar.NewReader(bounded)
	header, err := archive.Next()
	if err != nil || header.Name != name || header.Typeflag != tar.TypeReg || header.Linkname != "" ||
		header.Size != size {
		return invalidManagedPostgresProxyConfig()
	}
	actual, err := io.ReadAll(archive)
	if err != nil || !bytes.Equal(actual, expected) {
		return invalidManagedPostgresProxyConfig()
	}
	if _, err := archive.Next(); err != io.EOF || bounded.N == 0 {
		return invalidManagedPostgresProxyConfig()
	}
	return nil
}

func invalidManagedPostgresProxyConfig() error {
	return errs.New(errs.KindStateConflict, "Managed PostgreSQL requires its exact Envoy startup configuration")
}
