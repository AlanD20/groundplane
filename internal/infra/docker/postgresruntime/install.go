package postgresruntime

import (
	"archive/tar"
	"bytes"
	"context"
	"path"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/pkg/errs"
	containerderrdefs "github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/client"
)

// InstallDormantConfig completes a fresh, authorized create when Compose
// left its inline config absent. Existing configuration must already match.
func InstallDormantConfig(ctx context.Context, docker *client.Client, id string, actual container.InspectResponse,
	expected executionplan.BackingPostgresTuning,
) error {
	if !matchesSettings(id, actual, expected) || !canInstallDormantConfig(actual) || expected.ConfigContent == "" {
		return invalidSettings()
	}
	present, err := readConfig(ctx, docker, id, expected.ConfigContent)
	if err != nil || present {
		return err
	}
	target := executionplan.BackingPostgresConfigTarget
	directory, destination := path.Dir(target), path.Dir(path.Dir(target))
	parent, err := docker.ContainerStatPath(ctx, id, client.ContainerStatPathOptions{Path: destination})
	if err != nil || parent.Stat.Name != path.Base(destination) || !parent.Stat.Mode.IsDir() ||
		parent.Stat.LinkTarget != "" {
		return errs.WrapJoined(errs.KindStateConflict, invalidSettings(), err)
	}
	folder, err := docker.ContainerStatPath(ctx, id, client.ContainerStatPathOptions{Path: directory})
	missing := containerderrdefs.IsNotFound(err)
	if !missing && (err != nil || folder.Stat.Name != path.Base(directory) || !folder.Stat.Mode.IsDir() ||
		folder.Stat.Mode.Perm() != 0o755 || folder.Stat.LinkTarget != "") {
		return errs.WrapJoined(errs.KindStateConflict, invalidSettings(), err)
	}
	archive, err := configArchive(path.Base(directory), path.Base(target), expected.ConfigContent, missing)
	if err != nil {
		return err
	}
	latest, err := docker.ContainerInspect(ctx, id, client.ContainerInspectOptions{})
	if err != nil || !matchesSettings(id, latest.Container, expected) || !canInstallDormantConfig(latest.Container) {
		return errs.WrapJoined(errs.KindStateConflict, invalidSettings(), err)
	}
	present, err = readConfig(ctx, docker, id, expected.ConfigContent)
	if err != nil || present {
		return err
	}
	_, copyErr := docker.CopyToContainer(ctx, id, client.CopyToContainerOptions{
		DestinationPath: destination,
		Content:         archive,
		CopyUIDGID:      true,
	})
	present, err = readConfig(ctx, docker, id, expected.ConfigContent)
	if err != nil || !present {
		return errs.WrapJoined(errs.KindStateConflict, invalidSettings(), copyErr, err)
	}
	return nil
}

func canInstallDormantConfig(actual container.InspectResponse) bool {
	state := actual.State
	if state == nil || state.Status != "created" || state.Running || state.Paused || state.Restarting || state.Dead ||
		state.OOMKilled || state.ExitCode != 0 || state.Pid != 0 || actual.RestartCount != 0 ||
		actual.NetworkSettings == nil || actual.NetworkSettings.SandboxID != "" || actual.NetworkSettings.SandboxKey != "" ||
		actual.HostConfig == nil || actual.HostConfig.PublishAllPorts || len(actual.HostConfig.PortBindings) != 0 {
		return false
	}
	for _, endpoint := range actual.NetworkSettings.Networks {
		if endpoint == nil || endpoint.EndpointID != "" || endpoint.IPPrefixLen != 0 ||
			endpoint.GlobalIPv6Address.IsValid() || endpoint.GlobalIPv6PrefixLen != 0 {
			return false
		}
	}
	started, startErr := time.Parse(time.RFC3339Nano, state.StartedAt)
	finished, finishErr := time.Parse(time.RFC3339Nano, state.FinishedAt)
	return startErr == nil && finishErr == nil && started.IsZero() && finished.IsZero()
}

func configArchive(directory, name, content string, createDirectory bool) (*bytes.Buffer, error) {
	archive := &bytes.Buffer{}
	writer := tar.NewWriter(archive)
	if createDirectory {
		if err := writer.WriteHeader(&tar.Header{Name: directory, Typeflag: tar.TypeDir, Mode: 0o755}); err != nil {
			return nil, errs.Wrap(errs.KindInternal, err)
		}
	}
	if err := writer.WriteHeader(&tar.Header{
		Name: path.Join(directory, name), Typeflag: tar.TypeReg, Mode: 0o444, Size: int64(len(content)),
	}); err != nil {
		return nil, errs.Wrap(errs.KindInternal, err)
	}
	if _, err := writer.Write([]byte(content)); err != nil {
		return nil, errs.Wrap(errs.KindInternal, err)
	}
	if err := writer.Close(); err != nil {
		return nil, errs.Wrap(errs.KindInternal, err)
	}
	return archive, nil
}
