package postgresruntime

import (
	"archive/tar"
	"context"
	"errors"
	"io"
	"path"
	"slices"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/client"
)

// RequiresInspection reports whether a captured runtime declares tuning
// that goes beyond the pinned PostgreSQL image and its fixed readiness probe.
func RequiresInspection(expected executionplan.BackingPostgresTuning) bool {
	health := expected.Healthcheck
	return expected.SharedMemoryBytes != 0 || expected.ConfigContent != "" || len(expected.Command) != 0 ||
		health.Interval != 0 || health.Timeout != 0 || health.StartPeriod != 0 || health.StartInterval != 0 ||
		health.Retries != 0 || health.Disable
}

func Confirm(ctx context.Context, id string, actual container.InspectResponse,
	expected executionplan.BackingPostgresTuning,
) (resultErr error) {
	command := expected.Command
	if len(command) == 0 {
		command = []string{"postgres"}
	}
	if actual.ID != id || actual.Config == nil || actual.HostConfig == nil || actual.HostConfig.Privileged ||
		!slices.Equal(actual.Config.Entrypoint, []string{"docker-entrypoint.sh"}) ||
		expected.SharedMemoryBytes != 0 && actual.HostConfig.ShmSize != expected.SharedMemoryBytes ||
		!slices.Equal(actual.Config.Cmd, command) {
		return invalidSettings()
	}
	health, want := actual.Config.Healthcheck, expected.Healthcheck
	if want.Disable {
		want.Test = []string{"NONE"}
	}
	if health == nil || !slices.Equal(health.Test, want.Test) || health.Interval != want.Interval ||
		health.Timeout != want.Timeout || health.StartPeriod != want.StartPeriod ||
		health.StartInterval != want.StartInterval || health.Retries != want.Retries {
		return invalidSettings()
	}
	if expected.ConfigContent == "" {
		return nil
	}
	target := executionplan.BackingPostgresConfigTarget
	for _, mount := range actual.Mounts {
		if mount.Destination == "/" || mount.Destination == target ||
			strings.HasPrefix(target, mount.Destination+"/") ||
			strings.HasPrefix(mount.Destination, target+"/") {
			return invalidSettings()
		}
	}
	docker, err := client.New(client.WithHost("unix:///var/run/docker.sock"))
	if err != nil {
		return errs.Wrap(errs.KindInternal, err)
	}
	defer func() { resultErr = errors.Join(resultErr, docker.Close()) }()
	copied, err := docker.CopyFromContainer(ctx, id, client.CopyFromContainerOptions{SourcePath: target})
	if err != nil {
		return errs.Wrap(errs.KindStateConflict, err)
	}
	if copied.Content == nil {
		return invalidSettings()
	}
	return errors.Join(confirmConfigArchive(copied, expected.ConfigContent), copied.Content.Close())
}

// Compose injects inline config as a root-owned regular file at create time.
// Check the permission bits and exact file bytes before starting or reusing it.
func confirmConfigArchive(copied client.CopyFromContainerResult, expected string) error {
	name, size := path.Base(executionplan.BackingPostgresConfigTarget), int64(len(expected))
	if copied.Stat.Name != name || !copied.Stat.Mode.IsRegular() || copied.Stat.Mode.Perm() != 0o444 ||
		copied.Stat.LinkTarget != "" || copied.Stat.Size != size {
		return invalidSettings()
	}
	bounded := &io.LimitedReader{R: copied.Content, N: size + 64*1024}
	archive := tar.NewReader(bounded)
	header, err := archive.Next()
	if err != nil || header.Name != name || header.Typeflag != tar.TypeReg || header.Linkname != "" ||
		header.Size != size || header.Mode != 0o444 || header.Uid != 0 || header.Gid != 0 {
		return invalidSettings()
	}
	actual, err := io.ReadAll(archive)
	if err != nil || string(actual) != expected {
		return invalidSettings()
	}
	if _, err := archive.Next(); err != io.EOF || bounded.N == 0 {
		return invalidSettings()
	}
	return nil
}

func invalidSettings() error {
	return errs.New(errs.KindStateConflict, "PostgreSQL runtime differs from its reviewed settings")
}
