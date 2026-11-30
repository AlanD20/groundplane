package softwarepreparation

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"

	"github.com/AlanD20/groundplane/pkg/errs"
)

type volumeInspection struct {
	Name    string            `json:"Name"`
	Driver  string            `json:"Driver"`
	Labels  map[string]string `json:"Labels"`
	Options map[string]string `json:"Options"`
}

type containerMountInspection struct {
	Type        string `json:"Type"`
	Name        string `json:"Name"`
	Destination string `json:"Destination"`
}

func preparationBuilderVolume(builder string) string {
	return preparationBuilderNode(builder) + "_state"
}

func preparationBuilderNode(builder string) string { return "buildx_buildkit_" + builder + "0" }

func (operation *dockerOperation) ensureBuilderVolume(ctx context.Context) error {
	stateDirectory := filepath.Join(operation.directory, "buildkit-state")
	if err := os.Mkdir(stateDirectory, 0o700); err != nil {
		return errs.Wrap(errs.KindInternal, err)
	}
	if _, err := operation.run(ctx, commandTimeout,
		"volume", "create", "--driver", "local",
		"--label", "com.groundplane.managed=true",
		"--label", "com.groundplane.kind=software-build-state",
		"--label", "com.groundplane.software-operation="+operation.operationID,
		"--opt", "type=none", "--opt", "o=bind", "--opt", "device="+stateDirectory,
		operation.builderVolume,
	); err != nil {
		return err
	}
	inspection, found, err := operation.inspectBuilderVolume(ctx)
	if err != nil {
		return err
	}
	if !found || !operation.ownsBuilderVolume(inspection) {
		return errs.New(errs.KindStateConflict, "software build state ownership is invalid")
	}
	return nil
}

func (operation *dockerOperation) inspectBuilderVolume(
	ctx context.Context,
) (volumeInspection, bool, error) {
	result, err := operation.run(ctx, cleanupTimeout,
		"volume", "ls", "--quiet", "--no-trunc", "--filter", "name="+operation.builderVolume)
	if err != nil {
		return volumeInspection{}, false, err
	}
	found := false
	for _, name := range strings.Fields(string(result.Stdout)) {
		if name == operation.builderVolume {
			if found {
				return volumeInspection{}, false,
					errs.New(errs.KindStateConflict, "software build state identity is ambiguous")
			}
			found = true
		}
	}
	if !found {
		return volumeInspection{}, false, nil
	}
	result, err = operation.run(ctx, cleanupTimeout,
		"volume", "inspect", "--format", "{{json .}}", operation.builderVolume)
	if err != nil {
		return volumeInspection{}, false, err
	}
	var inspection volumeInspection
	if err := json.Unmarshal(bytes.TrimSpace(result.Stdout), &inspection); err != nil {
		return volumeInspection{}, false, errs.Wrap(errs.KindInternal, err)
	}
	return inspection, true, nil
}

func (operation *dockerOperation) ownsBuilderVolume(inspection volumeInspection) bool {
	return inspection.Name == operation.builderVolume && inspection.Driver == "local" &&
		inspection.Labels["com.groundplane.managed"] == "true" &&
		inspection.Labels["com.groundplane.kind"] == "software-build-state" &&
		inspection.Labels["com.groundplane.software-operation"] == operation.operationID &&
		inspection.Options["type"] == "none" && inspection.Options["o"] == "bind" &&
		inspection.Options["device"] == filepath.Join(operation.directory, "buildkit-state")
}

func (operation *dockerOperation) verifyBuilderVolume(ctx context.Context) error {
	return operation.verifyBuilderStateMount(ctx, preparationBuilderNode(operation.builder))
}

func (operation *dockerOperation) verifyBuilderStateMount(ctx context.Context, node string) error {
	result, err := operation.run(ctx, cleanupTimeout,
		"container", "inspect", "--format", "{{json .Mounts}}", node)
	if err != nil {
		return err
	}
	var mounts []containerMountInspection
	if err := json.Unmarshal(bytes.TrimSpace(result.Stdout), &mounts); err != nil {
		return errs.Wrap(errs.KindInternal, err)
	}
	found := false
	for _, mount := range mounts {
		if mount.Destination != "/var/lib/buildkit" {
			continue
		}
		if found || mount.Type != "volume" || mount.Name != operation.builderVolume {
			return errs.New(errs.KindStateConflict, "software builder state mount is invalid")
		}
		found = true
	}
	if !found {
		return errs.New(errs.KindStateConflict, "software builder state mount is missing")
	}
	return nil
}

func (operation *dockerOperation) cleanupBuilder(ctx context.Context) error {
	node := preparationBuilderNode(operation.builder)
	result, err := operation.run(ctx, cleanupTimeout, "container", "ls", "--all", "--quiet", "--no-trunc",
		"--filter", "name=^/"+node+"$")
	if err != nil {
		return err
	}
	identity := strings.TrimSpace(string(result.Stdout))
	if identity == "" {
		return operation.removeBuilderVolume(ctx)
	}
	if !digestPattern.MatchString("sha256:" + identity) {
		return errs.New(errs.KindStateConflict, "software builder container identity is invalid")
	}
	volume, found, err := operation.inspectBuilderVolume(ctx)
	if err != nil {
		return err
	}
	if !found || !operation.ownsBuilderVolume(volume) {
		return errs.New(errs.KindStateConflict, "software build state ownership is invalid")
	}
	if err := operation.verifyBuilderStateMount(ctx, identity); err != nil {
		return err
	}
	if _, err := operation.run(ctx, cleanupTimeout, "container", "rm", "--force", identity); err != nil {
		return err
	}
	// The builder's client configuration lives in the workspace. The caller
	// removes it along with source files after all owned Docker state is gone.
	return operation.removeBuilderVolume(ctx)
}

func (operation *dockerOperation) removeBuilderVolume(ctx context.Context) error {
	inspection, found, err := operation.inspectBuilderVolume(ctx)
	if err != nil || !found {
		return err
	}
	if !operation.ownsBuilderVolume(inspection) {
		return errs.New(errs.KindStateConflict, "software build state ownership is invalid")
	}
	_, err = operation.run(ctx, cleanupTimeout, "volume", "rm", operation.builderVolume)
	return err
}
