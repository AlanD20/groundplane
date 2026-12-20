package instancestage

import (
	"context"
	"maps"

	"github.com/AlanD20/groundplane/pkg/errs"
	"github.com/containerd/errdefs"
	"github.com/moby/moby/client"
)

type volumeClient interface {
	VolumeInspect(context.Context, string, client.VolumeInspectOptions) (client.VolumeInspectResult, error)
	VolumeCreate(context.Context, client.VolumeCreateOptions) (client.VolumeCreateResult, error)
	VolumeRemove(context.Context, string, client.VolumeRemoveOptions) (client.VolumeRemoveResult, error)
	Close() error
}

type Manager struct {
	volumes volumeClient
	root    stageRoot
}

// New connects only to the same fixed local Docker socket used by the Agent.
func New() (*Manager, error) {
	root, err := agentStageRoot()
	if err != nil {
		return nil, err
	}
	docker, err := client.New(client.WithHost("unix:///var/run/docker.sock"))
	if err != nil {
		return nil, errs.Wrap(errs.KindInternal, err)
	}
	return &Manager{volumes: docker, root: root}, nil
}

func (manager *Manager) Close() error { return manager.volumes.Close() }

func (manager *Manager) inspect(ctx context.Context, spec Spec) (Volume, bool, error) {
	result, err := manager.volumes.VolumeInspect(ctx, spec.VolumeName(), client.VolumeInspectOptions{})
	if errdefs.IsNotFound(err) {
		return Volume{}, false, nil
	}
	if err != nil {
		return Volume{}, false, errs.Wrap(errs.KindStorageUnavailable, err)
	}
	value := result.Volume
	return Volume{
		Name:    value.Name,
		Driver:  value.Driver,
		Scope:   value.Scope,
		Options: value.Options,
		Labels:  value.Labels,
	}, true, nil
}

func compareVolume(actual, expected Volume) error {
	if actual.Name != expected.Name || actual.Driver != expected.Driver || actual.Scope != expected.Scope ||
		!maps.Equal(actual.Options, expected.Options) || !maps.Equal(actual.Labels, expected.Labels) {
		return errs.New(errs.KindStateConflict, "database instance stage volume differs from its owned directory")
	}
	return nil
}

func checkContext(ctx context.Context, spec Spec) error {
	if ctx == nil {
		return errs.New(errs.KindValidationFailed, "database instance staging context is required")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return spec.Validate()
}
