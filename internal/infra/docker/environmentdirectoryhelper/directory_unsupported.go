//go:build !linux

package environmentdirectoryhelper

import (
	"context"

	"github.com/AlanD20/groundplane/pkg/errs"
)

type Creator struct{}

func (Creator) InspectManagedVolume(context.Context, ManagedVolumeInspectRequest) (ManagedVolumeObservation, error) {
	return ManagedVolumeObservation{}, errs.New(errs.KindNotImplemented, "Volume directory inspection requires Linux")
}

func (Creator) Absent(context.Context, string, string) (bool, error) {
	return false, errs.New(errs.KindNotImplemented, "Environment directory inspection requires Linux")
}

func (Creator) Create(context.Context, string, string) error {
	return errs.New(errs.KindNotImplemented, "Environment directory creation requires Linux")
}

func (Creator) EnsureManagedVolumes(context.Context, ManagedVolumeEnsureRequest) error {
	return errs.New(errs.KindNotImplemented, "Managed volume directory creation requires Linux")
}

func (Creator) RemoveManagedVolume(
	context.Context,
	ManagedVolumeDirectoryRemoveRequest,
) (ManagedVolumeDirectoryRemoveResult, error) {
	return ManagedVolumeDirectoryRemoveResult{}, errs.New(
		errs.KindNotImplemented,
		"Managed volume directory removal requires Linux",
	)
}

func (Creator) Remove(context.Context, string, string) error {
	return errs.New(errs.KindNotImplemented, "Environment directory removal requires Linux")
}

func InspectRetainedPostgresData(context.Context, string, string) (uint64, uint64, error) {
	return 0, 0, errs.New(errs.KindNotImplemented, "PostgreSQL Volume directory inspection requires Linux")
}
