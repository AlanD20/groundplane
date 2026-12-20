//go:build !linux

package environmentdirectoryhelper

import "context"

func (Creator) RemoveAdoptedManagedVolume(context.Context, ManagedVolumeDirectoryRemoveRequest,
	AdoptedManagedVolumeIdentity,
) (ManagedVolumeDirectoryRemoveResult, error) {
	return ManagedVolumeDirectoryRemoveResult{}, invalidAdoptedManagedVolume()
}

func (Creator) InspectAdoptedManagedVolume(context.Context, ManagedVolumeDirectoryRemoveRequest,
	AdoptedManagedVolumeIdentity,
) (bool, error) {
	return false, invalidAdoptedManagedVolume()
}
