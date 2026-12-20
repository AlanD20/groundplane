//go:build linux

package environmentdirectoryhelper

import (
	"context"
	"errors"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"golang.org/x/sys/unix"
)

// RemoveAdoptedManagedVolume removes a bounded batch only from the opened
// exact PostgreSQL directory. Replay after a lost batch may begin with no
// cursor. The caller excludes Docker holders and protects lifecycle ownership.
func (Creator) RemoveAdoptedManagedVolume(ctx context.Context, request ManagedVolumeDirectoryRemoveRequest,
	identity AdoptedManagedVolumeIdentity,
) (ManagedVolumeDirectoryRemoveResult, error) {
	if !validAdoptedManagedVolumeRequest(request, identity) {
		return ManagedVolumeDirectoryRemoveResult{}, invalidAdoptedManagedVolume()
	}
	return removeManagedVolumeWithIdentity(ctx, request, 0, &identity)
}

// InspectAdoptedManagedVolume proves exact presence, or absence at the
// protected path, before the caller can remove the candidate's Docker bind.
func (Creator) InspectAdoptedManagedVolume(ctx context.Context, request ManagedVolumeDirectoryRemoveRequest,
	identity AdoptedManagedVolumeIdentity,
) (bool, error) {
	if ctx == nil || !validAdoptedManagedVolumeRequest(request, identity) {
		return false, invalidAdoptedManagedVolume()
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	project, environment, err := openManagedVolumeEnvironmentDirectory(request.VolumeRoot, request.VolumeDir, 0, true)
	if err != nil {
		return false, err
	}
	defer unix.Close(project)
	defer unix.Close(environment)
	if err := proveAdoptedDistinctFromPrior(environment, request.ComposeKey, identity); err != nil {
		return false, err
	}
	fd, err := openDirectoryAt(environment, request.ComposeKey)
	if errors.Is(err, unix.ENOENT) {
		return false, nil
	}
	if err != nil {
		return false, invalidAdoptedManagedVolume()
	}
	defer unix.Close(fd)
	var stat unix.Stat_t
	if unix.Fstat(fd, &stat) != nil || !matchesAdoptedManagedVolume(stat, identity) {
		return false, invalidAdoptedManagedVolume()
	}
	return true, nil
}

func validAdoptedManagedVolumeRequest(
	request ManagedVolumeDirectoryRemoveRequest,
	identity AdoptedManagedVolumeIdentity,
) bool {
	scope, err := environmentpath.Parse(request.VolumeRoot, request.VolumeDir)
	return err == nil && scope.ProjectKind == environmentpath.ProjectKindBacking &&
		ids.Validate(
			ids.KindVolume,
			request.VolumeID,
		) == nil && request.ComposeKey == "db-"+strings.ToLower(request.VolumeID) &&
		identity.Device != 0 &&
		identity.Inode != 0
}

func matchesAdoptedManagedVolume(stat unix.Stat_t, identity AdoptedManagedVolumeIdentity) bool {
	return uint64(stat.Dev) == identity.Device && stat.Ino == identity.Inode && stat.Uid == 70 && stat.Gid == 70 &&
		(stat.Mode == unix.S_IFDIR|0o700 || stat.Mode == unix.S_IFDIR|0o750)
}

func matchesAdoptedManagedVolumeAt(environmentFD int, key string, identity AdoptedManagedVolumeIdentity) bool {
	var stat unix.Stat_t
	return unix.Fstatat(environmentFD, key, &stat, unix.AT_SYMLINK_NOFOLLOW) == nil &&
		matchesAdoptedManagedVolume(stat, identity)
}

func proveAdoptedDistinctFromPrior(environmentFD int, key string, identity AdoptedManagedVolumeIdentity) error {
	prior := identity.PriorComposeKey
	if prior == "" {
		return nil
	}
	if prior == key || !validComposeKey(prior) {
		return invalidAdoptedManagedVolume()
	}
	fd, err := openDirectoryAt(environmentFD, prior)
	if errors.Is(err, unix.ENOENT) {
		return nil
	}
	if err != nil {
		return invalidAdoptedManagedVolume()
	}
	defer unix.Close(fd)
	var stat unix.Stat_t
	if unix.Fstat(fd, &stat) != nil || uint64(stat.Dev) == identity.Device && stat.Ino == identity.Inode {
		return invalidAdoptedManagedVolume()
	}
	return nil
}
