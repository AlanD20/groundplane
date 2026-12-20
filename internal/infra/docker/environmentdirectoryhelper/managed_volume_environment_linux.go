//go:build linux

package environmentdirectoryhelper

import (
	"fmt"

	"golang.org/x/sys/unix"

	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/pkg/errs"
)

// openEnvironmentDirectory returns both the stable Project directory and its
// Environment child. Callers own and must close both descriptors.
func openEnvironmentDirectory(volumeRoot, volumeDirectory string, expectedUID uint32) (int, int, error) {
	return openManagedVolumeEnvironmentDirectory(volumeRoot, volumeDirectory, expectedUID, false)
}

func openManagedVolumeEnvironmentDirectory(volumeRoot, volumeDirectory string, expectedUID uint32,
	confineRoot bool,
) (int, int, error) {
	scope, err := environmentpath.Parse(volumeRoot, volumeDirectory)
	if err != nil {
		return -1, -1, err
	}
	const flags = unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC | unix.O_NOFOLLOW
	var rootFD int
	if confineRoot {
		rootFD, err = unix.Openat2(unix.AT_FDCWD, volumeRoot, &unix.OpenHow{
			Flags: flags, Resolve: unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS,
		})
	} else {
		rootFD, err = unix.Open(volumeRoot, flags, 0)
	}
	if err != nil {
		return -1, -1, errs.Wrap(errs.KindInternal, fmt.Errorf("open Environment volume root: %w", err))
	}
	if err := validateDirectory(rootFD, expectedUID); err != nil {
		_ = unix.Close(rootFD)
		return -1, -1, err
	}
	components := []string{scope.TenantID, scope.ProjectID}
	if scope.ProjectKind == environmentpath.ProjectKindBacking {
		components[0] = "platform"
	}
	parentFD := rootFD
	for _, component := range components {
		nextFD, openErr := openDirectoryAt(parentFD, component)
		closeErr := unix.Close(parentFD)
		if openErr != nil {
			return -1, -1, errs.Wrap(errs.KindInternal, fmt.Errorf("open Environment directory ancestor: %w", openErr))
		}
		if closeErr != nil {
			_ = unix.Close(nextFD)
			return -1, -1, errs.Wrap(errs.KindInternal, closeErr)
		}
		if err := validateDirectory(nextFD, expectedUID); err != nil {
			_ = unix.Close(nextFD)
			return -1, -1, err
		}
		parentFD = nextFD
	}
	environmentFD, err := openDirectoryAt(parentFD, scope.EnvironmentID)
	if err != nil {
		_ = unix.Close(parentFD)
		return -1, -1, errs.Wrap(errs.KindInternal, fmt.Errorf("open Environment directory: %w", err))
	}
	if err := validateDirectory(environmentFD, expectedUID); err != nil {
		_ = unix.Close(environmentFD)
		_ = unix.Close(parentFD)
		return -1, -1, err
	}
	return parentFD, environmentFD, nil
}
