//go:build linux

package composehelper

import (
	"github.com/AlanD20/groundplane/internal/infra/docker/environmentdirectoryhelper"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"golang.org/x/sys/unix"
)

// The helper can mount just this approved Environment directory read-only.
// A mount boundary at that directory is expected; the adopted leaf must not
// introduce any additional mount or symlink boundary of its own.
func verifyDormantPostgresInode(directory, key string, adopted pginstancebackup.RestoreCandidateTransfer) error {
	identity, err := readPostgresDataIdentity(directory, key)
	if err != nil {
		return err
	}
	if identity.Device != adopted.DataDevice || identity.Inode != adopted.DataInode {
		return foreignDormantPostgresRestore()
	}
	return nil
}

func readPostgresDataIdentity(directory, key string) (PostgresDataIdentity, error) {
	data, err := environmentdirectoryhelper.StatOwnedVolumeDirectory(directory, key)
	if err != nil {
		return PostgresDataIdentity{}, err
	}
	if data.Uid != 70 || data.Gid != 70 || (data.Mode != unix.S_IFDIR|0o700 && data.Mode != unix.S_IFDIR|0o750) {
		return PostgresDataIdentity{}, foreignDormantPostgresRestore()
	}
	return PostgresDataIdentity{Device: uint64(data.Dev), Inode: data.Ino}, nil
}

func readPostgresVolumeIdentity(directory, key string) (PostgresDataIdentity, error) {
	data, err := environmentdirectoryhelper.StatOwnedVolumeDirectory(directory, key)
	if err != nil {
		return PostgresDataIdentity{}, err
	}
	return PostgresDataIdentity{Device: uint64(data.Dev), Inode: data.Ino}, nil
}
