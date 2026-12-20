//go:build linux

package mysqlrestorecandidate

import (
	"context"
	"io"
	"os"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/mysql84protocol"
	"golang.org/x/sys/unix"
)

// ReadOriginalStorage reads only the server UUID under the exact owned MySQL
// bind. The lifecycle owner must surround it with exact Docker observations.
func ReadOriginalStorage(ctx context.Context, volumeRoot string,
	prior backingchange.DirectPredecessor,
) (backingchange.MySQLFenceStorage, error) {
	var zero backingchange.MySQLFenceStorage
	if ctx == nil || prior.Target.Engine != backingchange.MySQL || prior.Validate(volumeRoot) != nil {
		return zero, invalid("MySQL predecessor storage requires its exact approved scope")
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	parent, err := openStorageParent(StorageTarget{VolumeRoot: volumeRoot,
		BackingServiceID: prior.Target.ProjectID, EnvironmentID: prior.Target.EnvironmentID})
	if err != nil {
		return zero, err
	}
	defer unix.Close(parent)
	directory, err := openStorageDirectory(parent, prior.Target.DataVolumeKey)
	if err != nil {
		return zero, transferSystemError(err)
	}
	defer unix.Close(directory)
	var opened, current unix.Stat_t
	if err := unix.Fstat(directory, &opened); err != nil {
		return zero, transferSystemError(err)
	}
	uuid, err := readOriginalStorageUUID(ctx, directory)
	if err != nil {
		return zero, err
	}
	if err := unix.Fstatat(parent, prior.Target.DataVolumeKey, &current, unix.AT_SYMLINK_NOFOLLOW); err != nil ||
		current.Mode&unix.S_IFMT != unix.S_IFDIR || current.Dev != opened.Dev || current.Ino != opened.Ino {
		return zero, stateError(ctx, "MySQL predecessor directory changed during readback")
	}
	identity := backingchange.MySQLFenceStorage{Device: uint64(opened.Dev), Inode: opened.Ino, ServerUUID: uuid}
	if !identity.Valid() {
		return zero, stateError(ctx, "MySQL predecessor directory identity is invalid")
	}
	return identity, ctx.Err()
}

func readOriginalStorageUUID(ctx context.Context, directory int) (string, error) {
	const maxUUIDFile = 512
	fd, err := openStorageEntry(directory, "auto.cnf", unix.O_RDONLY, 0)
	if err != nil {
		return "", transferSystemError(err)
	}
	file := os.NewFile(uintptr(fd), "auto.cnf")
	defer file.Close()
	var before, after unix.Stat_t
	if err := unix.Fstat(fd, &before); err != nil || before.Mode&unix.S_IFMT != unix.S_IFREG ||
		before.Nlink != 1 || before.Size <= 0 || before.Size > maxUUIDFile {
		return "", stateError(ctx, "MySQL predecessor server UUID file is invalid")
	}
	raw, err := io.ReadAll(io.LimitReader(file, maxUUIDFile+1))
	defer clear(raw)
	if err != nil || int64(len(raw)) != before.Size {
		return "", stateError(ctx, "MySQL predecessor server UUID file changed during readback")
	}
	if err := unix.Fstatat(directory, "auto.cnf", &after, unix.AT_SYMLINK_NOFOLLOW); err != nil ||
		before.Dev != after.Dev || before.Ino != after.Ino || before.Mode != after.Mode || before.Size != after.Size ||
		before.Nlink != after.Nlink || before.Mtim != after.Mtim || before.Ctim != after.Ctim {
		return "", stateError(ctx, "MySQL predecessor server UUID file changed during readback")
	}
	uuid, ok := strings.CutPrefix(strings.TrimSpace(string(raw)), "[auto]\nserver-uuid=")
	if !ok || !mysql84protocol.ValidInstanceUUID(uuid) {
		return "", stateError(ctx, "MySQL predecessor server UUID is invalid")
	}
	return uuid, ctx.Err()
}
