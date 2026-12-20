//go:build linux

package pginstancebackup

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/pkg/errs"
	"golang.org/x/sys/unix"
)

const maximumSeedManifestBytes = 128 * 1024 * 1024

func interruptedSeedPayloadNonempty(directory *os.File) (_ bool, resultErr error) {
	// A duplicated descriptor shares its current offset. Reopen the already
	// pinned directory for each observation without resolving the host path.
	fd, err := unix.Openat(int(directory.Fd()), ".", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return false, errs.Wrap(errs.KindStorageUnavailable, err)
	}
	entries := os.NewFile(uintptr(fd), "seed payload")
	defer func() { resultErr = errors.Join(resultErr, entries.Close()) }()
	names, err := entries.Readdirnames(1)
	if errors.Is(err, io.EOF) && len(names) == 0 {
		return false, nil
	}
	if err != nil || len(names) != 1 {
		return false, errs.WrapJoined(errs.KindStorageUnavailable, invalidReplicationSeed(), err)
	}
	return true, nil
}

func observeReplicationSeedPayload(
	ctx context.Context,
	stage *instancestage.Stage,
) (backingchange.PostgresStorageIdentity, string, error) {
	return observeReplicationSeedStorage(ctx, stage, false)
}

func observeReplicationSeedStorage(
	ctx context.Context,
	stage *instancestage.Stage,
	promoted bool,
) (backingchange.PostgresStorageIdentity, string, error) {
	var zero backingchange.PostgresStorageIdentity
	parent, device, _, err := stage.DuplicateDirectory()
	if err != nil {
		return zero, "", err
	}
	defer parent.Close()
	child, err := unix.Openat(
		int(parent.Fd()),
		"data",
		unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW,
		0,
	)
	if err != nil {
		return zero, "", invalidReplicationSeed()
	}
	defer unix.Close(child)
	var directory unix.Stat_t
	if unix.Fstat(child, &directory) != nil || directory.Uid != 70 || directory.Dev != device || directory.Ino == 0 ||
		!matchesReplicationSeedSignal(child, promoted) || !emptyReplicationSeedFile(child, "postgresql.auto.conf") {
		return zero, "", invalidReplicationSeed()
	}
	var recovery unix.Stat_t
	if !errors.Is(unix.Fstatat(child, "recovery.signal", &recovery, unix.AT_SYMLINK_NOFOLLOW), unix.ENOENT) {
		return zero, "", invalidReplicationSeed()
	}
	digest, err := readReplicationSeedManifest(ctx, child)
	if err != nil {
		return zero, "", err
	}
	return backingchange.PostgresStorageIdentity{Device: directory.Dev, Inode: directory.Ino}, digest, nil
}

func matchesReplicationSeedSignal(directory int, promoted bool) bool {
	if !promoted {
		return emptyReplicationSeedFile(directory, "standby.signal")
	}
	var signal unix.Stat_t
	return errors.Is(unix.Fstatat(directory, "standby.signal", &signal, unix.AT_SYMLINK_NOFOLLOW), unix.ENOENT)
}

func emptyReplicationSeedFile(directory int, name string) bool {
	var file unix.Stat_t
	return unix.Fstatat(directory, name, &file, unix.AT_SYMLINK_NOFOLLOW) == nil &&
		file.Mode&unix.S_IFMT == unix.S_IFREG && file.Uid == 70 && file.Nlink == 1 && file.Size == 0
}

func readReplicationSeedManifest(ctx context.Context, directory int) (string, error) {
	fd, err := unix.Openat(
		directory,
		"backup_manifest",
		unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK,
		0,
	)
	if err != nil {
		return "", invalidReplicationSeed()
	}
	file := os.NewFile(uintptr(fd), "backup_manifest")
	defer file.Close()
	var before, after unix.Stat_t
	if unix.Fstat(fd, &before) != nil || before.Mode&unix.S_IFMT != unix.S_IFREG || before.Uid != 70 ||
		before.Nlink != 1 || before.Size <= 0 || before.Size > maximumSeedManifestBytes {
		return "", invalidReplicationSeed()
	}
	hasher := sha256.New()
	reader := &io.LimitedReader{R: file, N: maximumSeedManifestBytes + 1}
	count, err := io.Copy(hasher, reader)
	if canceled := ctx.Err(); canceled != nil {
		return "", canceled
	}
	if err != nil || count != before.Size || unix.Fstat(fd, &after) != nil ||
		before.Size != after.Size || before.Mtim != after.Mtim || before.Ctim != after.Ctim {
		return "", invalidReplicationSeed()
	}
	return hex.EncodeToString(hasher.Sum(nil)), nil
}
