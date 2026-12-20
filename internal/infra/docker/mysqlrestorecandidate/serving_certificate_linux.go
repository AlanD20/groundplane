//go:build linux

package mysqlrestorecandidate

import (
	"context"
	"crypto/sha256"
	"io"
	"os"

	"golang.org/x/sys/unix"
)

// ReadServingCertificatePin reads the standard MySQL server certificate from
// the exact adopted data inode. No private key or other file is opened.
func ReadServingCertificatePin(
	ctx context.Context,
	request Request,
	expected StorageTransferEvidence,
) ([sha256.Size]byte, error) {
	var zero [sha256.Size]byte
	if ctx == nil || !validTransferredStorageRecord(expected) || validateStorageTarget(expected.Intent.Target) != nil ||
		validateLaunch(request, expected.Intent.Source.Intent.Launch) != nil {
		return zero, invalid("MySQL serving certificate requires its exact transferred candidate")
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	intent := expected.Intent
	parent, err := openStorageParent(intent.Target)
	if err != nil {
		return zero, err
	}
	defer unix.Close(parent)
	stage, target := storageStageName(request), intent.Target.CandidateComposeKey
	directory, err := openAdoptedStorage(ctx, parent, stage, target, intent)
	if err != nil {
		return zero, err
	}
	defer unix.Close(directory)
	pin, err := readMySQLServingCertificate(ctx, directory)
	if err != nil {
		return zero, err
	}
	if !namedTransferInodeMatches(parent, target, intent) || !storageNameAbsent(parent, stage) {
		return zero, stateError(ctx, "MySQL serving certificate data inode changed")
	}
	return pin, ctx.Err()
}

func readMySQLServingCertificate(ctx context.Context, directory int) ([sha256.Size]byte, error) {
	const name = "server-cert.pem"
	const limit = mysqlServingCertificateLimit
	var zero [sha256.Size]byte
	fd, err := openStorageEntry(directory, name, unix.O_RDONLY|unix.O_NONBLOCK, 0)
	if err != nil {
		return zero, stateError(ctx, "MySQL serving certificate could not be opened")
	}
	file := os.NewFile(uintptr(fd), name)
	defer file.Close()
	var before, after unix.Stat_t
	if unix.Fstat(fd, &before) != nil || before.Mode&unix.S_IFMT != unix.S_IFREG ||
		before.Nlink != 1 || before.Size <= 0 || before.Size > limit {
		return zero, stateError(ctx, "MySQL serving certificate file is invalid")
	}
	raw, err := io.ReadAll(io.LimitReader(file, limit+1))
	defer clear(raw)
	if err != nil || int64(len(raw)) != before.Size {
		return zero, stateError(ctx, "MySQL serving certificate changed during readback")
	}
	if unix.Fstatat(directory, name, &after, unix.AT_SYMLINK_NOFOLLOW) != nil ||
		before.Dev != after.Dev || before.Ino != after.Ino || before.Mode != after.Mode || before.Size != after.Size ||
		before.Nlink != after.Nlink || before.Mtim != after.Mtim || before.Ctim != after.Ctim {
		return zero, stateError(ctx, "MySQL serving certificate changed during readback")
	}
	return parseMySQLServingCertificate(ctx, raw)
}
