//go:build linux

package mysqlrestorecandidate

import (
	"archive/tar"
	"context"
	"crypto/sha256"
	"io"
	"os"
	"path"
	"strings"

	"golang.org/x/sys/unix"
)

func verifyStorageTree(
	ctx context.Context,
	directory int,
	source storageTree,
	intent StorageTransferIntent,
) (storageTree, error) {
	copy := storageTree{entries: make(map[string]storageMember, len(source.entries))}
	verifier := storageTreeVerifier{source: source, copy: &copy, buffer: make([]byte, 64*1024), intent: intent}
	if err := verifier.verifyDirectory(ctx, directory, "."); err != nil {
		return storageTree{}, err
	}
	copy.digest = hashStorageTree(copy)
	if copy.digest != source.digest || copy.bytes != source.bytes || len(copy.entries) != len(source.entries) {
		return storageTree{}, stateError(ctx, "MySQL candidate storage tree differs from the original")
	}
	return copy, nil
}

type storageTreeVerifier struct {
	source storageTree
	copy   *storageTree
	buffer []byte
	intent StorageTransferIntent
}

func (verify *storageTreeVerifier) verifyDirectory(ctx context.Context, fd int, name string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var before unix.Stat_t
	expected := verify.source.entries[name]
	if err := unix.Fstat(fd, &before); err != nil || uint64(before.Dev) != verify.intent.Device ||
		before.Mode&unix.S_IFMT != unix.S_IFDIR || !matchesStorageMetadata(before, expected, tar.TypeDir) {
		return stateError(ctx, "MySQL candidate storage directory metadata changed")
	}
	verify.copy.entries[name] = expected
	err := iterateStorageNames(fd, func(child string) error {
		full := path.Join(name, child)
		if !validStoragePath(full) {
			return stateError(ctx, "MySQL candidate storage path is invalid")
		}
		switch verify.source.entries[full].kind {
		case tar.TypeDir:
			opened, err := openStorageDirectory(fd, child)
			if err != nil {
				return transferSystemError(err)
			}
			defer unix.Close(opened)
			return verify.verifyDirectory(ctx, opened, full)
		case tar.TypeReg:
			return verify.verifyFile(ctx, fd, child, full)
		default:
			return stateError(ctx, "MySQL candidate storage has an unexpected file or directory")
		}
	})
	if err != nil {
		return err
	}
	return unchangedTransferEntry(ctx, fd, before)
}

func (verify *storageTreeVerifier) verifyFile(ctx context.Context, fd int, name, full string) error {
	expected := verify.source.entries[full]
	opened, err := openStorageEntry(fd, name, unix.O_RDONLY, 0)
	if err != nil {
		return transferSystemError(err)
	}
	file := os.NewFile(uintptr(opened), "MySQL transferred data")
	defer file.Close()
	var before unix.Stat_t
	if err := unix.Fstat(opened, &before); err != nil || uint64(before.Dev) != verify.intent.Device ||
		before.Mode&unix.S_IFMT != unix.S_IFREG || before.Nlink != 1 || !matchesStorageMetadata(before, expected, tar.TypeReg) ||
		before.Size < 0 || uint64(before.Size) != expected.size {
		return stateError(ctx, "MySQL candidate storage file metadata changed")
	}
	sum := sha256.New()
	reader := &transferReader{ctx: ctx, input: io.LimitReader(file, int64(expected.size)+1)}
	if full == "auto.cnf" {
		value, err := io.ReadAll(reader)
		if err != nil || uint64(len(value)) != expected.size ||
			!matchesStorageUUID(string(value), verify.intent.Source.Intent.Restored.Boot.Runtime.ServerUUID) {
			return stateError(ctx, "MySQL transferred server identity changed")
		}
		_, _ = sum.Write(value)
	} else {
		count, err := io.CopyBuffer(sum, reader, verify.buffer)
		if err != nil || uint64(count) != expected.size {
			return stateError(ctx, "MySQL candidate storage file changed during readback")
		}
	}
	if [sha256.Size]byte(sum.Sum(nil)) != expected.digest {
		return stateError(ctx, "MySQL candidate storage file bytes differ from the original")
	}
	if err := unchangedTransferEntry(ctx, opened, before); err != nil {
		return err
	}
	verify.copy.entries[full] = expected
	verify.copy.bytes += expected.size
	return nil
}

func matchesStorageMetadata(stat unix.Stat_t, expected storageMember, kind byte) bool {
	return expected.kind == kind && stat.Uid == expected.uid && stat.Gid == expected.gid &&
		stat.Mode&0o7777 == expected.mode
}

func unchangedTransferEntry(ctx context.Context, fd int, before unix.Stat_t) error {
	var after unix.Stat_t
	if err := unix.Fstat(fd, &after); err != nil || after.Dev != before.Dev || after.Ino != before.Ino ||
		after.Mode != before.Mode ||
		after.Uid != before.Uid ||
		after.Gid != before.Gid ||
		after.Size != before.Size ||
		after.Mtim != before.Mtim ||
		after.Ctim != before.Ctim {
		return stateError(ctx, "MySQL candidate storage changed during verification")
	}
	return nil
}

func matchesStorageUUID(contents, uuid string) bool {
	return strings.TrimSpace(contents) == "[auto]\nserver-uuid="+uuid
}
