//go:build linux

package mysqlrestorecandidate

import (
	"context"
	"errors"
	"os"
	"strings"

	"github.com/AlanD20/groundplane/pkg/errs"
	"golang.org/x/sys/unix"
)

func (executor *Executor) prepareStorageTransfer(ctx context.Context, request Request, intent StorageTransferIntent,
	record StorageTransferRecorder,
) (StorageTransferEvidence, error) {
	parent, err := openStorageParent(intent.Target)
	if err != nil {
		return StorageTransferEvidence{}, err
	}
	defer unix.Close(parent)
	stage := storageStageName(request)
	if err := unix.Mkdirat(parent, stage, 0o700); err != nil {
		return StorageTransferEvidence{}, stateError(ctx, "cannot create unused private MySQL transfer stage")
	}
	fd, err := openStorageDirectory(parent, stage)
	if err != nil {
		return StorageTransferEvidence{}, transferSystemError(err)
	}
	defer unix.Close(fd)
	var stat unix.Stat_t
	if err := unix.Fstat(fd, &stat); err != nil {
		return StorageTransferEvidence{}, transferSystemError(err)
	}
	intent.Device, intent.Inode = uint64(stat.Dev), stat.Ino
	if err := unix.Fsync(parent); err != nil {
		return StorageTransferEvidence{}, transferSystemError(err)
	}
	if err := record(ctx, intent); err != nil {
		return StorageTransferEvidence{}, err
	}
	return executor.transferStorage(ctx, request, intent, parent)
}

func (executor *Executor) resumeStorageTransfer(
	ctx context.Context,
	request Request,
	intent StorageTransferIntent,
) (StorageTransferEvidence, error) {
	parent, err := openStorageParent(intent.Target)
	if err != nil {
		return StorageTransferEvidence{}, err
	}
	defer unix.Close(parent)
	return executor.transferStorage(ctx, request, intent, parent)
}

func discardStorageTransfer(ctx context.Context, request Request, intent StorageTransferIntent) error {
	parent, err := openStorageParent(intent.Target)
	if err != nil {
		return err
	}
	defer unix.Close(parent)
	return discardStorageStage(ctx, parent, storageStageName(request), intent)
}

func discardStorageStage(ctx context.Context, parent int, name string, intent StorageTransferIntent) error {
	if !storageNameAbsent(parent, intent.Target.CandidateComposeKey) {
		return stateError(ctx, "cannot discard MySQL transfer stage with an occupied managed target")
	}
	fd, err := openStorageDirectory(parent, name)
	if errors.Is(err, unix.ENOENT) {
		return nil
	}
	if err != nil {
		return transferSystemError(err)
	}
	defer unix.Close(fd)
	if intent.Inode == 0 {
		var stat unix.Stat_t
		if err := unix.Fstat(fd, &stat); err != nil || stat.Uid != 0 || stat.Mode != unix.S_IFDIR|0o700 {
			return stateError(ctx, "unrecorded MySQL transfer stage is foreign")
		}
		intent.Device, intent.Inode = uint64(stat.Dev), stat.Ino
		// Rmdir below itself proves the unrecorded stage is empty. Never
		// descend into a stage without its exact prior durable identity.
	} else {
		if !namedTransferInodeMatches(parent, name, intent) {
			return stateError(ctx, "MySQL transfer cleanup differs from the durable stage inode")
		}
		if err := clearTransferTree(ctx, fd, 0); err != nil {
			return err
		}
	}
	if !namedTransferInodeMatches(parent, name, intent) {
		return stateError(ctx, "MySQL transfer stage inode changed before cleanup")
	}
	if err := unix.Unlinkat(parent, name, unix.AT_REMOVEDIR); err != nil {
		return transferSystemError(err)
	}
	return transferSystemError(unix.Fsync(parent))
}

func (executor *Executor) transferStorage(
	ctx context.Context,
	request Request,
	intent StorageTransferIntent,
	parent int,
) (StorageTransferEvidence, error) {
	stage := storageStageName(request)
	target := intent.Target.CandidateComposeKey
	if err := checkPriorStorage(ctx, parent, intent); err != nil {
		return StorageTransferEvidence{}, err
	}
	candidate, adopted, err := openTransferInode(ctx, parent, stage, target, intent)
	if err != nil {
		return StorageTransferEvidence{}, err
	}
	defer unix.Close(candidate)
	var stagedDigest [32]byte
	if !adopted {
		// The exact journaled inode may contain a partial copy after a lost
		// worker. Clear only its descriptor-confined contents before replay.
		if err := clearTransferTree(ctx, candidate, 0); err != nil {
			return StorageTransferEvidence{}, err
		}
		staged, err := executor.readSourceTree(ctx, intent, candidate)
		if err != nil {
			return StorageTransferEvidence{}, err
		}
		stagedDigest = staged.digest
	}
	source, err := executor.readSourceTree(ctx, intent, -1)
	if err != nil {
		return StorageTransferEvidence{}, err
	}
	if !adopted && source.digest != stagedDigest {
		return StorageTransferEvidence{}, stateError(ctx, "MySQL candidate source changed while materializing its data")
	}
	copy, err := verifyStorageTree(ctx, candidate, source, intent)
	if err != nil {
		return StorageTransferEvidence{}, err
	}
	if err := executor.checkTransfer(ctx, request, intent.Source, intent.Target); err != nil {
		return StorageTransferEvidence{}, err
	}
	if err := ctx.Err(); err != nil {
		return StorageTransferEvidence{}, err
	}
	name := stage
	if adopted {
		name = target
	}
	if !namedTransferInodeMatches(parent, name, intent) {
		return StorageTransferEvidence{}, stateError(ctx, "MySQL transfer inode changed before adoption")
	}
	if !adopted {
		if err := unix.Renameat2(parent, stage, parent, target, unix.RENAME_NOREPLACE); err != nil {
			return StorageTransferEvidence{}, transferSystemError(err)
		}
	}
	if !namedTransferInodeMatches(parent, target, intent) || !storageNameAbsent(parent, stage) {
		return StorageTransferEvidence{}, stateError(ctx, "MySQL transfer target differs from the promoted data inode")
	}
	if err := unix.Fsync(parent); err != nil {
		return StorageTransferEvidence{}, transferSystemError(err)
	}
	return StorageTransferEvidence{Intent: intent, DockerVolume: managedStorageName(intent.Target.CandidateVolumeID),
		ServerUUID: intent.Source.Intent.Restored.Boot.Runtime.ServerUUID, TreeSHA256: copy.digest, Bytes: copy.bytes, Entries: uint64(len(copy.entries))}, nil
}

func storageStageName(request Request) string {
	return ".gp-mysql-transfer-" + strings.ToLower(request.AttemptID)
}

func openStorageParent(target StorageTarget) (int, error) {
	root, err := unix.Openat2(unix.AT_FDCWD, target.VolumeRoot, &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS,
	})
	if err != nil {
		return -1, transferSystemError(err)
	}
	for _, name := range []string{"platform", target.BackingServiceID, target.EnvironmentID} {
		if !agentOwnedStorageParent(root) {
			_ = unix.Close(root)
			return -1, errs.New(errs.KindStateConflict, "MySQL managed volume parent ownership is invalid")
		}
		child, err := openStorageDirectory(root, name)
		_ = unix.Close(root)
		if err != nil {
			return -1, transferSystemError(err)
		}
		root = child
	}
	if !agentOwnedStorageParent(root) {
		_ = unix.Close(root)
		return -1, errs.New(errs.KindStateConflict, "MySQL managed volume parent ownership is invalid")
	}
	return root, nil
}

func agentOwnedStorageParent(fd int) bool {
	var stat unix.Stat_t
	return unix.Fstat(fd, &stat) == nil && stat.Uid == 0 && stat.Mode&0o022 == 0
}

func openStorageDirectory(parent int, name string) (int, error) {
	return openStorageEntry(parent, name, unix.O_RDONLY|unix.O_DIRECTORY, 0)
}

func openStorageEntry(parent int, name string, flags int, permissions uint64) (int, error) {
	return unix.Openat2(parent, name, &unix.OpenHow{
		Flags: uint64(flags | unix.O_CLOEXEC | unix.O_NOFOLLOW | unix.O_NONBLOCK), Mode: permissions,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS | unix.RESOLVE_NO_XDEV,
	})
}

func openTransferInode(
	ctx context.Context,
	parent int,
	stage, target string,
	intent StorageTransferIntent,
) (int, bool, error) {
	name, adopted := stage, false
	if storageNameAbsent(parent, stage) {
		name, adopted = target, true
	} else if !storageNameAbsent(parent, target) {
		return -1, false, stateError(ctx, "MySQL transfer target is already occupied")
	}
	fd, err := openStorageDirectory(parent, name)
	if err != nil {
		return -1, false, transferSystemError(err)
	}
	var stat unix.Stat_t
	if unix.Fstat(fd, &stat) != nil || uint64(stat.Dev) != intent.Device || stat.Ino != intent.Inode ||
		!namedTransferInodeMatches(parent, name, intent) {
		_ = unix.Close(fd)
		return -1, false, stateError(ctx, "MySQL transfer staged or adopted inode differs from the durable intent")
	}
	return fd, adopted, nil
}

func checkPriorStorage(ctx context.Context, fd int, intent StorageTransferIntent) error {
	prior := intent.Target.PriorComposeKey
	if prior == "" {
		return nil
	}
	var stat unix.Stat_t
	err := unix.Fstatat(fd, prior, &stat, unix.AT_SYMLINK_NOFOLLOW)
	if err == nil && stat.Mode&unix.S_IFMT == unix.S_IFDIR && !matchesTransferInode(stat, intent) {
		return nil
	}
	if errors.Is(err, unix.ENOENT) {
		return nil
	}
	return stateError(ctx, "MySQL prior volume path is foreign or overlaps candidate storage")
}

func namedTransferInodeMatches(parent int, name string, intent StorageTransferIntent) bool {
	var stat unix.Stat_t
	return unix.Fstatat(parent, name, &stat, unix.AT_SYMLINK_NOFOLLOW) == nil && matchesTransferInode(stat, intent)
}

func matchesTransferInode(stat unix.Stat_t, intent StorageTransferIntent) bool {
	return stat.Mode&unix.S_IFMT == unix.S_IFDIR && uint64(stat.Dev) == intent.Device && stat.Ino == intent.Inode
}

func storageNameAbsent(parent int, name string) bool {
	var stat unix.Stat_t
	return errors.Is(unix.Fstatat(parent, name, &stat, unix.AT_SYMLINK_NOFOLLOW), unix.ENOENT)
}

func clearTransferTree(ctx context.Context, directory int, depth int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if depth > maximumTransferDepth {
		return stateError(ctx, "MySQL transfer stage contains an unsupported directory depth")
	}
	return iterateStorageNames(directory, func(name string) error {
		var stat unix.Stat_t
		if err := unix.Fstatat(directory, name, &stat, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			return transferSystemError(err)
		}
		switch stat.Mode & unix.S_IFMT {
		case unix.S_IFREG:
			return transferSystemError(unix.Unlinkat(directory, name, 0))
		case unix.S_IFDIR:
			child, err := openStorageDirectory(directory, name)
			if err != nil {
				return transferSystemError(err)
			}
			err = clearTransferTree(ctx, child, depth+1)
			_ = unix.Close(child)
			if err != nil {
				return err
			}
			return transferSystemError(unix.Unlinkat(directory, name, unix.AT_REMOVEDIR))
		default:
			return stateError(ctx, "MySQL transfer stage contains a foreign file type")
		}
	})
}

func iterateStorageNames(directory int, visit func(string) error) error {
	duplicate, err := openStorageDirectory(directory, ".")
	if err != nil {
		return transferSystemError(err)
	}
	file := os.NewFile(uintptr(duplicate), "MySQL candidate transfer directory")
	defer file.Close()
	for {
		names, err := file.Readdirnames(128)
		for _, name := range names {
			if err := visit(name); err != nil {
				return err
			}
		}
		if err != nil {
			return directoryReadError(err)
		}
	}
}

func transferSystemError(err error) error {
	if err == nil {
		return nil
	}
	return errs.Wrap(errs.KindStorageUnavailable, err)
}
