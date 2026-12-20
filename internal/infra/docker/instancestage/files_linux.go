//go:build linux

package instancestage

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"strings"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/pkg/errs"
	"golang.org/x/sys/unix"
)

const ownershipFile = "owner.json"
const privateMode = 0o700
const ownedFileMode = 0o600
const maximumOwnerBytes = 512
const confinedPath = unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS | unix.RESOLVE_BENEATH | unix.RESOLVE_NO_XDEV

var errStageAbsent = errors.New("database instance stage directory is absent")

type fileOwner struct{ uid, gid uint32 }

type stageRoot struct {
	path              string
	owner             fileOwner
	postgresToolOwner fileOwner
	mysqlToolOwner    fileOwner
}

type ownerRecord struct {
	TaskID    string `json:"task_id"`
	AttemptID string `json:"attempt_id"`
	Engine    Engine `json:"engine"`
	Device    uint64 `json:"device"`
	Inode     uint64 `json:"inode"`
}

func agentStageRoot() (stageRoot, error) {
	if os.Geteuid() != 0 {
		return stageRoot{}, errs.New(errs.KindStateConflict, "database instance staging requires the Agent account")
	}
	return stageRoot{
		path:              statePath,
		postgresToolOwner: fileOwner{70, 70},
		mysqlToolOwner:    fileOwner{65532, 65532},
	}, nil
}

func (root stageRoot) payloadOwner(spec Spec) fileOwner {
	if spec.Engine == Postgres {
		return root.postgresToolOwner
	}
	return root.mysqlToolOwner
}

// Stage pins the owned root, operation lease and payload. The caller must
// retire any database helper before recycling these resources.
type Stage struct {
	root, operation, payload *os.File
	identity                 identity
}

func (stage *Stage) Close() error {
	err := closeFiles(stage.payload, stage.operation, stage.root)
	stage.payload, stage.operation, stage.root = nil, nil, nil
	return err
}

// DuplicateDirectory gives the caller its own descriptor for archive I/O.
// The stage lease must remain open until the caller closes that descriptor.
func (stage *Stage) DuplicateDirectory() (*os.File, uint64, uint64, error) {
	if stage == nil || stage.payload == nil {
		return nil, 0, 0, errs.New(errs.KindStateConflict, "database instance stage directory is unavailable")
	}
	fd, err := unix.FcntlInt(stage.payload.Fd(), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		return nil, 0, 0, errs.Wrap(errs.KindStorageUnavailable, err)
	}
	return os.NewFile(uintptr(fd), payloadDirectory), stage.identity.Device, stage.identity.Inode, nil
}

func closeFiles(files ...*os.File) error {
	var result error
	for _, file := range files {
		if file == nil {
			continue
		}
		if err := file.Close(); err != nil {
			result = errs.WrapJoined(errs.KindStorageUnavailable, result, err)
		}
	}
	return result
}

func openDirectory(dir int, name string) (*os.File, error) {
	policy := uint64(unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS)
	if dir != unix.AT_FDCWD {
		policy = confinedPath
	}
	fd, err := unix.Openat2(dir, name, &unix.OpenHow{
		Flags: unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC, Resolve: policy,
	})
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), name), nil
}

func inspectDirectory(file *os.File) (unix.Stat_t, error) {
	var stat unix.Stat_t
	if err := unix.Fstat(int(file.Fd()), &stat); err != nil {
		return unix.Stat_t{}, errs.Wrap(errs.KindStorageUnavailable, err)
	}
	return stat, nil
}

func inspectPrivateDirectory(file *os.File, owner fileOwner) (identity, error) {
	stat, err := inspectDirectory(file)
	if err != nil {
		return identity{}, err
	}
	if stat.Uid != owner.uid || stat.Gid != owner.gid || stat.Mode&0o7777 != privateMode || stat.Ino == 0 {
		return identity{}, errs.New(
			errs.KindStateConflict,
			"database instance stage directory is not private or changed ownership",
		)
	}
	return identity{Device: uint64(stat.Dev), Inode: stat.Ino}, nil
}

func (root stageRoot) openBase(ctx context.Context, spec Spec, create bool) (*os.File, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	parent, namespace, err := root.openStageParent(spec)
	if err != nil {
		return nil, err
	}
	defer parent.Close()
	if create {
		err := unix.Mkdirat(int(parent.Fd()), namespace, privateMode)
		if err != nil && !errors.Is(err, unix.EEXIST) {
			return nil, err
		}
		if err == nil {
			if err := parent.Sync(); err != nil {
				return nil, err
			}
		}
	}
	base, err := openDirectory(int(parent.Fd()), namespace)
	if errors.Is(err, unix.ENOENT) && !create {
		return nil, errStageAbsent
	}
	if err != nil {
		return nil, err
	}
	if _, err := inspectPrivateDirectory(base, root.owner); err != nil {
		return nil, errs.WrapJoined(errs.KindStorageUnavailable, err, base.Close())
	}
	return base, nil
}

func (root stageRoot) openStageParent(spec Spec) (*os.File, string, error) {
	target := spec.PostgresRestore
	if target == (PostgresRestoreTarget{}) {
		parent, err := root.openOwnedParent(unix.AT_FDCWD, root.path)
		return parent, stageDirectory, err
	}
	parent, err := root.openOwnedParent(unix.AT_FDCWD, target.VolumeRoot)
	if err != nil {
		return nil, "", err
	}
	// Spec.Validate established the exact Backing Environment path. The
	// relative opens also reject symlinks and mount boundaries beneath root.
	for component := range strings.SplitSeq(strings.TrimPrefix(target.VolumeDir, target.VolumeRoot+"/"), "/") {
		next, openErr := root.openOwnedParent(int(parent.Fd()), component)
		_ = parent.Close()
		if openErr != nil {
			return nil, "", openErr
		}
		parent = next
	}
	return parent, postgresRestoreStageDirectory, nil
}

func (root stageRoot) openOwnedParent(fd int, path string) (*os.File, error) {
	directory, err := openDirectory(fd, path)
	if err != nil {
		return nil, err
	}
	stat, err := inspectDirectory(directory)
	if err == nil && (stat.Uid != root.owner.uid || stat.Mode&0o022 != 0) {
		err = errs.New(errs.KindStateConflict, "database instance stage parent is replaceable")
	}
	if err != nil {
		return nil, errors.Join(err, directory.Close())
	}
	return directory, nil
}

func (root stageRoot) open(ctx context.Context, spec Spec, create, lease, absentPayloadAllowed bool) (*Stage, error) {
	base, err := root.openBase(ctx, spec, create)
	if err != nil {
		return nil, err
	}
	operation, err := openDirectory(int(base.Fd()), spec.AttemptID)
	if errors.Is(err, unix.ENOENT) && create {
		if err := root.createStage(ctx, base, spec); err != nil {
			return nil, errs.WrapJoined(errs.KindStorageUnavailable, err, base.Close())
		}
		operation, err = openDirectory(int(base.Fd()), spec.AttemptID)
	}
	if err != nil {
		if errors.Is(err, unix.ENOENT) && !create {
			err = errStageAbsent
		}
		return nil, errors.Join(err, base.Close())
	}
	stage := &Stage{root: base, operation: operation}
	if err := root.openPayload(stage, spec, lease, absentPayloadAllowed); err != nil {
		return nil, errors.Join(err, stage.Close())
	}
	return stage, nil
}

func (root stageRoot) openPayload(stage *Stage, spec Spec, lease, absentAllowed bool) error {
	if _, err := inspectPrivateDirectory(stage.operation, root.owner); err != nil {
		return err
	}
	if lease {
		if err := unix.Flock(int(stage.operation.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
			return errs.New(errs.KindStateConflict, "database instance stage already has a live lease")
		}
	}
	if err := inspectOperationEntries(stage.operation); err != nil {
		return err
	}
	owned, err := readOwnerRecord(stage.operation, spec, root.owner)
	if err != nil {
		return err
	}
	stage.identity = owned
	payload, err := openDirectory(int(stage.operation.Fd()), payloadDirectory)
	if absentAllowed && errors.Is(err, unix.ENOENT) {
		return nil
	}
	if err != nil {
		return errs.Wrap(errs.KindStorageUnavailable, err)
	}
	stage.payload = payload
	actual, err := inspectPrivateDirectory(payload, root.payloadOwner(spec))
	if err != nil {
		return err
	}
	if actual != owned {
		return errs.New(errs.KindStateConflict, "database instance staging payload was replaced")
	}
	return nil
}

func inspectOperationEntries(operation *os.File) error {
	entries, err := operation.ReadDir(3)
	if err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	for _, entry := range entries {
		if entry.Name() != ownershipFile && entry.Name() != payloadDirectory {
			return errs.New(errs.KindStateConflict, "database instance stage has unexpected directory entries")
		}
	}
	return nil
}

func readOwnerRecord(operation *os.File, spec Spec, account fileOwner) (identity, error) {
	fd, err := unix.Openat2(int(operation.Fd()), ownershipFile, &unix.OpenHow{
		Flags: unix.O_RDONLY | unix.O_CLOEXEC | unix.O_NONBLOCK, Resolve: confinedPath,
	})
	if err != nil {
		return identity{}, errs.New(errs.KindStateConflict, "database instance stage ownership receipt is unavailable")
	}
	file := os.NewFile(uintptr(fd), ownershipFile)
	defer file.Close()
	var stat unix.Stat_t
	if err := unix.Fstat(fd, &stat); err != nil || stat.Mode != unix.S_IFREG|ownedFileMode ||
		stat.Uid != account.uid || stat.Gid != account.gid || stat.Nlink != 1 || stat.Size <= 0 || stat.Size > maximumOwnerBytes {
		return identity{}, errs.New(errs.KindStateConflict, "database instance stage ownership receipt is invalid")
	}
	data, err := io.ReadAll(io.LimitReader(file, maximumOwnerBytes+1))
	var record ownerRecord
	if err != nil || int64(len(data)) != stat.Size || json.Unmarshal(data, &record) != nil ||
		record.TaskID != spec.TaskID || record.AttemptID != spec.AttemptID || record.Engine != spec.Engine || record.Inode == 0 {
		return identity{}, errs.New(errs.KindStateConflict, "database instance stage belongs to another operation")
	}
	return identity{Device: record.Device, Inode: record.Inode}, nil
}

func (root stageRoot) createStage(ctx context.Context, base *os.File, spec Spec) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	baseFD := int(base.Fd())
	// Publish the namespace only after its complete owner receipt is durable.
	// Interrupted drafts contain no database data and are never given to Docker.
	draft := ".prepare-" + ids.NewULID()
	if err := unix.Mkdirat(baseFD, draft, privateMode); err != nil {
		return err
	}
	defer unix.Unlinkat(baseFD, draft, unix.AT_REMOVEDIR)
	operation, err := openDirectory(baseFD, draft)
	if err != nil {
		return err
	}
	defer operation.Close()
	operationFD := int(operation.Fd())
	if err := root.createPayloadReceipt(ctx, operation, spec); err != nil {
		_ = unix.Unlinkat(operationFD, ownershipFile, 0)
		_ = unix.Unlinkat(operationFD, payloadDirectory, unix.AT_REMOVEDIR)
		return err
	}
	err = unix.Renameat2(baseFD, draft, baseFD, spec.AttemptID, unix.RENAME_NOREPLACE)
	if err != nil {
		_ = unix.Unlinkat(operationFD, ownershipFile, 0)
		_ = unix.Unlinkat(operationFD, payloadDirectory, unix.AT_REMOVEDIR)
		if errors.Is(err, unix.EEXIST) {
			return nil
		}
		return err
	}
	return base.Sync()
}

func (root stageRoot) createPayloadReceipt(ctx context.Context, operation *os.File, spec Spec) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	fd := int(operation.Fd())
	if err := unix.Mkdirat(fd, payloadDirectory, privateMode); err != nil {
		return err
	}
	payload, err := openDirectory(fd, payloadDirectory)
	if err != nil {
		return err
	}
	defer payload.Close()
	account := root.payloadOwner(spec)
	if err := payload.Chown(int(account.uid), int(account.gid)); err != nil {
		return err
	}
	actual, err := inspectPrivateDirectory(payload, account)
	if err != nil {
		return err
	}
	if err := payload.Sync(); err != nil {
		return err
	}
	receiptFD, err := unix.Openat(
		fd,
		ownershipFile,
		unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_CLOEXEC|unix.O_NOFOLLOW,
		ownedFileMode,
	)
	if err != nil {
		return err
	}
	receipt := os.NewFile(uintptr(receiptFD), ownershipFile)
	err = json.NewEncoder(receipt).
		Encode(ownerRecord{TaskID: spec.TaskID, AttemptID: spec.AttemptID, Engine: spec.Engine,
			Device: actual.Device, Inode: actual.Inode})
	if err != nil {
		return errors.Join(err, receipt.Close())
	}
	if err := errors.Join(receipt.Sync(), receipt.Close()); err != nil {
		return err
	}
	return operation.Sync()
}

func (stage *Stage) removeFiles(ctx context.Context, spec Spec) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if stage.payload != nil {
		if err := removeContents(ctx, stage.payload); err != nil {
			return err
		}
		if err := unix.Unlinkat(int(stage.operation.Fd()), payloadDirectory, unix.AT_REMOVEDIR); err != nil {
			return err
		}
	}
	// Retire the public attempt name before discarding the receipt. A crash
	// after retirement can leave only an empty directory or its owner receipt.
	if err := stage.operation.Sync(); err != nil {
		return err
	}
	rootFD := int(stage.root.Fd())
	retired := ".retired-" + ids.NewULID()
	if err := unix.Renameat2(rootFD, spec.AttemptID, rootFD, retired, unix.RENAME_NOREPLACE); err != nil {
		return err
	}
	if err := stage.root.Sync(); err != nil {
		return err
	}
	if err := unix.Unlinkat(int(stage.operation.Fd()), ownershipFile, 0); err != nil {
		return err
	}
	if err := stage.operation.Sync(); err != nil {
		return err
	}
	if err := unix.Unlinkat(rootFD, retired, unix.AT_REMOVEDIR); err != nil {
		return err
	}
	return stage.root.Sync()
}

// Do not descend into links or mountpoints, including same-device bind mounts.
func removeContents(ctx context.Context, directory *os.File) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		entries, err := directory.ReadDir(128)
		for _, entry := range entries {
			if err := removeEntry(ctx, int(directory.Fd()), entry.Name()); err != nil {
				return err
			}
		}
		if errors.Is(err, io.EOF) {
			return directory.Sync()
		}
		if err != nil {
			return err
		}
	}
}

func removeEntry(ctx context.Context, parent int, name string) error {
	if err := unix.Unlinkat(parent, name, 0); err == nil || errors.Is(err, unix.ENOENT) {
		return nil
	} else if !errors.Is(err, unix.EISDIR) {
		return err
	}
	child, err := openDirectory(parent, name)
	if err != nil {
		return err
	}
	if err := errors.Join(removeContents(ctx, child), child.Close()); err != nil {
		return err
	}
	return unix.Unlinkat(parent, name, unix.AT_REMOVEDIR)
}
