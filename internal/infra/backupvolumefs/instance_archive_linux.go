//go:build linux

package backupvolumefs

import (
	"archive/tar"
	"context"
	"errors"
	"io"
	"os"

	"golang.org/x/sys/unix"

	"github.com/AlanD20/groundplane/internal/common/backupobject"
	"github.com/AlanD20/groundplane/internal/common/backupvolume"
)

// InstanceStage owns a duplicated descriptor for a separately allocated,
// private database archive staging directory. Its owner serializes operations
// and attests the same directory before arranging an engine mount.
type InstanceStage struct {
	fd     int
	device uint64
	inode  uint64
	bounds InstanceArchiveBounds
	limits backupvolume.ArchiveLimits
}

// OpenInstanceStage accepts only a directory descriptor and the device and
// inode already attested by its owner. No absolute or relative host path is
// selected here. The owner prevents access by other operations and handles
// retirement of a partially materialized stage.
func OpenInstanceStage(
	ctx context.Context,
	openedRoot *os.File,
	device, inode uint64,
	bounds InstanceArchiveBounds,
) (*InstanceStage, error) {
	if ctx == nil || openedRoot == nil || inode == 0 {
		return nil, invalidInstanceShape("database instance stage authority is missing")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	limits, err := bounds.archiveLimits()
	if err != nil {
		return nil, err
	}
	fd, err := unix.FcntlInt(openedRoot.Fd(), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		return nil, system("retain database instance stage descriptor", err)
	}
	stage := &InstanceStage{fd: fd, device: device, inode: inode, bounds: bounds, limits: limits}
	if err := stage.check(ctx); err != nil {
		_ = stage.Close()
		return nil, err
	}
	return stage, nil
}

func (stage *InstanceStage) Close() error {
	if stage == nil || stage.inode == 0 || stage.fd < 0 {
		return nil
	}
	err := unix.Close(stage.fd)
	stage.fd = -1
	if err != nil {
		return system("close database instance stage descriptor", err)
	}
	return nil
}

func (stage *InstanceStage) check(ctx context.Context) error {
	if ctx == nil || stage == nil || stage.inode == 0 || stage.fd < 0 {
		return invalidInstanceShape("database instance stage is unavailable")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	var stat unix.Stat_t
	if err := unix.Fstat(stage.fd, &stat); err != nil {
		return system("inspect database instance stage identity", err)
	}
	if stat.Mode&unix.S_IFMT != unix.S_IFDIR || uint64(stat.Dev) != stage.device || stat.Ino != stage.inode {
		return invalidInstanceShape("database instance stage identity changed")
	}
	return nil
}

// Capture seals one engine-prepared, quiescent staging tree. Only one content
// descriptor is open at a time. A second filesystem observation must match
// the first before the caller can publish the result.
func (stage *InstanceStage) Capture(
	ctx context.Context,
	destination io.Writer,
	format backupobject.SourceFormat,
) (InstanceTarEvidence, error) {
	if err := stage.check(ctx); err != nil {
		return InstanceTarEvidence{}, err
	}
	if destination == nil || !format.IsInstance() {
		return InstanceTarEvidence{}, invalidInstanceShape("database instance archive capture input is invalid")
	}
	before, size, beforeReceipt, err := stage.snapshotCapture(ctx, format)
	if err != nil {
		return InstanceTarEvidence{}, err
	}
	if err := VerifyInstanceArchiveShape(ctx, format, before.Entries); err != nil {
		return InstanceTarEvidence{}, err
	}
	evidence, err := stage.limits.Write(ctx, destination, before.Entries,
		func(index int, _ backupvolume.Entry) (io.ReadCloser, error) {
			return &stableFile{ctx: ctx, rootFD: stage.fd, observed: before.observed[index]}, nil
		}, instanceManifestEncoder(format))
	if err != nil {
		return InstanceTarEvidence{}, err
	}
	after, _, afterReceipt, err := stage.snapshotCapture(ctx, format)
	if err != nil {
		return InstanceTarEvidence{}, err
	}
	if !sameTree(before, after) || !sameStageReceipt(beforeReceipt, afterReceipt) {
		return InstanceTarEvidence{}, invalidInstanceShape("database instance stage changed during archive capture")
	}
	if err := stage.check(ctx); err != nil {
		return InstanceTarEvidence{}, err
	}
	return InstanceTarEvidence{Archive: evidence, TreeSizeBytes: size}, nil
}

type stageReceiptRule struct {
	name         string
	maximumBytes int64
}

func (stage *InstanceStage) snapshotCapture(
	ctx context.Context,
	format backupobject.SourceFormat,
) (Tree, uint64, *observedEntry, error) {
	var rule stageReceiptRule
	switch format {
	case backupobject.SourceFormatPostgresInstance:
		rule = stageReceiptRule{name: postgresStageReceipt, maximumBytes: 256}
	case backupobject.SourceFormatMySQLInstance:
		rule = stageReceiptRule{name: mysqlStageReceipt, maximumBytes: 512}
	}
	budget := snapshotBudget{
		maxEntries: stage.limits.MaxEntries, maxTreeBytes: stage.bounds.MaxTreeBytes, receiptRule: rule,
	}
	tree, err := budget.snapshotTree(ctx, stage.fd, stage.device, stage.limits)
	return tree, budget.treeBytes, budget.receipt, err
}

func (budget *snapshotBudget) observeStageReceipt(
	ctx context.Context,
	fd int,
	name string,
	stat unix.Stat_t,
) error {
	if budget.receipt != nil || stat.Mode&unix.S_IFMT != unix.S_IFREG || stat.Mode&0o7777 != 0o600 ||
		stat.Size < 1 || stat.Size > budget.receiptRule.maximumBytes {
		return invalidInstanceShape("database instance stage writer receipt is invalid")
	}
	receipt, err := budget.observeRegular(ctx, fd, name, stat)
	if err != nil {
		return err
	}
	budget.receipt = &receipt
	return nil
}

func sameStageReceipt(left, right *observedEntry) bool {
	if left == nil || right == nil {
		return left == right
	}
	return left.stamp == right.stamp && left.entry.ContentSHA256 == right.entry.ContentSHA256
}

// Materialize checks the full immutable source before writing a fresh stage.
// On error the stage may contain partial data and must be retired by its owner.
// It must stay private until the separate engine and catalog checks complete.
func (stage *InstanceStage) Materialize(
	ctx context.Context,
	source io.ReaderAt,
	format backupobject.SourceFormat,
	expected InstanceTarEvidence,
) error {
	if err := stage.check(ctx); err != nil {
		return err
	}
	proved, err := InspectInstanceArchive(ctx, source, format, stage.bounds, expected)
	if err != nil {
		return err
	}
	if err := stage.requireEmpty(); err != nil {
		return err
	}
	reader := tar.NewReader(io.NewSectionReader(source, 0, int64(expected.Archive.Source.SizeBytes)))
	var buffer [32 * 1024]byte
	for index, entry := range proved.Entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		header, err := reader.Next()
		if err != nil || !matchesArchiveHeader(header, entry) {
			return invalidInstanceShape("database instance archive member changed before materialization")
		}
		if index != 0 {
			if err := stage.construct(ctx, entry, reader, buffer[:]); err != nil {
				return err
			}
		}
	}
	if _, err := reader.Next(); err != io.EOF {
		return invalidInstanceShape("database instance archive changed during materialization")
	}
	// Paths are byte sorted with each parent preceding its descendants.
	// Applying ownership and modes in reverse order leaves the root last.
	for index := len(proved.Entries) - 1; index >= 0; index-- {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := finalizeEntry(stage.fd, stage.device, proved.Entries[index]); err != nil {
			return err
		}
	}
	current, size, err := snapshotArchiveTreeAt(ctx, stage.fd, stage.device, stage.limits, stage.bounds.MaxTreeBytes)
	if err != nil {
		return err
	}
	if current.FullTreeSHA256 != expected.Archive.Archive.FullTreeSHA256 || size != expected.TreeSizeBytes {
		return invalidInstanceShape("materialized database instance stage differs from the accepted archive")
	}
	return stage.check(ctx)
}

func (stage *InstanceStage) requireEmpty() error {
	fd, err := openDirectory(stage.fd, ".")
	if err != nil {
		return system("open database instance materialization stage", err)
	}
	directory := os.NewFile(uintptr(fd), "database-instance-stage")
	names, readErr := directory.Readdirnames(1)
	closeErr := directory.Close()
	if readErr != nil && !errors.Is(readErr, io.EOF) {
		return system("inspect database instance materialization stage", readErr)
	}
	if closeErr != nil {
		return system("close database instance materialization directory stream", closeErr)
	}
	if len(names) != 0 {
		return invalidInstanceShape("database instance materialization requires an empty stage")
	}
	return nil
}

func (stage *InstanceStage) construct(
	ctx context.Context,
	entry backupvolume.Entry,
	content io.Reader,
	buffer []byte,
) error {
	parent, leaf := parentAndName(string(entry.Path))
	fd, err := openDirectory(stage.fd, parent)
	if err != nil {
		return system("open database instance materialization parent", err)
	}
	defer unix.Close(fd)
	if entry.Kind == backupvolume.EntryDirectory {
		err = constructDirectoryOwned(fd, leaf, false, uint32(os.Geteuid()))
	} else {
		err = constructFileWithBuffer(ctx, fd, leaf, entry, content, false, stage.device, buffer)
	}
	if err != nil {
		return err
	}
	if err := unix.Fsync(fd); err != nil {
		return system("sync database instance materialization parent", err)
	}
	return nil
}
