//go:build linux

package mysqlrestorecandidate

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"os"
	"path"
	"slices"
	"strings"

	"github.com/moby/moby/client"
	"golang.org/x/sys/unix"
)

const maximumTransferDepth = 40

type storageMember struct {
	kind           byte
	uid, gid, mode uint32
	size           uint64
	digest         [sha256.Size]byte
}

type storageTree struct {
	entries map[string]storageMember
	bytes   uint64
	digest  [sha256.Size]byte
}

// Docker can read the original stopped container's owned volume without
// granting the Agent access to the Docker daemon's entire private data root.
func (executor *Executor) readSourceTree(
	ctx context.Context,
	intent StorageTransferIntent,
	destination int,
) (storageTree, error) {
	copy, err := executor.docker.CopyFromContainer(ctx, intent.Source.Intent.Launch.ContainerID,
		client.CopyFromContainerOptions{SourcePath: dataPath})
	if err != nil || copy.Content == nil {
		return storageTree{}, stateError(ctx, "cannot read stopped MySQL candidate data volume")
	}
	if copy.Stat.Name != path.Base(dataPath) || !copy.Stat.Mode.IsDir() || copy.Stat.LinkTarget != "" {
		_ = copy.Content.Close()
		return storageTree{}, stateError(ctx, "MySQL candidate data archive root is invalid")
	}
	tree, readErr := readStorageArchive(ctx, copy.Content, destination, intent)
	closeErr := copy.Content.Close()
	if readErr != nil {
		return storageTree{}, readErr
	}
	if closeErr != nil {
		return storageTree{}, transferSystemError(closeErr)
	}
	return tree, nil
}

func readStorageArchive(
	ctx context.Context,
	input io.Reader,
	destination int,
	intent StorageTransferIntent,
) (storageTree, error) {
	tree := storageTree{entries: make(map[string]storageMember)}
	stream := &transferReader{ctx: ctx, input: input}
	archive := tar.NewReader(stream)
	buffer := make([]byte, 64*1024)
	for {
		if err := ctx.Err(); err != nil {
			return storageTree{}, err
		}
		header, err := archive.Next()
		if errors.Is(err, io.EOF) {
			// archive/tar also accepts a stream ending on a member boundary.
			// Docker writes both terminating blocks, so require that footer.
			if stream.exhausted {
				return storageTree{}, stateError(ctx, "MySQL candidate data archive ended before its footer")
			}
			break
		}
		if err != nil || uint64(len(tree.entries)) >= intent.Target.MaxEntries {
			return storageTree{}, stateError(ctx, "MySQL candidate data archive is invalid or exceeds its entry limit")
		}
		name, member, valid := storageArchiveMember(header, tree, intent)
		if !valid {
			return storageTree{}, stateError(ctx, "MySQL candidate data archive contains an invalid entry")
		}
		switch member.kind {
		case tar.TypeDir:
			if destination >= 0 && name != "." {
				if err := createStorageDirectory(destination, name); err != nil {
					return storageTree{}, err
				}
			}
		case tar.TypeReg:
			tree.bytes += member.size
			digest, err := readStorageMember(ctx, destination, name, member, archive, buffer)
			if err != nil {
				return storageTree{}, err
			}
			member.digest = digest
		}
		tree.entries[name] = member
	}
	if _, ok := tree.entries["auto.cnf"]; !ok || len(tree.entries) < 2 {
		return storageTree{}, stateError(ctx, "MySQL candidate data archive lacks the server identity file")
	}
	remaining, err := io.ReadAll(io.LimitReader(stream, 64*1024))
	if err != nil || len(remaining) == 64*1024 || len(bytes.Trim(remaining, "\x00")) != 0 {
		return storageTree{}, stateError(ctx, "MySQL candidate data archive has trailing content")
	}
	if destination >= 0 {
		if err := finishStorageDirectories(ctx, destination, tree); err != nil {
			return storageTree{}, err
		}
	}
	tree.digest = hashStorageTree(tree)
	return tree, nil
}

func storageArchiveMember(
	header *tar.Header,
	tree storageTree,
	intent StorageTransferIntent,
) (string, storageMember, bool) {
	if header == nil || header.Linkname != "" || header.Uid < 0 || uint64(header.Uid) > math.MaxUint32 ||
		header.Gid < 0 || uint64(header.Gid) > math.MaxUint32 || header.Mode < 0 || header.Mode > 0o777 || header.Size < 0 ||
		uint64(header.Size) > intent.Target.MaxBytes-tree.bytes {
		return "", storageMember{}, false
	}
	for key := range header.PAXRecords {
		switch key {
		case "path", "size", "uid", "gid", "uname", "gname", "atime", "mtime", "ctime":
		default:
			return "", storageMember{}, false
		}
	}
	member := storageMember{kind: header.Typeflag, uid: uint32(header.Uid), gid: uint32(header.Gid),
		mode: uint32(header.Mode), size: uint64(header.Size)}
	if (member.kind != tar.TypeDir && member.kind != tar.TypeReg) || (member.kind == tar.TypeDir && member.size != 0) {
		return "", storageMember{}, false
	}
	name := strings.TrimSuffix(header.Name, "/")
	if name == path.Base(dataPath) {
		source := intent.Source.Intent.Storage
		return ".", member, len(tree.entries) == 0 && member.kind == tar.TypeDir && uint64(member.uid) == source.UID &&
			uint64(member.gid) == source.GID && uint64(member.mode) == source.Mode
	}
	name, hasRoot := strings.CutPrefix(name, path.Base(dataPath)+"/")
	if !hasRoot || !validStoragePath(name) || tree.entries[path.Dir(name)].kind != tar.TypeDir {
		return "", storageMember{}, false
	}
	if name == "auto.cnf" && (member.kind != tar.TypeReg || member.size == 0 || member.size > 512) {
		return "", storageMember{}, false
	}
	_, duplicate := tree.entries[name]
	return name, member, !duplicate
}

func validStoragePath(name string) bool {
	if name == "" || len(name) > 1024 || name == "." || name == ".." || strings.HasPrefix(name, "../") ||
		strings.HasPrefix(name, "/") || path.Clean(name) != name || strings.ContainsAny(name, "\x00\r\n") ||
		strings.Count(name, "/") >= maximumTransferDepth {
		return false
	}
	for part := range strings.SplitSeq(name, "/") {
		if len(part) > 255 {
			return false
		}
	}
	return true
}

func createStorageDirectory(root int, name string) error {
	fd, err := openStorageDirectory(root, path.Dir(name))
	if err != nil {
		return transferSystemError(err)
	}
	defer unix.Close(fd)
	return transferSystemError(unix.Mkdirat(fd, path.Base(name), 0o700))
}

func readStorageMember(ctx context.Context, root int, name string, member storageMember, archive io.Reader,
	buffer []byte,
) ([sha256.Size]byte, error) {
	hash := sha256.New()
	if root < 0 {
		value, err := io.CopyBuffer(hash, archive, buffer)
		if err != nil || uint64(value) != member.size {
			return [sha256.Size]byte{}, stateError(ctx, "MySQL candidate data archive contains a truncated file")
		}
		return [sha256.Size]byte(hash.Sum(nil)), nil
	}
	fd, err := openStorageEntry(root, name, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL, 0o600)
	if err != nil {
		return [sha256.Size]byte{}, transferSystemError(err)
	}
	file := os.NewFile(uintptr(fd), "MySQL candidate data")
	defer file.Close()
	value, err := io.CopyBuffer(io.MultiWriter(file, hash), archive, buffer)
	if err != nil {
		return [sha256.Size]byte{}, transferSystemError(err)
	}
	if uint64(value) != member.size {
		return [sha256.Size]byte{}, stateError(ctx, "MySQL candidate data archive contains a truncated file")
	}
	if err := finishStorageMember(fd, member); err != nil {
		return [sha256.Size]byte{}, err
	}
	return [sha256.Size]byte(hash.Sum(nil)), nil
}

func finishStorageDirectories(ctx context.Context, root int, tree storageTree) error {
	names := make([]string, 0)
	for name, member := range tree.entries {
		if member.kind == tar.TypeDir && name != "." {
			names = append(names, name)
		}
	}
	slices.SortFunc(names, func(a, b string) int { return strings.Count(b, "/") - strings.Count(a, "/") })
	for _, name := range append(names, ".") {
		if err := ctx.Err(); err != nil {
			return err
		}
		fd, err := openStorageDirectory(root, name)
		if err != nil {
			return transferSystemError(err)
		}
		err = finishStorageMember(fd, tree.entries[name])
		_ = unix.Close(fd)
		if err != nil {
			return err
		}
	}
	return nil
}

func finishStorageMember(fd int, member storageMember) error {
	if err := unix.Fchown(fd, int(member.uid), int(member.gid)); err != nil {
		return transferSystemError(err)
	}
	if err := unix.Fchmod(fd, member.mode); err != nil {
		return transferSystemError(err)
	}
	return transferSystemError(unix.Fsync(fd))
}

func hashStorageTree(tree storageTree) [sha256.Size]byte {
	hash := sha256.New()
	names := make([]string, 0, len(tree.entries))
	for name := range tree.entries {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		member := tree.entries[name]
		record := binary.BigEndian.AppendUint32(nil, uint32(len(name)))
		record = append(record, name...)
		record = append(record, member.kind)
		record = binary.BigEndian.AppendUint32(record, member.uid)
		record = binary.BigEndian.AppendUint32(record, member.gid)
		record = binary.BigEndian.AppendUint32(record, member.mode)
		record = binary.BigEndian.AppendUint64(record, member.size)
		record = append(record, member.digest[:]...)
		_, _ = hash.Write(record)
	}
	return [sha256.Size]byte(hash.Sum(nil))
}

type transferReader struct {
	ctx       context.Context
	input     io.Reader
	exhausted bool
}

func (reader *transferReader) Read(buffer []byte) (int, error) {
	if err := reader.ctx.Err(); err != nil {
		return 0, err
	}
	n, err := reader.input.Read(buffer)
	if n == 0 && errors.Is(err, io.EOF) {
		reader.exhausted = true
	}
	return n, err
}

func directoryReadError(err error) error {
	if errors.Is(err, io.EOF) {
		return nil
	}
	return transferSystemError(err)
}
