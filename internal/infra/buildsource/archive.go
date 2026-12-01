// Package buildsource stages untrusted repository archives for managed builds.
package buildsource

import (
	"archive/tar"
	"bufio"
	"compress/gzip"
	"context"
	"io"
	"io/fs"
	"os"
	"path"
	"strings"
)

const (
	maxExpandedArchiveBytes int64 = 256 << 20
	maxArchiveMembers             = 25_000
	tarBlockSize                  = 512
)

type archiveLimits struct {
	expanded int64
	members  int
}

// ExtractArchive stages a single gzip tar repository archive, stripping its
// top-level directory. The caller must exclusively own the already created,
// empty private workspace and discard it if staging fails.
func ExtractArchive(ctx context.Context, input io.Reader, workspace string) error {
	return extractArchive(ctx, input, workspace, archiveLimits{
		expanded: maxExpandedArchiveBytes, members: maxArchiveMembers,
	})
}

func extractArchive(ctx context.Context, input io.Reader, workspace string, limits archiveLimits) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if input == nil || workspace == "" {
		return invalidArchive("source archive and private workspace are required")
	}
	root, err := openWorkspace(workspace)
	if err != nil {
		return err
	}
	defer root.Close()
	buffered := bufio.NewReader(contextReader{ctx: ctx, source: input})
	compressed, err := gzip.NewReader(buffered)
	if err != nil {
		return readFailure(ctx, "source archive has invalid gzip data")
	}
	defer compressed.Close()
	compressed.Multistream(false)
	stream := &trackedReader{source: &io.LimitedReader{
		R: contextReader{ctx: ctx, source: compressed}, N: limits.expanded + 1,
	}}
	archive := sourceArchive{
		root: root, stream: stream, reader: tar.NewReader(stream), limits: limits,
		members: make(map[string]bool),
	}
	if err := archive.read(ctx); err != nil {
		return err
	}
	if _, err := buffered.Peek(1); err != io.EOF {
		return readFailure(ctx, "source archive has trailing compressed content")
	}
	for index := len(archive.directories) - 1; index >= 0; index-- {
		if err := ctx.Err(); err != nil {
			return err
		}
		directory := archive.directories[index]
		if err := root.Chmod(directory.name, directory.mode); err != nil {
			return workspaceFailure()
		}
	}
	return ctx.Err()
}

type directoryPermission struct {
	name string
	mode fs.FileMode
}

type sourceArchive struct {
	root        *os.Root
	stream      *trackedReader
	reader      *tar.Reader
	limits      archiveLimits
	top         string
	members     map[string]bool
	directories []directoryPermission
}

func (archive *sourceArchive) read(ctx context.Context) error {
	var padding int64
	for entry := 0; ; entry++ {
		before := archive.stream.offset
		header, err := archive.reader.Next()
		if archive.stream.offset > archive.limits.expanded {
			return invalidArchive("source archive exceeds its expanded size limit")
		}
		if err == io.EOF {
			return archive.finish(ctx, before, padding)
		}
		if err != nil {
			return readFailure(ctx, "source archive has invalid tar data")
		}
		if entry >= archive.limits.members {
			return invalidArchive("source archive exceeds its member limit")
		}
		if header.Typeflag == tar.TypeXGlobalHeader {
			if entry != 0 || !gitArchiveMetadata(header) {
				return invalidArchive("source archive has unrecognized global metadata")
			}
			continue
		}
		if err := archive.stage(ctx, header); err != nil {
			return err
		}
		padding = (-header.Size) & (tarBlockSize - 1)
	}
}

func (archive *sourceArchive) stage(ctx context.Context, header *tar.Header) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	directory := header.Typeflag == tar.TypeDir
	if (!directory && header.Typeflag != tar.TypeReg) || header.Linkname != "" ||
		header.Size < 0 || (directory && header.Size != 0) {
		return invalidArchive("source archive contains an unsupported member")
	}
	for key := range header.PAXRecords {
		if strings.HasPrefix(key, "GNU.sparse.") {
			return invalidArchive("source archive contains a sparse member")
		}
	}
	name := header.Name
	if directory {
		name = strings.TrimSuffix(name, "/")
	}
	if !validArchivePath(name) {
		return invalidArchive("source archive contains an unsafe path")
	}
	if archive.top == "" {
		if !directory || strings.Contains(name, "/") {
			return invalidArchive("source archive must begin with one top-level directory")
		}
		archive.top = name
		return nil
	}
	top, name, nested := strings.Cut(name, "/")
	if !nested || top != archive.top {
		return invalidArchive("source archive contains multiple top-level entries")
	}
	if _, duplicate := archive.members[name]; duplicate {
		return invalidArchive("source archive contains a duplicate path")
	}
	if parent := path.Dir(name); parent != "." && !archive.members[parent] {
		return invalidArchive("source archive member has no preceding directory")
	}
	mode := fs.FileMode(header.Mode) & 0o555
	if directory {
		if err := archive.root.Mkdir(name, 0o700); err != nil {
			return workspaceFailure()
		}
		archive.directories = append(archive.directories, directoryPermission{name: name, mode: mode})
	} else {
		if header.Size > archive.limits.expanded-archive.stream.offset {
			return invalidArchive("source archive exceeds its expanded size limit")
		}
		if err := archive.writeFile(ctx, name, header.Size, mode); err != nil {
			return err
		}
	}
	archive.members[name] = directory
	return nil
}

func (archive *sourceArchive) writeFile(ctx context.Context, name string, size int64, mode fs.FileMode) error {
	file, err := archive.root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return workspaceFailure()
	}
	count, copyErr := io.Copy(file, archive.reader)
	if copyErr != nil || count != size {
		_ = file.Close()
		return readFailure(ctx, "source archive member could not be copied completely")
	}
	modeErr := file.Chmod(mode)
	closeErr := file.Close()
	if modeErr != nil || closeErr != nil {
		return workspaceFailure()
	}
	return nil
}

func (archive *sourceArchive) finish(ctx context.Context, before, padding int64) error {
	const terminatorSize = 2 * tarBlockSize
	end := archive.stream.offset
	if archive.top == "" || end-before != padding+terminatorSize || archive.stream.lastNonzero > end-terminatorSize {
		return readFailure(ctx, "source archive has no valid tar terminator")
	}
	// Consume the gzip footer to verify its checksum, allowing only zero tar
	// record padding. Every expanded byte counts against the same budget.
	_, err := io.Copy(io.Discard, archive.stream)
	if archive.stream.offset > archive.limits.expanded {
		return invalidArchive("source archive exceeds its expanded size limit")
	}
	if err != nil || archive.stream.lastNonzero > end || archive.stream.offset%tarBlockSize != 0 {
		return readFailure(ctx, "source archive has invalid padding or gzip checksum")
	}
	return nil
}

func validArchivePath(name string) bool {
	if len(name) > 1024 || name == "." || !fs.ValidPath(name) || strings.ContainsAny(name, "\\\x00") {
		return false
	}
	if len(name) >= 2 && name[1] == ':' && ((name[0] >= 'a' && name[0] <= 'z') || (name[0] >= 'A' && name[0] <= 'Z')) {
		return false
	}
	for part := range strings.SplitSeq(name, "/") {
		if len(part) > 255 || strings.EqualFold(part, ".git") {
			return false
		}
	}
	return true
}

func gitArchiveMetadata(header *tar.Header) bool {
	if header.Name != "pax_global_header" || len(header.PAXRecords) != 1 {
		return false
	}
	comment := header.PAXRecords["comment"]
	if len(comment) != 40 {
		return false
	}
	for character := range len(comment) {
		value := comment[character]
		if (value < '0' || value > '9') && (value < 'a' || value > 'f') {
			return false
		}
	}
	return true
}
