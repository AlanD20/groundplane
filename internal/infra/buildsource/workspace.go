package buildsource

import (
	"context"
	"io"
	"os"

	"github.com/AlanD20/groundplane/pkg/errs"
)

func openWorkspace(workspace string) (*os.Root, error) {
	info, err := os.Lstat(workspace)
	if err != nil || !info.IsDir() || info.Mode().Perm()&0o077 != 0 {
		return nil, invalidArchive("source workspace must be an existing private directory")
	}
	root, err := os.OpenRoot(workspace)
	if err != nil {
		return nil, workspaceFailure()
	}
	directory, err := root.Open(".")
	if err != nil {
		_ = root.Close()
		return nil, workspaceFailure()
	}
	defer directory.Close()
	current, err := directory.Stat()
	if err != nil || !os.SameFile(info, current) || current.Mode().Perm()&0o077 != 0 {
		_ = root.Close()
		return nil, invalidArchive("source workspace changed before extraction")
	}
	entries, err := directory.ReadDir(1)
	if len(entries) != 0 || err != io.EOF {
		_ = root.Close()
		return nil, invalidArchive("source workspace must be empty")
	}
	return root, nil
}

type contextReader struct {
	ctx    context.Context
	source io.Reader
}

func (reader contextReader) Read(buffer []byte) (int, error) {
	if err := reader.ctx.Err(); err != nil {
		return 0, err
	}
	return reader.source.Read(buffer)
}

// trackedReader distinguishes the full tar end marker from archive/tar's
// permissive EOF for a stream without the end marker.
type trackedReader struct {
	source      io.Reader
	offset      int64
	lastNonzero int64
}

func (reader *trackedReader) Read(buffer []byte) (int, error) {
	count, err := reader.source.Read(buffer)
	for index := count - 1; index >= 0; index-- {
		if buffer[index] != 0 {
			reader.lastNonzero = reader.offset + int64(index) + 1
			break
		}
	}
	reader.offset += int64(count)
	return count, err
}

func readFailure(ctx context.Context, message string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return invalidArchive(message)
}

func invalidArchive(message string) error {
	return errs.New(errs.KindValidationFailed, message)
}

func workspaceFailure() error {
	return errs.New(errs.KindInternal, "source archive workspace could not be staged")
}
