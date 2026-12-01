package buildsource

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/pkg/errs"
)

type archiveMember struct {
	header tar.Header
	body   string
}

func TestExtractArchiveStagesGitTreeWithReadAndExecutePermissions(t *testing.T) {
	workspace := privateTestDirectory(t)
	t.Cleanup(func() { _ = os.Chmod(filepath.Join(workspace, "tools"), 0o700) })
	archive := makeTar(t,
		archiveMember{header: tar.Header{
			Name: "pax_global_header", Typeflag: tar.TypeXGlobalHeader,
			PAXRecords: map[string]string{"comment": "123456789abcdef0123456789abcdef012345678"},
		}},
		archiveMember{header: directory("org-app-1234567/")},
		archiveMember{header: directory("org-app-1234567/tools/")},
		archiveMember{header: tar.Header{Name: "org-app-1234567/tools/prepare", Mode: 0o6777}, body: "prepare"},
		archiveMember{header: tar.Header{Name: "org-app-1234567/.gitignore", Mode: 0o664}, body: "out"},
	)
	// Git tar archives may pad their final tape record with extra zero blocks.
	archive = append(archive, make([]byte, 2*tarBlockSize)...)
	if err := ExtractArchive(t.Context(), bytes.NewReader(zipTar(t, archive)), workspace); err != nil {
		t.Fatal(err)
	}
	for _, expected := range []struct {
		name, contents string
		mode           os.FileMode
	}{
		{"tools", "", 0o555 | os.ModeDir},
		{"tools/prepare", "prepare", 0o555},
		{".gitignore", "out", 0o444},
	} {
		filename := filepath.Join(workspace, expected.name)
		entry, err := os.Lstat(filename)
		if err != nil {
			t.Fatal(err)
		}
		if entry.Mode() != expected.mode {
			t.Fatalf("%q mode = %s, want %s", expected.name, entry.Mode(), expected.mode)
		}
		if !entry.IsDir() {
			value, err := os.ReadFile(filename)
			if err != nil || string(value) != expected.contents {
				t.Fatalf("%q contents = %q, err = %v", expected.name, value, err)
			}
		}
	}
}

func TestExtractArchiveRejectsUnownedPathsAndSpecialFiles(t *testing.T) {
	for _, scenario := range []struct {
		name    string
		members []archiveMember
	}{
		{"parent traversal", []archiveMember{{header: tar.Header{Name: "repo/../escape"}, body: "escape"}}},
		{"absolute path", []archiveMember{{header: tar.Header{Name: "/escape"}, body: "escape"}}},
		{"other wrapper", []archiveMember{{header: tar.Header{Name: "other/path"}, body: "escape"}}},
		{"UNC path", []archiveMember{{header: tar.Header{Name: `repo/\\outside`}, body: "escape"}}},
		{"duplicate", []archiveMember{{header: directory("repo/tools/")}, {header: directory("repo/tools/")}}},
		{"missing parent", []archiveMember{{header: tar.Header{Name: "repo/tools/prepare"}, body: "file"}}},
		{"Git metadata", []archiveMember{{header: directory("repo/.GiT/")}}},
		{"symlink", []archiveMember{{header: tar.Header{Name: "repo/link", Typeflag: tar.TypeSymlink, Linkname: "../escape"}}}},
		{"hardlink", []archiveMember{{header: tar.Header{Name: "repo/link", Typeflag: tar.TypeLink, Linkname: "repo/file"}}}},
		{"FIFO", []archiveMember{{header: tar.Header{Name: "repo/pipe", Typeflag: tar.TypeFifo}}}},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			parent := privateTestDirectory(t)
			workspace := filepath.Join(parent, "workspace")
			if err := os.Mkdir(workspace, 0o700); err != nil {
				t.Fatal(err)
			}
			members := append([]archiveMember{{header: directory("repo/")}}, scenario.members...)
			err := ExtractArchive(t.Context(), bytes.NewReader(zipTar(t, makeTar(t, members...))), workspace)
			requireInvalidArchive(t, err)
			if _, err := os.Lstat(filepath.Join(parent, "escape")); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("archive wrote outside the workspace: %v", err)
			}
		})
	}
}

func TestExtractArchiveRejectsTruncationPaddingAndLimitOverrun(t *testing.T) {
	archive := makeTar(t,
		archiveMember{header: directory("repo/")},
		archiveMember{header: tar.Header{Name: "repo/Dockerfile", Mode: 0o644}, body: "FROM scratch\n"},
	)
	source := zipTar(t, archive)
	corrupt := bytes.Clone(source)
	corrupt[len(corrupt)-8] ^= 0xff // The gzip CRC covers the fully expanded tar.
	const memberLimit = 5
	for _, scenario := range []struct {
		name   string
		source []byte
		limits archiveLimits
	}{
		{"bad gzip checksum", corrupt, archiveLimits{expanded: int64(len(archive)), members: memberLimit}},
		{"missing two tar zero blocks", zipTar(t, archive[:len(archive)-2*tarBlockSize]),
			archiveLimits{expanded: int64(len(archive)), members: memberLimit}},
		{"nonzero padding after end", zipTar(t, append(bytes.Clone(archive), bytes.Repeat([]byte{1}, tarBlockSize)...)),
			archiveLimits{expanded: int64(len(archive) + tarBlockSize), members: memberLimit}},
		{"additional gzip member", append(bytes.Clone(source), source...),
			archiveLimits{expanded: int64(len(archive)), members: memberLimit}},
		{"too many members", source, archiveLimits{expanded: int64(len(archive)), members: 1}},
		{"too many expanded bytes", source, archiveLimits{expanded: int64(len(archive) - 1), members: memberLimit}},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			err := extractArchive(
				t.Context(),
				bytes.NewReader(scenario.source),
				privateTestDirectory(t),
				scenario.limits,
			)
			requireInvalidArchive(t, err)
		})
	}
	if err := extractArchive(t.Context(), bytes.NewReader(source), privateTestDirectory(t), archiveLimits{
		expanded: int64(len(archive)), members: 2,
	}); err != nil {
		t.Fatalf("archive exactly at both limits failed: %v", err)
	}
}

func TestExtractArchiveRequiresPrivateEmptyWorkspaceAndStopsOnCancellation(t *testing.T) {
	archive := makeTar(t,
		archiveMember{header: directory("repo/")},
		archiveMember{header: tar.Header{Name: "repo/data"}, body: strings.Repeat("a", 64<<10)},
	)
	source := zipTar(t, archive)
	workspace := privateTestDirectory(t)
	occupied := filepath.Join(workspace, "existing")
	if err := os.WriteFile(occupied, []byte("preserve"), 0o600); err != nil {
		t.Fatal(err)
	}
	requireInvalidArchive(t, ExtractArchive(t.Context(), bytes.NewReader(source), workspace))
	contents, err := os.ReadFile(occupied)
	if err != nil || string(contents) != "preserve" {
		t.Fatalf("archive modified an occupied workspace: %q, %v", contents, err)
	}
	public := privateTestDirectory(t)
	if err := os.Chmod(public, 0o755); err != nil {
		t.Fatal(err)
	}
	requireInvalidArchive(t, ExtractArchive(t.Context(), bytes.NewReader(source), public))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	input := &cancelingSource{source: bytes.NewReader(source), remaining: len(source) / 2, cancel: cancel}
	if err := ExtractArchive(ctx, input, privateTestDirectory(t)); !errors.Is(err, context.Canceled) {
		t.Fatalf("mid-stream cancellation returned %v", err)
	}
}

type cancelingSource struct {
	source    io.Reader
	remaining int
	cancel    context.CancelFunc
}

func (input *cancelingSource) Read(buffer []byte) (int, error) {
	if input.remaining == 0 {
		input.cancel()
		return 0, context.Canceled
	}
	count, err := input.source.Read(buffer[:min(len(buffer), input.remaining)])
	input.remaining -= count
	return count, err
}

func privateTestDirectory(t *testing.T) string {
	t.Helper()
	directory := t.TempDir()
	if err := os.Chmod(directory, 0o700); err != nil {
		t.Fatal(err)
	}
	return directory
}

func directory(name string) tar.Header {
	return tar.Header{Name: name, Typeflag: tar.TypeDir, Mode: 0o755}
}

func makeTar(t *testing.T, members ...archiveMember) []byte {
	t.Helper()
	var buffer bytes.Buffer
	writer := tar.NewWriter(&buffer)
	for _, member := range members {
		member.header.Size = int64(len(member.body))
		if err := writer.WriteHeader(&member.header); err != nil {
			t.Fatal(err)
		}
		if member.body != "" {
			if _, err := io.WriteString(writer, member.body); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	return buffer.Bytes()
}

func zipTar(t *testing.T, archive []byte) []byte {
	t.Helper()
	var buffer bytes.Buffer
	writer := gzip.NewWriter(&buffer)
	if _, err := writer.Write(archive); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	return buffer.Bytes()
}

func requireInvalidArchive(t *testing.T, err error) {
	t.Helper()
	if kind, _ := errs.KindOf(err); kind != errs.KindValidationFailed {
		t.Fatalf("archive validation returned %v", err)
	}
}
