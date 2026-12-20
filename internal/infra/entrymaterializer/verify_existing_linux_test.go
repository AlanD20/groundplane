//go:build linux

package entrymaterializer

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/entrymaterialization"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestVerifyExistingGeneratedEnvironmentConfinesTheApprovedFile(t *testing.T) {
	root := t.TempDir()
	scope := environmentpath.Scope{ProjectKind: environmentpath.ProjectKindBacking, ProjectID: ids.New(ids.KindProject),
		EnvironmentID: ids.New(ids.KindEnvironment)}
	directory, err := environmentpath.Derive(root, scope)
	if err != nil {
		t.Fatal(err)
	}
	destination, err := entrymaterialization.GeneratedEnvDestination(scope.EnvironmentID, "")
	if err != nil {
		t.Fatal(err)
	}
	filename := filepath.Join(directory, destination)
	if err := os.MkdirAll(filepath.Dir(filename), 0o700); err != nil {
		t.Fatal(err)
	}
	expected := []byte("TEST_KEY=approved-value\n")
	if err := os.WriteFile(filename, expected, 0o600); err != nil {
		t.Fatal(err)
	}
	digest := entrymaterialization.DigestBytes(expected)
	verify := func(root, dir string, digest entrymaterialization.Digest) error {
		return verifyExistingGeneratedEnvironment(t.Context(), root, dir, uint64(len(expected)), digest,
			uint32(os.Geteuid()), uint32(os.Getegid()))
	}
	if err := verify(root, directory, digest); err != nil {
		t.Fatalf("approved existing file failed verification: %v", err)
	}
	changed := digest
	changed[0] ^= 0xff
	if err := verify(root, directory, changed); !errors.Is(err, errs.New(errs.KindStateConflict, "")) {
		t.Fatalf("changed expected bytes were accepted: %v", err)
	}
	if err := os.Rename(directory, directory+"-moved"); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(directory+"-moved", directory); err != nil {
		t.Fatal(err)
	}
	if err := verify(root, directory, digest); err == nil {
		t.Fatal("a symlink in the approved Environment path was followed")
	}
	if err := verify(root, directory+"-moved", digest); err == nil {
		t.Fatal("a path outside the canonical Environment directory was accepted")
	}
	observed, err := os.ReadFile(filepath.Join(directory+"-moved", destination))
	if err != nil || string(observed) != string(expected) {
		t.Fatal("read-only verification altered the file")
	}
}
