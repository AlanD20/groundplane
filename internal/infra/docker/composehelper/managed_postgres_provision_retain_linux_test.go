//go:build linux

package composehelper

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

func TestRetainFailedManagedProvisionPreservesInodeAndRefusesSubstitution(t *testing.T) {
	root := t.TempDir()
	const data, retained = "data", ".gp-retained"
	if err := os.Mkdir(filepath.Join(root, data), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, data, "PG_VERSION"), []byte("16\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	fd, err := unix.Open(root, unix.O_DIRECTORY|unix.O_RDONLY|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = unix.Close(fd) })
	original, err := readManagedProvisionDirectoryIdentity(fd, data)
	if err != nil || !original.Valid() {
		t.Fatalf("could not observe fixture storage: %v", err)
	}
	wrong := original
	wrong.Inode++
	if err := retainManagedProvisionDirectory(t.Context(), fd, data, retained, wrong); err == nil {
		t.Fatal("cleanup moved a different inode")
	}
	if err := os.Mkdir(filepath.Join(root, retained), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := retainManagedProvisionDirectory(t.Context(), fd, data, retained, original); err == nil {
		t.Fatal("cleanup overwrote an unrelated retained directory")
	}
	if err := os.Remove(filepath.Join(root, retained)); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := retainManagedProvisionDirectory(t.Context(), fd, data, retained, original); err != nil {
			t.Fatalf("retention or replay failed: %v", err)
		}
	}
	if _, err := os.Stat(filepath.Join(root, data)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the active data path remained occupied: %v", err)
	}
	content, err := os.ReadFile(filepath.Join(root, retained, "PG_VERSION"))
	if err != nil || string(content) != "16\n" {
		t.Fatalf("retention lost the failed cluster contents: %q, %v", content, err)
	}
	retainedInode, err := readManagedProvisionDirectoryIdentity(fd, retained)
	if err != nil || retainedInode != original {
		t.Fatalf("retention did not preserve the exact inode: %v", err)
	}
}
