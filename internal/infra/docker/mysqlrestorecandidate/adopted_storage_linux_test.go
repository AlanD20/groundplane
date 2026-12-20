//go:build linux

package mysqlrestorecandidate

import (
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

func TestMySQLCommittedStorageReadbackNeverAdoptsPartialStage(t *testing.T) {
	dir := t.TempDir()
	stage, target := filepath.Join(dir, "private"), filepath.Join(dir, "managed")
	if err := os.Mkdir(stage, 0o700); err != nil {
		t.Fatal(err)
	}
	parent, err := unix.Open(dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(parent)
	original, err := openStorageDirectory(parent, "private")
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(original)
	expected := storageTestIntent(t, original)
	if fd, err := openAdoptedStorage(t.Context(), parent, "private", "managed", expected); err == nil {
		_ = unix.Close(fd)
		t.Fatal("committed readback accepted a staging directory")
	}
	if _, err := os.Stat(target); !os.IsNotExist(err) {
		t.Fatal("committed readback changed target storage")
	}
	if err := os.Rename(stage, target); err != nil {
		t.Fatal(err)
	}
	directory, err := openAdoptedStorage(t.Context(), parent, "private", "managed", expected)
	if err != nil {
		t.Fatal(err)
	}
	_ = unix.Close(directory)
	if err := os.Rename(target, filepath.Join(dir, "preserved")); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(target, 0o700); err != nil {
		t.Fatal(err)
	}
	if fd, err := openAdoptedStorage(t.Context(), parent, "private", "managed", expected); err == nil {
		_ = unix.Close(fd)
		t.Fatal("committed readback accepted a different destination inode")
	}
}
