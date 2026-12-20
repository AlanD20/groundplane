//go:build linux

package mysqlrestorecandidate

import (
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

func TestMySQLOriginalStorageUUIDRejectsLinkedAndUnexpectedFiles(t *testing.T) {
	dir := t.TempDir()
	parent, err := unix.Open(dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(parent)
	const uuid = "11111111-2222-3333-4444-555555555555"
	contents := []byte("[auto]\nserver-uuid=" + uuid + "\n")
	name := filepath.Join(dir, "auto.cnf")
	if err := os.WriteFile(name, contents, 0o600); err != nil {
		t.Fatal(err)
	}
	observed, err := readOriginalStorageUUID(t.Context(), parent)
	if err != nil || observed != uuid {
		t.Fatalf("cannot read the exact managed MySQL instance UUID: %v", err)
	}
	extra := filepath.Join(dir, "extra")
	if err := os.Link(name, extra); err != nil {
		t.Fatal(err)
	}
	if _, err := readOriginalStorageUUID(t.Context(), parent); err == nil {
		t.Fatal("hard linked UUID file crossed the original storage boundary")
	}
	if err := os.Remove(name); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(extra, name); err != nil {
		t.Fatal(err)
	}
	if _, err := readOriginalStorageUUID(t.Context(), parent); err == nil {
		t.Fatal("symlink crossed the original storage boundary")
	}
	if err := os.Remove(name); err != nil {
		t.Fatal(err)
	}
	invalid := append(contents, []byte("server-uuid="+uuid+"\n")...)
	if err := os.WriteFile(name, invalid, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := readOriginalStorageUUID(t.Context(), parent); err == nil {
		t.Fatal("ambiguous UUID appeared as an exact original identity")
	}
}
