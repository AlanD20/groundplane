//go:build linux

package composehelper

import (
	"crypto/sha256"
	"os"
	"path/filepath"
	"testing"

	"github.com/AlanD20/groundplane/proto/agentpb"
	"golang.org/x/sys/unix"
)

func TestManagedRestoreConfigurationDistinguishesAbsenceFromForeignFiles(t *testing.T) {
	dir := t.TempDir()
	root, err := unix.Open(dir, unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(root)
	expected := []byte("CONFIG=value\n")
	digest := sha256.Sum256(expected)
	const destination = "candidate.env"
	file := &agentpb.MaterializeFile{Destination: destination, Sha256: digest[:], Length: uint64(len(expected)),
		Mode: 0600, Uid: uint32(os.Getuid()), Gid: uint32(os.Getgid())}
	if present, err := inspectManagedPostgresFile(root, file); present || err != nil {
		t.Fatalf("absent file did not permit a fresh materialization: present=%t, err=%v", present, err)
	}
	path := filepath.Join(dir, destination)
	if err := os.WriteFile(path, expected, 0600); err != nil {
		t.Fatal(err)
	}
	if present, err := inspectManagedPostgresFile(root, file); !present || err != nil {
		t.Fatalf("exact file cannot be reused: present=%t, err=%v", present, err)
	}
	if err := os.WriteFile(path, []byte("CONFIG=false\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if present, err := inspectManagedPostgresFile(root, file); present || err == nil {
		t.Fatalf("conflicting contents were treated as absence: present=%t, err=%v", present, err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(dir, "absent-target"), path); err != nil {
		t.Fatal(err)
	}
	if present, err := inspectManagedPostgresFile(root, file); present || err == nil {
		t.Fatalf("dangling symbolic link was treated as safe absence: present=%t, err=%v", present, err)
	}
}
