//go:build linux

package composehelper

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"golang.org/x/sys/unix"
)

func TestPostgresReplicationAccessStageRefusesReplacementAndForeignFiles(t *testing.T) {
	directory := t.TempDir()
	if err := os.Chmod(directory, 0o700); err != nil {
		t.Fatal(err)
	}
	var stat unix.Stat_t
	if err := unix.Stat(directory, &stat); err != nil {
		t.Fatal(err)
	}
	target := PostgresReplicationAccessStaging{Directory: directory,
		Storage: backingchange.PostgresStorageIdentity{Device: uint64(stat.Dev), Inode: stat.Ino}}
	uid, gid := uint32(os.Getuid()), uint32(os.Getgid())
	files := []PostgresReplicationAccessFile{{Name: "client.key", Mode: 0o600, Content: []byte("first opaque file")},
		{Name: "pg_ident.conf", Mode: 0o600, Content: []byte{}}}
	ctx := t.Context()
	if err := writePostgresReplicationStage(ctx, target, files, uid, gid); err != nil {
		t.Fatal(err)
	}
	changed := []PostgresReplicationAccessFile{
		{Name: "client.key", Mode: 0o600, Content: []byte("other opaque file")},
		files[1],
	}
	if err := writePostgresReplicationStage(ctx, target, changed, uid, gid); err == nil {
		t.Fatal("duplicate staging overwrote protected evidence")
	}
	if err := readPostgresReplicationStage(ctx, target, files, uid, gid); err != nil {
		t.Fatal(err)
	}
	replacement := target
	replacement.Storage.Inode++
	if err := readPostgresReplicationStage(ctx, replacement, files, uid, gid); err == nil {
		t.Fatal("replaced directory accepted the old stage proof")
	}
	path := filepath.Join(directory, files[0].Name)
	if err := os.Rename(path, filepath.Join(directory, "foreign")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("foreign", path); err != nil {
		t.Fatal(err)
	}
	if err := readPostgresReplicationStage(ctx, target, files, uid, gid); err == nil {
		t.Fatal("protected readback accepted a symlink or additional file")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(directory, "foreign"), path); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0o640); err != nil {
		t.Fatal(err)
	}
	if err := readPostgresReplicationStage(ctx, target, files, uid, gid); err == nil {
		t.Fatal("credential readable by a group accepted as private")
	}
}
