//go:build linux

package mysqlrestorecandidate

import (
	"archive/tar"
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// BAK-22, BAK-24: a restored instance must retain its database bytes,
// permissions and UUID. Traversal, foreign inode adoption and corrupt
// storage must all fail before the candidate can enter serving preparation.
func TestTransferArchiveAndIndependentReadback(t *testing.T) {
	ctx := context.Background()
	directory := t.TempDir()
	fd, err := unix.Open(directory, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(fd)
	intent := storageTestIntent(t, fd)
	clean := storageFixtureArchive(t, "", fixtureUUID)
	source, err := readStorageArchive(ctx, bytes.NewReader(clean), -1, intent)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := readStorageArchive(ctx, bytes.NewReader(clean), fd, intent); err != nil {
		t.Fatal(err)
	}
	copy, err := verifyStorageTree(ctx, fd, source, intent)
	if err != nil || len(copy.entries) != 4 || copy.digest != source.digest {
		t.Fatalf("complete restored tree not verified: %+v, %v", copy, err)
	}
	file := filepath.Join(directory, "testdb", "table.ibd")
	if err := os.Chmod(file, 0o640); err != nil {
		t.Fatal(err)
	}
	if _, err := verifyStorageTree(ctx, fd, source, intent); err == nil {
		t.Fatal("foreign file mode was accepted")
	}
	if err := os.Chmod(file, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, []byte("other bytes"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := verifyStorageTree(ctx, fd, source, intent); err == nil {
		t.Fatal("corrupt bytes were accepted")
	}
	if err := clearTransferTree(ctx, fd, 0); err != nil {
		t.Fatal(err)
	}
	invalidUUID := storageFixtureArchive(t, "", "11111111-2222-3333-4444-555555555556")
	bad, err := readStorageArchive(ctx, bytes.NewReader(invalidUUID), fd, intent)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := verifyStorageTree(ctx, fd, bad, intent); err == nil {
		t.Fatal("another MySQL server identity was accepted despite complete byte readback")
	}
	unsafe := storageFixtureArchive(t, "mysql/testdb/../../escaped", fixtureUUID)
	if _, err := readStorageArchive(ctx, bytes.NewReader(unsafe), -1, intent); err == nil {
		t.Fatal("archive path outside the stage was accepted")
	}
	trailing := append(append([]byte(nil), clean...), []byte("trailing")...)
	if _, err := readStorageArchive(ctx, bytes.NewReader(trailing), -1, intent); err == nil {
		t.Fatal("content beyond the archive was accepted")
	}
	if _, err := readStorageArchive(ctx, bytes.NewReader(clean[:len(clean)-1024]), -1, intent); err == nil {
		t.Fatal("a truncated archive with a clean file boundary was accepted")
	}
}

func TestStorageRecoveryRequiresRecordedInode(t *testing.T) {
	ctx := context.Background()
	directory := t.TempDir()
	stage := filepath.Join(directory, "stage")
	if err := os.Mkdir(stage, 0o700); err != nil {
		t.Fatal(err)
	}
	parent, err := unix.Open(directory, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(parent)
	fd, err := openStorageDirectory(parent, "stage")
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(fd)
	intent := storageTestIntent(t, fd)
	selected, adopted, err := openTransferInode(ctx, parent, "stage", "managed", intent)
	if err != nil || adopted {
		t.Fatalf("durable stage was not recovered safely: %v", err)
	}
	unix.Close(selected)
	if err := unix.Renameat2(parent, "stage", parent, "managed", unix.RENAME_NOREPLACE); err != nil {
		t.Fatal(err)
	}
	selected, adopted, err = openTransferInode(ctx, parent, "stage", "managed", intent)
	if err != nil || !adopted {
		t.Fatalf("adopted inode was not recovered: %v", err)
	}
	unix.Close(selected)
	if err := os.Rename(filepath.Join(directory, "managed"), stage); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(directory, "managed"), 0o700); err != nil {
		t.Fatal(err)
	}
	if _, _, err := openTransferInode(ctx, parent, "stage", "managed", intent); err == nil {
		t.Fatal("an occupied managed target was accepted")
	}
	if err := os.Rename(stage, filepath.Join(directory, "staged-retained")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := openTransferInode(ctx, parent, "stage", "managed", intent); err == nil {
		t.Fatal("an unrecorded managed destination was accepted")
	}
}

// BAK-24: recovery can clean a partially materialized private stage only
// while the named target is absent and the exact durable inode still matches.
func TestDiscardRemovesOnlyRecordedUnadoptedStorage(t *testing.T) {
	ctx := context.Background()
	directory := t.TempDir()
	stage := filepath.Join(directory, "stage")
	if err := os.Mkdir(stage, 0o700); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(stage, "partial")
	if err := os.WriteFile(file, []byte("partial"), 0o600); err != nil {
		t.Fatal(err)
	}
	parent, err := unix.Open(directory, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(parent)
	fd, err := openStorageDirectory(parent, "stage")
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(fd)
	intent := storageTestIntent(t, fd)
	intent.Target.CandidateComposeKey = "managed"
	unrecorded := intent
	unrecorded.Device, unrecorded.Inode = 0, 0
	if err := discardStorageStage(ctx, parent, "stage", unrecorded); err == nil {
		t.Fatal("unrecorded nonempty stage was discarded")
	}
	if _, err := os.Stat(file); err != nil {
		t.Fatal(err)
	}
	managed := filepath.Join(directory, "managed")
	if err := os.Mkdir(managed, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := discardStorageStage(ctx, parent, "stage", intent); err == nil {
		t.Fatal("stage was discarded with an existing managed path")
	}
	if err := os.Remove(managed); err != nil {
		t.Fatal(err)
	}
	if err := discardStorageStage(ctx, parent, "stage", intent); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(stage); !os.IsNotExist(err) {
		t.Fatalf("verified partial stage was still present: %v", err)
	}
}

func storageTestIntent(t *testing.T, fd int) StorageTransferIntent {
	t.Helper()
	var stat unix.Stat_t
	if err := unix.Fstat(fd, &stat); err != nil {
		t.Fatal(err)
	}
	return StorageTransferIntent{
		Target: StorageTarget{MaxBytes: 1024, MaxEntries: 10}, Device: uint64(stat.Dev), Inode: stat.Ino,
		Source: HandoffEvidence{Intent: HandoffIntent{
			Storage: HandoffStorage{Mode: 0o750, UID: uint64(os.Getuid()), GID: uint64(os.Getgid())},
			Restored: RestoredEvidence{
				Boot: evidenceFor(fixtureRequest(), Launch{}, time.Time{}, probeResult{uuid: fixtureUUID}),
			},
		}},
	}
}

func storageFixtureArchive(t *testing.T, extraName, uuid string) []byte {
	t.Helper()
	var value bytes.Buffer
	writer := tar.NewWriter(&value)
	write := func(name string, kind byte, mode int64, content string) {
		t.Helper()
		if err := writer.WriteHeader(&tar.Header{Name: name, Typeflag: kind, Mode: mode,
			Uid: os.Getuid(), Gid: os.Getgid(), Size: int64(len(content))}); err != nil {
			t.Fatal(err)
		}
		if _, err := writer.Write([]byte(content)); err != nil {
			t.Fatal(err)
		}
	}
	write("mysql/", tar.TypeDir, 0o750, "")
	write("mysql/auto.cnf", tar.TypeReg, 0o600, "[auto]\nserver-uuid="+uuid+"\n")
	write("mysql/testdb/", tar.TypeDir, 0o700, "")
	write("mysql/testdb/table.ibd", tar.TypeReg, 0o600, "table bytes")
	if extraName != "" {
		write(extraName, tar.TypeReg, 0o600, "foreign bytes")
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	return value.Bytes()
}
