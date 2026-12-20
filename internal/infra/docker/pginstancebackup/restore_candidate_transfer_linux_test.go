//go:build linux

package pginstancebackup

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

func TestRestoreTransferPreservesInodeAndReplaysOnlyVerifiedMove(t *testing.T) {
	for _, variant := range []string{"replay", "existing directory", "existing symlink", "different source", "reused prior", "changed control", "bound before move"} {
		t.Run(variant, func(t *testing.T) {
			sourcePath := t.TempDir()
			targetPath := t.TempDir()
			dataPath := filepath.Join(sourcePath, restoreDataDirectory)
			if err := os.Mkdir(dataPath, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dataPath, "PG_VERSION"), []byte("16\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			source := openRestoreTransferFixture(t, sourcePath)
			destination := openRestoreTransferFixture(t, targetPath)
			var stat unix.Stat_t
			if err := unix.Fstatat(source, restoreDataDirectory, &stat, unix.AT_SYMLINK_NOFOLLOW); err != nil {
				t.Fatal(err)
			}
			storage := RestoreCandidateStorage{DataDevice: uint64(stat.Dev), DataInode: stat.Ino}
			target := RestoreCandidateVolumeTarget{CandidateComposeKey: "replacement", PriorComposeKey: "old"}
			destinationPath := filepath.Join(targetPath, target.CandidateComposeKey)
			var prepareErr error
			switch variant {
			case "existing directory":
				prepareErr = os.Mkdir(destinationPath, 0o700)
			case "existing symlink":
				prepareErr = os.Symlink(dataPath, destinationPath)
			case "different source":
				storage.DataInode++
			case "reused prior":
				prepareErr = os.Rename(dataPath, filepath.Join(targetPath, target.PriorComposeKey))
			}
			if prepareErr != nil {
				t.Fatal(prepareErr)
			}
			verifications := 0
			verify := func(context.Context) error {
				verifications++
				if variant == "changed control" {
					return restoreShutdownConflict()
				}
				if variant == "bound before move" {
					return restoreTargetConflict()
				}
				return nil
			}
			err := moveRestoreData(t.Context(), source, destination, target, storage, stat.Uid, stat.Gid, verify)
			if variant != "replay" {
				if err == nil {
					t.Fatal("foreign or unverified storage transfer was accepted")
				}
				if variant != "reused prior" {
					if _, err := os.Stat(dataPath); err != nil {
						t.Fatal("rejected transfer mutated source data", err)
					}
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			// Simulate replay after Compose has bound the adopted inode. Moving
			// a source would now be forbidden, while observing the same result is safe.
			refuseMove := func(context.Context) error { return restoreTargetConflict() }
			if err := moveRestoreData(t.Context(), source, destination, target, storage, stat.Uid, stat.Gid, refuseMove); err != nil ||
				verifications != 1 {
				t.Fatalf("replay touched staged data again or failed: verifications=%d, err=%v", verifications, err)
			}
			var moved unix.Stat_t
			if err := unix.Fstatat(destination, target.CandidateComposeKey, &moved, unix.AT_SYMLINK_NOFOLLOW); err != nil ||
				moved.Dev != stat.Dev ||
				moved.Ino != stat.Ino {
				t.Fatalf("published data was copied or replaced: %v", err)
			}
			if _, err := os.Stat(dataPath); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("old stage still contains the transfer source: %v", err)
			}
			// Simulate a later replacement after the acknowledged inode moved.
			if err := os.Rename(destinationPath, destinationPath+"-moved"); err != nil {
				t.Fatal(err)
			}
			if err := os.Mkdir(destinationPath, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := moveRestoreData(t.Context(), source, destination, target, storage, stat.Uid, stat.Gid, verify); err == nil {
				t.Fatal("replayed transfer accepted another inode")
			}
		})
	}
}

func openRestoreTransferFixture(t *testing.T, path string) int {
	t.Helper()
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = unix.Close(fd) })
	return fd
}
