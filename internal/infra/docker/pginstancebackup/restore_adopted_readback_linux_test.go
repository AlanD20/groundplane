//go:build linux

package pginstancebackup

import (
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

func TestObserveAdoptedRestoreRequiresMovedExactInode(t *testing.T) {
	for _, variant := range []string{"exact move", "stage data present", "foreign destination", "symlink destination", "prior symlink", "missing destination"} {
		t.Run(variant, func(t *testing.T) {
			sourcePath, destinationPath := t.TempDir(), t.TempDir()
			dataPath := filepath.Join(sourcePath, restoreDataDirectory)
			wantPath := filepath.Join(destinationPath, "candidate")
			if err := os.Mkdir(dataPath, 0o700); err != nil {
				t.Fatal(err)
			}
			var metadata unix.Stat_t
			if err := unix.Stat(dataPath, &metadata); err != nil {
				t.Fatal(err)
			}
			stored := RestoreCandidateStorage{DataDevice: uint64(metadata.Dev), DataInode: metadata.Ino}
			if variant != "missing destination" {
				if err := os.Rename(dataPath, wantPath); err != nil {
					t.Fatal(err)
				}
			}
			switch variant {
			case "stage data present":
				if err := os.Mkdir(dataPath, 0o700); err != nil {
					t.Fatal(err)
				}
			case "missing destination":
				if err := os.Remove(dataPath); err != nil {
					t.Fatal(err)
				}
			case "foreign destination":
				stored.DataInode++
			case "symlink destination":
				other := wantPath + "-other"
				if err := os.Rename(wantPath, other); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(other, wantPath); err != nil {
					t.Fatal(err)
				}
			case "prior symlink":
				if err := os.Symlink(wantPath, filepath.Join(destinationPath, "prior")); err != nil {
					t.Fatal(err)
				}
			}
			source := openRestoreTransferFixture(t, sourcePath)
			destination := openRestoreTransferFixture(t, destinationPath)
			err := readAdoptedRestoreDescriptors(
				t.Context(),
				source,
				destination,
				RestoreCandidateVolumeTarget{
					CandidateComposeKey: "candidate",
					PriorComposeKey:     "prior",
				},
				stored,
				metadata.Uid,
				metadata.Gid,
			)
			if (err == nil) != (variant == "exact move") {
				t.Fatalf("unexpected adoption verification: %v", err)
			}
		})
	}
}
