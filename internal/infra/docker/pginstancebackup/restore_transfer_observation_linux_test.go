//go:build linux

package pginstancebackup

import (
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

func TestObserveRestoreTransferDistinguishesExactPrivateAndAdoptedInodes(t *testing.T) {
	tests := []struct {
		name    string
		move    bool
		prepare func(t *testing.T, source, destination string, stored *RestoreCandidateStorage)
		want    RestoreCandidateTransferState
	}{
		{name: "private inode", want: RestoreCandidateTransferPrivate},
		{name: "renamed inode before Docker bind", move: true, want: RestoreCandidateTransferAdopted},
		{
			name: "same inode already adopted and detached stage",
			move: true,
			prepare: func(t *testing.T, source, _ string, _ *RestoreCandidateStorage) {
				if err := os.Remove(filepath.Dir(source)); err != nil {
					t.Fatal(err)
				}
			},
		},
		{name: "neither path exists", prepare: func(t *testing.T, source, _ string, _ *RestoreCandidateStorage) {
			if err := os.Remove(source); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "both paths occupied", prepare: func(t *testing.T, _, destination string, _ *RestoreCandidateStorage) {
			if err := os.Mkdir(destination, 0o700); err != nil {
				t.Fatal(err)
			}
		}},
		{
			name: "destination is a symlink",
			prepare: func(t *testing.T, source, destination string, _ *RestoreCandidateStorage) {
				if err := os.Symlink(source, destination); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "stage path replaced after move",
			move: true,
			prepare: func(t *testing.T, source, destination string, _ *RestoreCandidateStorage) {
				if err := os.Symlink(destination, source); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "prior path aliases adopted data",
			move: true,
			prepare: func(t *testing.T, _, destination string, _ *RestoreCandidateStorage) {
				if err := os.Symlink(destination, filepath.Join(filepath.Dir(destination), "prior")); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "foreign managed inode matches neither proof",
			move: true,
			prepare: func(_ *testing.T, _, _ string, stored *RestoreCandidateStorage) {
				stored.DataInode++
			},
		},
		{name: "wrong retained stage inode", prepare: func(_ *testing.T, _, _ string, stored *RestoreCandidateStorage) {
			stored.PayloadInode++
		}},
	}
	for _, trial := range tests {
		t.Run(trial.name, func(t *testing.T) {
			stagePath := filepath.Join(t.TempDir(), "payload")
			if err := os.Mkdir(stagePath, 0o700); err != nil {
				t.Fatal(err)
			}
			destinationPath := t.TempDir()
			source := openRestoreTransferFixture(t, stagePath)
			destination := openRestoreTransferFixture(t, destinationPath)
			privatePath := filepath.Join(stagePath, restoreDataDirectory)
			target := RestoreCandidateVolumeTarget{CandidateComposeKey: "candidate", PriorComposeKey: "prior"}
			managedPath := filepath.Join(destinationPath, target.CandidateComposeKey)
			if err := os.Mkdir(privatePath, 0o700); err != nil {
				t.Fatal(err)
			}
			var data, stage unix.Stat_t
			if err := unix.Stat(privatePath, &data); err != nil {
				t.Fatal(err)
			}
			if err := unix.Fstat(source, &stage); err != nil {
				t.Fatal(err)
			}
			stored := RestoreCandidateStorage{DataDevice: uint64(data.Dev), DataInode: data.Ino,
				PayloadDevice: uint64(stage.Dev), PayloadInode: stage.Ino}
			if trial.move {
				if err := os.Rename(privatePath, managedPath); err != nil {
					t.Fatal(err)
				}
			}
			if trial.prepare != nil {
				trial.prepare(t, privatePath, managedPath, &stored)
			}
			state, err := readRestoreTransferDescriptors(
				t.Context(),
				source,
				destination,
				target,
				stored,
				data.Uid,
				data.Gid,
			)
			if state != trial.want || (err == nil) != (trial.want != "") {
				t.Fatalf("read-only transfer classified %q, want %q, error %v", state, trial.want, err)
			}
			if trial.want != "" {
				retainedPath := privatePath
				if trial.move {
					retainedPath = managedPath
				}
				var retained unix.Stat_t
				if err := unix.Stat(retainedPath, &retained); err != nil || retained.Ino != stored.DataInode {
					t.Fatalf("observation changed the retained inode: %v", err)
				}
			}
		})
	}
}
