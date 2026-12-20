//go:build linux

package pginstancebackup

import (
	"os"
	"path/filepath"
	"testing"
)

func TestUnadoptedDestinationRejectsAnyExactEntry(t *testing.T) {
	for _, entry := range []string{"absent", "directory", "symlink", "regular"} {
		t.Run(entry, func(t *testing.T) {
			path := t.TempDir()
			parent := openRestoreTransferFixture(t, path)
			const name = "candidate"
			target := filepath.Join(path, name)
			var err error
			switch entry {
			case "directory":
				err = os.Mkdir(target, 0o700)
			case "symlink":
				err = os.Symlink(filepath.Join(path, "missing"), target)
			case "regular":
				err = os.WriteFile(target, []byte("occupied"), 0o600)
			}
			if err != nil {
				t.Fatal(err)
			}
			err = requireUnadoptedRestoreEntry(t.Context(), parent, name)
			if (err == nil) != (entry == "absent") {
				t.Fatalf("unexpected exact destination inspection: %v", err)
			}
		})
	}
}
