//go:build linux

package pginstancebackup

import (
	"os"
	"path/filepath"
	"testing"
)

func TestInterruptedSeedPayloadObservationRetainsPartialContent(t *testing.T) {
	root := t.TempDir()
	path, retained := filepath.Join(root, "seed"), filepath.Join(root, "retained")
	if err := os.Mkdir(path, 0o700); err != nil {
		t.Fatal(err)
	}
	directory, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer directory.Close()
	if nonempty, err := interruptedSeedPayloadNonempty(directory); err != nil || nonempty {
		t.Fatalf("empty seed = %t, %v", nonempty, err)
	}
	if err := os.Rename(path, retained); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(path, 0o700); err != nil {
		t.Fatal(err)
	}
	// An interrupted helper can leave arbitrary partial entries. Counting the
	// entry must neither follow it nor reopen the now-replaced active pathname.
	entry := filepath.Join(retained, "partial")
	if err := os.Symlink("missing", entry); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if nonempty, err := interruptedSeedPayloadNonempty(directory); err != nil || !nonempty {
			t.Fatalf("nonempty retained seed = %t, %v", nonempty, err)
		}
	}
	if target, err := os.Readlink(entry); err != nil || target != "missing" {
		t.Fatalf("read-only inspection changed partial seed entry: %q, %v", target, err)
	}
}
