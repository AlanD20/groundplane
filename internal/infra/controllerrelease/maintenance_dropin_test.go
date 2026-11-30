package controllerrelease

import (
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	upgrade "github.com/AlanD20/groundplane/internal/common/controllerupgrade"
)

func TestMaintenanceDropInInstallation(t *testing.T) {
	for _, mode := range []string{"concurrent-replay", "foreign-file", "writable-file", "symlink", "directory-symlink"} {
		t.Run(mode, func(t *testing.T) {
			parent, err := os.OpenRoot(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer parent.Close()
			store := &Store{uid: uint32(os.Geteuid())}
			path := filepath.Base(filepath.Dir(upgrade.MaintenanceDropIn))
			leaf := filepath.Join(path, filepath.Base(upgrade.MaintenanceDropIn))
			if mode == "concurrent-replay" {
				results := make(chan error, 2)
				for range cap(results) {
					go func() { results <- store.installMaintenanceDropIn(t.Context(), parent) }()
				}
				for range cap(results) {
					if err := <-results; err != nil {
						t.Error(err)
					}
				}
				raw, err := parent.ReadFile(leaf)
				if err != nil || string(raw) != maintenanceDropInContents {
					t.Fatalf("installed startup condition = %q, %v", raw, err)
				}
				entries, err := fs.ReadDir(parent.FS(), path)
				if err != nil || len(entries) != 1 {
					t.Fatalf("installation left staging files: %v, %v", entries, err)
				}
				return
			}
			if mode == "directory-symlink" {
				if err := parent.Mkdir("other.d", 0o755); err != nil {
					t.Fatal(err)
				}
				if err := parent.Symlink("other.d", path); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := parent.Mkdir(path, 0o755); err != nil {
					t.Fatal(err)
				}
				prepareDropInConflict(t, parent, mode, leaf)
			}
			protected := leaf
			if mode == "directory-symlink" {
				protected = path
			}
			before, err := parent.Lstat(protected)
			if err != nil {
				t.Fatal(err)
			}
			if err := store.installMaintenanceDropIn(t.Context(), parent); err == nil {
				t.Fatal("unsafe startup condition accepted")
			}
			after, err := parent.Lstat(protected)
			if err != nil || !os.SameFile(before, after) || before.Mode() != after.Mode() {
				t.Fatalf("existing entry changed: %v", err)
			}
		})
	}
}

func prepareDropInConflict(t *testing.T, parent *os.Root, mode, leaf string) {
	t.Helper()
	switch mode {
	case "foreign-file":
		if err := parent.WriteFile(leaf, []byte("[Unit]\n"), 0o444); err != nil {
			t.Fatal(err)
		}
	case "writable-file":
		if err := parent.WriteFile(leaf, []byte(maintenanceDropInContents), 0o644); err != nil {
			t.Fatal(err)
		}
	case "symlink":
		if err := parent.WriteFile("other.conf", []byte(maintenanceDropInContents), 0o444); err != nil {
			t.Fatal(err)
		}
		if err := parent.Symlink("../other.conf", leaf); err != nil {
			t.Fatal(err)
		}
	}
}
