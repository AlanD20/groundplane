package controllerrelease

import (
	"os"
	"path/filepath"
	"testing"

	upgrade "github.com/AlanD20/groundplane/internal/common/controllerupgrade"
)

func TestMaintenanceRestoreUnitRetainsOnlyExactBootEnablement(t *testing.T) {
	root, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	store, plan := maintenancePlanFixture(t)
	name, err := upgrade.MaintenanceRestoreUnitName(plan.OperationID)
	if err != nil {
		t.Fatal(err)
	}
	contents := maintenanceRestoreUnitContents(plan)
	ctx := t.Context()
	if err := store.installMaintenanceRestoreUnit(ctx, root, name, contents); err != nil {
		t.Fatal(err)
	}
	installed, err := root.Lstat(name)
	if err != nil || installed.Mode().Perm() != 0o444 {
		t.Fatalf("restore unit is not an immutable regular file: %v", err)
	}
	if err := store.installMaintenanceRestoreUnit(ctx, root, name, contents); err != nil {
		t.Fatalf("exact enablement replay failed: %v", err)
	}
	replayed, err := root.Lstat(name)
	if err != nil || !os.SameFile(installed, replayed) {
		t.Fatalf("exact replay replaced the installed unit: %v", err)
	}
	if err := store.verifyMaintenanceRestoreUnit(ctx, root, name, contents); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := store.disarmMaintenanceRestoreUnit(ctx, root, name, contents); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.verifyMaintenanceRestoreUnit(ctx, root, name, contents); err == nil {
		t.Fatal("the restore unit remained boot-enabled after disarm")
	}
	retained, err := root.Lstat(name)
	if err != nil || !os.SameFile(installed, retained) {
		t.Fatalf("disarm replaced the sealed unit: %v", err)
	}
}

func TestMaintenanceRestoreUnitRefusesForeignFilesOrEnablement(t *testing.T) {
	for _, mode := range []string{"unit", "link", "wants-directory"} {
		t.Run(mode, func(t *testing.T) {
			root, err := os.OpenRoot(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer root.Close()
			store, plan := maintenancePlanFixture(t)
			name, err := upgrade.MaintenanceRestoreUnitName(plan.OperationID)
			if err != nil {
				t.Fatal(err)
			}
			contents := maintenanceRestoreUnitContents(plan)
			path := name
			switch mode {
			case "unit":
				err = root.WriteFile(name, []byte("[Unit]\nDescription=Foreign unit\n"), 0o444)
			case "link":
				if err := root.Mkdir(maintenanceWants, 0o755); err != nil {
					t.Fatal(err)
				}
				path = filepath.Join(maintenanceWants, name)
				err = root.Symlink("../foreign.service", path)
			case "wants-directory":
				path = maintenanceWants
				err = root.Symlink("foreign-directory", path)
			}
			if err != nil {
				t.Fatal(err)
			}
			before, err := root.Lstat(path)
			if err != nil {
				t.Fatal(err)
			}
			if err := store.installMaintenanceRestoreUnit(t.Context(), root, name, contents); err == nil {
				t.Fatal("installed over foreign ownership")
			}
			if err := store.disarmMaintenanceRestoreUnit(t.Context(), root, name, contents); err == nil {
				t.Fatal("disarmed foreign ownership")
			}
			after, err := root.Lstat(path)
			if err != nil || !os.SameFile(before, after) {
				t.Fatalf("foreign path was changed: %v", err)
			}
		})
	}
}
