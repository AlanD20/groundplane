//go:build linux

package instancestage

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"golang.org/x/sys/unix"
)

func TestPostgresRestoreStageAdoptsAndRetiresOnReviewedVolumeMount(t *testing.T) {
	manager, engine, spec := newStageTest(t, Postgres)
	volumeRoot := filepath.Join(manager.root.path, "volumes")
	volumeDir := makePostgresRestoreEnvironment(t, volumeRoot)
	spec.PostgresRestore = PostgresRestoreTarget{VolumeRoot: volumeRoot, VolumeDir: volumeDir}
	stage, err := manager.Prepare(t.Context(), spec, 1)
	if err != nil {
		t.Fatal(err)
	}
	payload := filepath.Join(volumeDir, ".gp-postgres-restore-stages", spec.AttemptID, "payload")
	if engine.volume.Options["device"] != payload {
		t.Fatalf("Docker can reach the stage through the wrong mount: %s", engine.volume.Options["device"])
	}
	data := filepath.Join(payload, "data")
	if err := os.Mkdir(data, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(data, "PG_VERSION"), []byte("16\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := stage.Close(); err != nil {
		t.Fatal(err)
	}
	other := spec
	other.PostgresRestore.VolumeDir = makePostgresRestoreEnvironment(t, volumeRoot)
	if err := manager.Remove(t.Context(), other); err == nil || engine.removals != 0 {
		t.Fatal("foreign Environment retired the original attempt's stage")
	}
	// Recreate the stage manager without a usable Agent state mount. The
	// authenticated Environment and Docker binding are enough to reopen it.
	root := manager.root
	root.path = filepath.Join(root.path, "missing-agent-state")
	restarted := &Manager{volumes: engine, root: root}
	stage, err = restarted.Open(t.Context(), spec)
	if err != nil {
		t.Fatal(err)
	}
	directory, _, _, err := stage.DuplicateDirectory()
	if err != nil {
		t.Fatal(err)
	}
	defer directory.Close()
	var before, after unix.Stat_t
	if err := unix.Fstatat(int(directory.Fd()), "data", &before, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(volumeDir, "candidate")
	if err := unix.Renameat2(int(directory.Fd()), "data", unix.AT_FDCWD, target, unix.RENAME_NOREPLACE); err != nil {
		t.Fatal(err)
	}
	if err := unix.Stat(target, &after); err != nil || before.Ino != after.Ino || before.Dev != after.Dev {
		t.Fatalf("candidate did not adopt the original data inode: %v", err)
	}
	if err := stage.Close(); err != nil {
		t.Fatal(err)
	}
	if err := restarted.Remove(t.Context(), spec); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(payload); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("retired attempt left its staging payload: %v", err)
	}
	if version, err := os.ReadFile(filepath.Join(target, "PG_VERSION")); err != nil || string(version) != "16\n" {
		t.Fatalf("private stage retirement touched adopted database: %v", err)
	}
}

func TestPostgresRestoreStageRefusesSymlinkedEnvironment(t *testing.T) {
	manager, engine, spec := newStageTest(t, Postgres)
	volumeRoot := filepath.Join(manager.root.path, "volumes")
	volumeDir := makePostgresRestoreEnvironment(t, volumeRoot)
	spec.PostgresRestore = PostgresRestoreTarget{VolumeRoot: volumeRoot, VolumeDir: volumeDir}
	out := filepath.Join(manager.root.path, "outside")
	if err := os.Mkdir(out, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(volumeDir); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(out, volumeDir); err != nil {
		t.Fatal(err)
	}
	if _, err := manager.Prepare(t.Context(), spec, 1); err == nil || engine.volume != nil {
		t.Fatal("restore staged into an unowned destination")
	}
	if entries, err := os.ReadDir(out); err != nil || len(entries) != 0 {
		t.Fatalf("restore touched the symlink target: %v", err)
	}
}

func makePostgresRestoreEnvironment(t *testing.T, root string) string {
	t.Helper()
	directory, err := environmentpath.Derive(
		root,
		environmentpath.Scope{ProjectKind: environmentpath.ProjectKindBacking,
			ProjectID: ids.New(ids.KindProject), EnvironmentID: ids.New(ids.KindEnvironment)},
	)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(directory, 0o700); err != nil {
		t.Fatal(err)
	}
	return directory
}
