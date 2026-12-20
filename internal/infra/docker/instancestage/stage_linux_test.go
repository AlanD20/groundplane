//go:build linux

package instancestage

import (
	"context"
	"errors"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/containerd/errdefs"
	volumeapi "github.com/moby/moby/api/types/volume"
	"github.com/moby/moby/client"
	"golang.org/x/sys/unix"
)

// BAK-16: a live or retained helper prevents deleting its payload, including
// after the Agent's directory lease has been released and reacquired.
func TestOwnedStageRetiresOnlyAfterHelperStops(t *testing.T) {
	manager, engine, spec := newStageTest(t, Postgres)
	if absent, err := manager.Absent(t.Context(), spec); err != nil || !absent {
		t.Fatalf("new stage was not absent: %v", err)
	}
	stage, err := manager.Prepare(t.Context(), spec, 1)
	if err != nil {
		t.Fatal(err)
	}
	dir, device, inode, err := stage.DuplicateDirectory()
	if err != nil {
		t.Fatal(err)
	}
	var stat unix.Stat_t
	if err := unix.Fstat(int(dir.Fd()), &stat); err != nil || uint64(stat.Dev) != device || stat.Ino != inode {
		t.Fatalf("descriptor does not pin the expected payload inode: %v", err)
	}
	dir.Close()
	payload := engine.volume.Options["device"]
	marker := filepath.Join(payload, "backup")
	if err := os.WriteFile(marker, []byte("backup"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := manager.Remove(t.Context(), spec); err == nil {
		t.Fatal("remove acquired an active stage")
	}
	if err := stage.Close(); err != nil {
		t.Fatal(err)
	}
	if absent, err := manager.Absent(t.Context(), spec); err != nil || absent {
		t.Fatalf("retained stage incorrectly classified: %v", err)
	}
	if present, err := manager.VolumePresent(t.Context(), spec); err != nil || !present {
		t.Fatalf("retained volume incorrectly classified: %v", err)
	}
	stage, err = manager.Open(t.Context(), spec)
	if err != nil {
		t.Fatal(err)
	}
	if err := stage.Close(); err != nil {
		t.Fatal(err)
	}
	engine.inUse = true
	if err := manager.Remove(t.Context(), spec); !errors.Is(err, errdefs.ErrConflict) {
		t.Fatalf("active helper did not prevent volume retirement: %v", err)
	}
	if data, err := os.ReadFile(marker); err != nil || string(data) != "backup" {
		t.Fatalf("mounted stage lost backup data: %v", err)
	}
	outside := filepath.Join(manager.root.path, "keep")
	if err := os.WriteFile(outside, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(payload, "link")); err != nil {
		t.Fatal(err)
	}
	engine.inUse = false
	if err := manager.Remove(t.Context(), spec); err != nil {
		t.Fatal(err)
	}
	if engine.volume != nil || engine.force {
		t.Fatal("stage was not retired with a non-force removal")
	}
	if _, err := os.Stat(payload); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("payload still exists after retirement: %v", err)
	}
	if data, err := os.ReadFile(outside); err != nil || string(data) != "keep" {
		t.Fatalf("retirement followed a payload symlink: %v", err)
	}
	if err := manager.Remove(t.Context(), spec); err != nil {
		t.Fatalf("retirement was not idempotent: %v", err)
	}
	if absent, err := manager.Absent(t.Context(), spec); err != nil || !absent {
		t.Fatalf("retired stage was not absent: %v", err)
	}
}

// BAK-16: cleanup refuses changed Docker bind options and a replaced payload.
func TestRefusesForeignVolumeAndReplacedPayload(t *testing.T) {
	manager, engine, spec := newStageTest(t, MySQL)
	stage, err := manager.Prepare(t.Context(), spec, 1)
	if err != nil {
		t.Fatal(err)
	}
	stage.Close()
	payload := engine.volume.Options["device"]
	engine.volume.Options["device"] = filepath.Join(manager.root.path, "foreign")
	if err := manager.Remove(t.Context(), spec); err == nil || engine.removals != 0 {
		t.Fatalf("retirement accepted a foreign volume: %v", err)
	}
	engine.volume.Options["device"] = payload
	if err := os.Rename(payload, payload+"-retained"); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(payload, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := manager.Remove(t.Context(), spec); err == nil || engine.removals != 0 {
		t.Fatalf("retirement accepted a replacement inode: %v", err)
	}
}

// BAK-10: insufficient actual capacity prevents publishing a usable volume.
func TestCapacityFailureDoesNotPublishVolume(t *testing.T) {
	manager, engine, spec := newStageTest(t, Postgres)
	if _, err := manager.Prepare(t.Context(), spec, math.MaxUint64); err == nil || engine.volume != nil {
		t.Fatalf("published an over-capacity stage: %v", err)
	}
	if absent, err := manager.Absent(t.Context(), spec); err != nil || absent {
		t.Fatalf("partially prepared stage incorrectly classified: %v", err)
	}
	if present, err := manager.VolumePresent(t.Context(), spec); err != nil || present {
		t.Fatalf("partially prepared volume incorrectly classified: %v", err)
	}
	if err := manager.Remove(t.Context(), spec); err != nil {
		t.Fatalf("cannot retire stage after capacity failure: %v", err)
	}
}

// BAK-16: an orphan or a missing Agent bind cannot prove completed cleanup.
func TestAbsentRefusesOrphanAndMissingAgentState(t *testing.T) {
	manager, engine, spec := newStageTest(t, MySQL)
	engine.volume = &volumeapi.Volume{Name: spec.VolumeName()}
	if absent, err := manager.Absent(t.Context(), spec); err == nil || absent {
		t.Fatal("presence of an orphaned volume did not fail closed")
	}
	engine.volume = nil
	manager.root.path = filepath.Join(manager.root.path, "missing")
	if absent, err := manager.Absent(t.Context(), spec); err == nil || absent {
		t.Fatal("missing Agent state directory did not fail closed")
	}
}

func newStageTest(t *testing.T, engine Engine) (*Manager, *testDocker, Spec) {
	t.Helper()
	base, err := filepath.Abs(filepath.Join("..", "..", "..", "..", ".tmp"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(base, 0o700); err != nil {
		t.Fatal(err)
	}
	path, err := os.MkdirTemp(base, "instance-stage-test-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(path); err != nil {
			t.Error(err)
		}
	})
	account := fileOwner{uid: uint32(os.Geteuid()), gid: uint32(os.Getegid())}
	docker := &testDocker{}
	return &Manager{
			volumes: docker,
			root:    stageRoot{path: path, owner: account, postgresToolOwner: account, mysqlToolOwner: account},
		},
		docker, Spec{
			TaskID:    ids.New(ids.KindTask),
			AttemptID: ids.New(ids.KindAttempt),
			Engine:    engine,
		}
}

type testDocker struct {
	volume   *volumeapi.Volume
	inUse    bool
	force    bool
	removals int
}

func (docker *testDocker) VolumeInspect(
	_ context.Context,
	name string,
	_ client.VolumeInspectOptions,
) (client.VolumeInspectResult, error) {
	if docker.volume == nil || docker.volume.Name != name {
		return client.VolumeInspectResult{}, errdefs.ErrNotFound
	}
	return client.VolumeInspectResult{Volume: *docker.volume}, nil
}

func (docker *testDocker) VolumeCreate(
	_ context.Context,
	options client.VolumeCreateOptions,
) (client.VolumeCreateResult, error) {
	docker.volume = &volumeapi.Volume{
		Name:    options.Name,
		Driver:  options.Driver,
		Scope:   "local",
		Options: options.DriverOpts,
		Labels:  options.Labels,
	}
	return client.VolumeCreateResult{Volume: *docker.volume}, nil
}

func (docker *testDocker) VolumeRemove(
	_ context.Context,
	name string,
	options client.VolumeRemoveOptions,
) (client.VolumeRemoveResult, error) {
	docker.removals++
	docker.force = options.Force
	if docker.inUse {
		return client.VolumeRemoveResult{}, errdefs.ErrConflict
	}
	if docker.volume == nil || docker.volume.Name != name {
		return client.VolumeRemoveResult{}, errdefs.ErrNotFound
	}
	docker.volume = nil
	return client.VolumeRemoveResult{}, nil
}

func (*testDocker) Close() error { return nil }
