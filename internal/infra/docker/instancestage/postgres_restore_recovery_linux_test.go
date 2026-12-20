//go:build linux

package instancestage

import (
	"path/filepath"
	"testing"
)

func TestPostgresRestoreRecoverySelectsExactOwnedLayout(t *testing.T) {
	for _, variant := range []string{"environment", "legacy", "ambiguous roots", "wrong inode", "foreign bind", "directory only"} {
		t.Run(variant, func(t *testing.T) {
			manager, docker, legacy := newStageTest(t, Postgres)
			root := filepath.Join(manager.root.path, "volumes")
			current := legacy
			current.PostgresRestore = PostgresRestoreTarget{
				VolumeRoot: root,
				VolumeDir:  makePostgresRestoreEnvironment(t, root),
			}
			selected := current
			if variant == "legacy" {
				selected = legacy
			}
			stage, err := manager.Prepare(t.Context(), selected, 1)
			if err != nil {
				t.Fatal(err)
			}
			device, inode := stage.identity.Device, stage.identity.Inode
			if err := stage.Close(); err != nil {
				t.Fatal(err)
			}
			switch variant {
			case "ambiguous roots":
				other, err := manager.root.open(t.Context(), legacy, true, true, false)
				if err != nil {
					t.Fatal(err)
				}
				if err := other.Close(); err != nil {
					t.Fatal(err)
				}
			case "wrong inode":
				inode++
			case "foreign bind":
				docker.volume.Options["device"] = filepath.Join(manager.root.path, "foreign")
			case "directory only":
				docker.volume = nil
			}
			owned, err := manager.OpenPostgresRestoreRecovery(t.Context(), current, device, inode)
			switch variant {
			case "ambiguous roots", "wrong inode", "foreign bind":
				if err == nil || owned.Stage != nil || docker.removals != 0 {
					t.Fatalf("unsafe stage was opened or removed: %+v, %v", owned, err)
				}
				return
			}
			if err != nil || owned.Stage == nil || !owned.PayloadPresent ||
				owned.VolumePresent != (variant != "directory only") ||
				owned.Spec != selected {
				t.Fatalf("could not select exact original stage: %+v, %v", owned, err)
			}
			operationDevice, operationInode, err := manager.PostgresRestoreRecoveryOperationIdentity(t.Context(), owned)
			if err != nil || operationDevice == 0 || operationInode == 0 ||
				operationDevice == device && operationInode == inode {
				t.Fatalf("the leased operation and payload were not identified independently: %v", err)
			}
			forged := owned
			forged.Spec = legacy
			if selected != legacy {
				if _, _, err := manager.PostgresRestoreRecoveryOperationIdentity(t.Context(), forged); err == nil {
					t.Fatal("an alternate layout reused the lease's operation identity")
				}
				if err := manager.RemovePostgresRestoreRecovery(t.Context(), forged); err == nil ||
					docker.removals != 0 {
					t.Fatal("existing stage lease authorized removal from another layout")
				}
			}
			if err := manager.RemovePostgresRestoreRecovery(t.Context(), owned); err != nil || docker.force {
				t.Fatalf("failed to retire exact stage with no force: %v", err)
			}
			if err := owned.Stage.Close(); err != nil {
				t.Fatal(err)
			}
			observed, err := manager.OpenPostgresRestoreRecovery(t.Context(), current, device, inode)
			if err != nil || observed.Stage != nil || observed.VolumePresent {
				t.Fatalf("expected absence in both layouts after exact removal: %+v, %v", observed, err)
			}
		})
	}
}
