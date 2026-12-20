//go:build linux

package instancestage

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestAdmittedPostgresSeedStageRetiresOnlyExactOwnedPayload(t *testing.T) {
	for _, tt := range []struct {
		name        string
		state       string
		removes     int
		wantSuccess bool
	}{
		{name: "active partial stage", removes: 1, wantSuccess: true},
		{name: "lost Docker removal response", state: "lost", removes: 1, wantSuccess: true},
		{name: "busy volume retains its stage", state: "busy", removes: 1},
		{name: "cancelled fresh grant retains its stage", state: "expired"},
		{name: "resume after detached volume", state: "detached", wantSuccess: true},
		{name: "resume partially reclaimed tombstone", state: "tombstone", wantSuccess: true},
		{name: "resume ownerless empty tombstone", state: "empty tombstone", wantSuccess: true},
		{name: "resume after lost receipt", state: "absent", wantSuccess: true},
		{name: "ownerless tombstone with data is ambiguous", state: "no owner"},
		{name: "foreign operation identity", state: "foreign operation"},
		{name: "foreign payload identity", state: "foreign payload"},
		{name: "foreign bind source", state: "foreign volume"},
		{name: "new volume after observed absence", state: "unexpected volume"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			manager, docker, input, grant := admittedSeedStageFixture(t)
			spec := input.Spec
			base := filepath.Join(spec.PostgresRestore.VolumeDir, postgresRestoreStageDirectory)
			operation := filepath.Join(base, spec.AttemptID)
			tombstone := filepath.Join(base, admittedSeedStageTombstone(spec))
			outside := filepath.Join(manager.root.path, "outside")
			writeAdmittedSeedStageTestFile(t, outside)
			payload := filepath.Join(operation, payloadDirectory)
			if err := os.Mkdir(filepath.Join(payload, "base"), 0o700); err != nil {
				t.Fatal(err)
			}
			writeAdmittedSeedStageTestFile(t, filepath.Join(payload, "base", "partial"))
			if err := os.Symlink(outside, filepath.Join(payload, "external")); err != nil {
				t.Fatal(err)
			}
			prepareAdmittedSeedStageReplay(t, tt.state, operation, tombstone, &grant, docker)
			switch tt.state {
			case "lost":
				manager.volumes = lostSeedStageRemoveReply{testDocker: docker}
			case "busy":
				docker.inUse = true
			case "foreign operation":
				grant.Observation.OperationStorage.Inode++
			case "foreign payload":
				if err := os.Rename(payload, filepath.Join(base, "displaced")); err != nil {
					t.Fatal(err)
				}
				if err := os.Mkdir(payload, 0o700); err != nil {
					t.Fatal(err)
				}
			case "foreign volume":
				docker.volume.Options["device"] = outside
			case "unexpected volume":
				grant.Observation.VolumePresent = false
			}
			retired, err := manager.RetireAdmittedPostgresReplicationSeedStage(t.Context(), input, grant)
			if (err == nil) != tt.wantSuccess || docker.removals != tt.removes || docker.force {
				t.Fatalf(
					"unexpected result: retired=%+v volume removes=%d force=%v err=%v",
					retired,
					docker.removals,
					docker.force,
					err,
				)
			}
			if tt.wantSuccess {
				if retired.GrantRevision != grant.Revision || retired.Actor != input.Actor {
					t.Fatalf("retired the wrong grant: %+v", retired)
				}
				for _, absent := range []string{operation, tombstone} {
					if _, err := os.Lstat(absent); !errors.Is(err, os.ErrNotExist) {
						t.Fatalf("expected stage path absence: %s: %v", absent, err)
					}
				}
			}
			if _, err := os.Stat(outside); err != nil {
				t.Fatalf("cleanup left the confined stage: %v", err)
			}
			if tt.state == "busy" || tt.state == "expired" || tt.state == "foreign volume" ||
				tt.state == "unexpected volume" {
				if _, err := os.Stat(filepath.Join(payload, "base", "partial")); err != nil {
					t.Fatalf("failed admission removed payload contents: %v", err)
				}
			}
		})
	}
}

func admittedSeedStageFixture(t *testing.T) (*Manager, *testDocker, PostgresReplicationAdmittedSeedStageRetirementInput,
	backingchange.PostgresReplicationAdmittedSeedStageGrant,
) {
	t.Helper()
	manager, docker, base := postgresSeedStageRetirementFixture(t)
	stage, err := manager.Prepare(t.Context(), base.Spec, 1)
	if err != nil {
		t.Fatal(err)
	}
	operation, err := inspectPrivateDirectory(stage.operation, manager.root.owner)
	if err != nil {
		t.Fatal(err)
	}
	payload := backingchange.PostgresStorageIdentity(stage.identity)
	if err := stage.Close(); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	started := now.Add(-10 * time.Minute)
	base.Forward.StartedAt, base.Forward.AssignedAt, base.Forward.Deadline = &started, started, started.Add(time.Second)
	launch := backingchange.PostgresReplicationSeedLaunch{
		SlotReceiptEvidence: base.Forward.Input, SlotReceiptRevision: 10, CandidateInput: base.Forward.Input,
		CandidateVolume: ids.New(
			ids.KindVolume,
		), HelperContainerID: strings.Repeat("a", 64), HelperConfigSHA256: strings.Repeat("b", 64),
		StageVolume: base.Spec.VolumeName(), StageStorage: payload, ObservedAt: started, CreatedOnly: true,
	}
	input := PostgresReplicationAdmittedSeedStageRetirementInput{
		Spec: base.Spec, Forward: base.Forward, Actor: base.Actor, Launch: launch, LaunchRevision: 11,
		HelperRemovedRevision: 15, SlotAbsenceRevision: 20,
		ConfirmClaim: func(ctx context.Context, attempt workexecution.Attempt, actor workexecution.Identity) error {
			if !workexecution.SameAssignment(attempt, base.Forward) || actor != base.Actor {
				return errors.New("cleanup attempted to assume another claim")
			}
			return ctx.Err()
		},
	}
	grant := backingchange.PostgresReplicationAdmittedSeedStageGrant{Actor: base.Actor, Revision: 21, AdmittedAt: now,
		ExpiresAt: now.Add(backingchange.PostgresReplicationAdmittedSeedStageRetirementWindow),
		Observation: backingchange.PostgresReplicationAdmittedSeedStageObservation{
			OperationStorage: backingchange.PostgresStorageIdentity(
				operation,
			), StageStorage: payload, VolumePresent: true, Nonempty: true,
			HelperRemovedRevision: 15, SlotAbsenceRevision: 20, ObservedAt: now,
		},
	}
	return manager, docker, input, grant
}

func prepareAdmittedSeedStageReplay(t *testing.T, state, operation, tombstone string,
	grant *backingchange.PostgresReplicationAdmittedSeedStageGrant, docker *testDocker,
) {
	t.Helper()
	switch state {
	case "expired", "detached", "tombstone", "empty tombstone", "absent", "no owner":
		grant.AdmittedAt = grant.AdmittedAt.Add(-2 * time.Minute)
		grant.Observation.ObservedAt = grant.AdmittedAt
		grant.ExpiresAt = grant.AdmittedAt.Add(backingchange.PostgresReplicationAdmittedSeedStageRetirementWindow)
	default:
		return
	}
	if state == "expired" {
		return
	}
	grant.Replay = true
	docker.volume = nil
	if state == "detached" {
		return
	}
	if err := os.Rename(operation, tombstone); err != nil {
		t.Fatal(err)
	}
	if state == "tombstone" {
		return
	}
	if err := os.Remove(filepath.Join(tombstone, ownershipFile)); err != nil {
		t.Fatal(err)
	}
	if state == "no owner" {
		return
	}
	if err := os.RemoveAll(filepath.Join(tombstone, payloadDirectory)); err != nil {
		t.Fatal(err)
	}
	if state == "absent" {
		if err := os.Remove(tombstone); err != nil {
			t.Fatal(err)
		}
	}
}

func writeAdmittedSeedStageTestFile(t *testing.T, path string) {
	t.Helper()
	if err := os.WriteFile(path, []byte("diagnostic fixture\n"), 0o600); err != nil {
		t.Fatal(err)
	}
}
