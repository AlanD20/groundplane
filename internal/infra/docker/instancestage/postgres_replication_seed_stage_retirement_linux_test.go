//go:build linux

package instancestage

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/moby/moby/client"
)

func TestUnlaunchedPostgresSeedRetirementRequiresExactEmptyCustody(t *testing.T) {
	for _, tt := range []struct {
		name        string
		layout      string
		inUse       bool
		drift       bool
		replay      bool
		lostRemoval bool
		wantRemove  int
		wantSuccess bool
	}{
		{name: "initial positive absence commits without a Docker write", wantSuccess: true},
		{name: "empty stage and volume", layout: "complete", wantRemove: 1, wantSuccess: true},
		{name: "volume absent before fresh cleanup", layout: "directory", wantSuccess: true},
		{name: "payload and volume absent before fresh cleanup", layout: "owner", wantSuccess: true},
		{name: "reported busy volume preserves files", layout: "complete", inUse: true, wantRemove: 1},
		{name: "lost Docker response and confirmed removal", layout: "complete", lostRemoval: true, wantRemove: 1, wantSuccess: true},
		{name: "retained grant cannot remove a partial stage", layout: "directory", replay: true},
		{name: "retained grant confirms absence without another removal", replay: true, wantSuccess: true},
		{name: "foreign volume binding", layout: "foreign"},
		{name: "legacy attempt stage", layout: "legacy"},
		{name: "partial renamed retirement cannot prove absence", layout: "tombstone"},
		{name: "payload written before admission", layout: "payload"},
		{name: "payload written after admission", layout: "complete", drift: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			manager, docker, input := postgresSeedStageRetirementFixture(t)
			spec := input.Spec
			operation := filepath.Join(spec.PostgresRestore.VolumeDir, postgresRestoreStageDirectory, spec.AttemptID)
			payload := filepath.Join(operation, payloadDirectory)
			var previouslyOccupied backingchange.PostgresReplicationSeedStageState
			if tt.layout != "" {
				prepared := spec
				if tt.layout == "legacy" {
					prepared.PostgresRestore = PostgresRestoreTarget{}
				}
				stage, err := manager.Prepare(t.Context(), prepared, 1)
				if err != nil {
					t.Fatal(err)
				}
				opened, err := inspectPrivateDirectory(stage.operation, manager.root.owner)
				if err != nil {
					t.Fatal(err)
				}
				previouslyOccupied = backingchange.PostgresReplicationSeedStageState{
					Operation: backingchange.PostgresStorageIdentity(
						opened,
					), Payload: backingchange.PostgresStorageIdentity(stage.identity), VolumePresent: true,
				}
				if err := stage.Close(); err != nil {
					t.Fatal(err)
				}
			}
			switch tt.layout {
			case "directory", "owner", "tombstone":
				docker.volume = nil
			case "foreign":
				docker.volume.Options["device"] = filepath.Join(manager.root.path, "foreign")
			case "payload":
				writeUnlaunchedPostgresSeedPayload(t, payload)
			}
			if tt.layout == "owner" {
				if err := os.Remove(payload); err != nil {
					t.Fatal(err)
				}
			}
			if tt.layout == "tombstone" {
				if err := os.Rename(operation, filepath.Join(filepath.Dir(operation), postgresSeedStageRetiredName(spec))); err != nil {
					t.Fatal(err)
				}
			}
			docker.inUse = tt.inUse
			if tt.lostRemoval {
				manager.volumes = lostSeedStageRemoveReply{testDocker: docker}
			}
			lookupCalls, grantCalls := 0, 0
			retired, err := manager.RetireUnlaunchedPostgresReplicationSeedStage(t.Context(), input,
				func(_ context.Context, before *backingchange.PostgresReplicationSeedStagePreflight) (
					backingchange.PostgresReplicationSeedStageGrant, error,
				) {
					now := time.Now().UTC()
					if before == nil {
						lookupCalls++
						if !tt.replay {
							return backingchange.PostgresReplicationSeedStageGrant{}, nil
						}
						now = now.Add(-time.Second)
						saved := input.preflight(previouslyOccupied, now)
						before = &saved
					} else {
						grantCalls++
					}
					if tt.drift {
						writeUnlaunchedPostgresSeedPayload(t, payload)
					}
					return backingchange.PostgresReplicationSeedStageGrant{Preflight: *before, Actor: input.Actor,
						Revision: input.SlotAbsenceRevision + 1, AdmittedAt: now, ExpiresAt: now.Add(5 * time.Second), Replay: tt.replay}, nil
				})
			if (err == nil) != tt.wantSuccess || docker.removals != tt.wantRemove || docker.force || lookupCalls != 1 {
				t.Fatalf("unexpected stage cleanup: removals=%d forced=%t err=%v", docker.removals, docker.force, err)
			}
			if tt.wantSuccess {
				if retired.GrantRevision != input.SlotAbsenceRevision+1 ||
					retired.Observed.Stage != (backingchange.PostgresReplicationSeedStageState{}) || !tt.replay && grantCalls != 1 {
					t.Fatalf("retirement did not carry exact absence authority: %+v", retired)
				}
				if _, err := os.Stat(operation); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("retirement left the attempt stage: %v", err)
				}
			}
			if tt.inUse || tt.drift || tt.layout == "payload" || tt.layout == "foreign" ||
				tt.replay && tt.layout == "directory" {
				if _, err := os.Stat(payload); err != nil {
					t.Fatalf("failed cleanup touched the retained payload: %v", err)
				}
			}
		})
	}
}

func postgresSeedStageRetirementFixture(
	t *testing.T,
) (*Manager, *testDocker, PostgresReplicationSeedStageRetirementInput) {
	t.Helper()
	manager, docker, spec := newStageTest(t, Postgres)
	volumeRoot := filepath.Join(manager.root.path, "volumes")
	spec.PostgresRestore = PostgresRestoreTarget{
		VolumeRoot: volumeRoot,
		VolumeDir:  makePostgresRestoreEnvironment(t, volumeRoot),
	}
	started := time.Now().UTC().Add(-time.Minute)
	original := workexecution.Identity{
		Executor:   workexecution.Agent,
		HostID:     ids.New(ids.KindHost),
		AgentID:    ids.New(ids.KindAgent),
		Generation: 1,
	}
	actor := original
	actor.Generation++
	forward := workexecution.Attempt{
		ID:         spec.AttemptID,
		TaskID:     spec.TaskID,
		WorkItemID: ids.New(ids.KindWorkItem),
		Number:     1,
		Direction:  workexecution.Forward,
		Executor:   original,
		Input: workexecution.Input{
			ID:     ids.New(ids.KindPlan),
			SHA256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		},
		AssignedAt: started,
		StartedAt:  &started,
		Deadline:   started.Add(time.Second),
	}
	return manager, docker, PostgresReplicationSeedStageRetirementInput{
		Spec:                spec,
		Forward:             forward,
		Actor:               actor,
		SlotAbsenceRevision: 42,
		ConfirmClaim: func(ctx context.Context, attempt workexecution.Attempt, identity workexecution.Identity) error {
			if !workexecution.SameAssignment(attempt, forward) || identity != actor {
				return errors.New("retirement left the original Work claim")
			}
			return ctx.Err()
		},
	}
}

func writeUnlaunchedPostgresSeedPayload(t *testing.T, payload string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(payload, "PG_VERSION"), []byte("16\n"), 0o600); err != nil {
		t.Fatal(err)
	}
}

type lostSeedStageRemoveReply struct{ *testDocker }

func (docker lostSeedStageRemoveReply) VolumeRemove(ctx context.Context, name string,
	options client.VolumeRemoveOptions,
) (client.VolumeRemoveResult, error) {
	result, err := docker.testDocker.VolumeRemove(ctx, name, options)
	if err != nil {
		return result, err
	}
	return result, errors.New("Docker reply was lost")
}
