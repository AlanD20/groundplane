//go:build linux

package composehelper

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

func TestPostgresStandbyAccessRetryPreservesSealAndFencesEachDispatch(t *testing.T) {
	for _, mode := range []string{"unsealed", "repeat sealed retry", "stale file custody", "sealed and already absent", "no volume created"} {
		t.Run(mode, func(t *testing.T) {
			plan, parent, stage := standbyAccessRetryStageFixture(t)
			ctx := t.Context()
			pass := func(context.Context) error { return nil }
			var originalSeal []byte
			sealPath := filepath.Join(parent.Name(), plan.active, postgresStandbyAccessRetirementMarker)
			if mode == "repeat sealed retry" || mode == "sealed and already absent" {
				if err := plan.sealActive(ctx, parent, stage, pass); err != nil {
					t.Fatal(err)
				}
				var err error
				originalSeal, err = os.ReadFile(sealPath)
				if err != nil {
					t.Fatal(err)
				}
			}
			plan.grant.Removed.Observation.AccessVolumePresent = mode != "no volume created"
			volume := plan.grant.Removed.Observation.AccessVolumePresent && mode != "sealed and already absent"
			removes := 0
			effects := postgresStandbyAccessRetirementEffects{
				readDocker: func(context.Context) (bool, error) { return volume, nil },
				removeVolume: func(context.Context) error {
					removes++
					if originalSeal != nil {
						raw, err := os.ReadFile(sealPath)
						if err != nil || string(raw) != string(originalSeal) {
							t.Fatalf("retry modified original seal: %v", err)
						}
					}
					if removes == 1 && mode == "repeat sealed retry" {
						return errors.New("lost request before Docker removal")
					}
					volume = false
					return nil
				},
				attest: pass, validateFiles: pass,
			}
			plan.grant.Replay, plan.grant.ExpiresAt = true, time.Now().UTC()
			observed, err := plan.observeExpired(ctx, parent, effects)
			if mode == "sealed and already absent" {
				if err == nil || plan.retire(ctx, parent, effects) != nil || removes != 0 {
					t.Fatal("completed Docker absence was treated as retry authority")
				}
				return
			}
			if err != nil || observed.InventorySHA256 == "" || observed.Seal.Valid() != (originalSeal != nil) ||
				observed.VolumePresent != volume {
				t.Fatalf("unexpected read-only retry evidence: %+v %v", observed, err)
			}
			if originalSeal == nil {
				if _, err := os.Stat(sealPath); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("retry observation modified stage: %v", err)
				}
			}
			plan.grant = standbyAccessRetryGrant(plan.grant, observed)
			if mode == "stale file custody" {
				file := filepath.Join(parent.Name(), plan.active, postgresStandbyAccessRetirementNames[0])
				for _, mode := range []os.FileMode{0o400, 0o600} {
					if err := os.Chmod(file, mode); err != nil {
						t.Fatal(err)
					}
				}
				if err := plan.retire(ctx, parent, effects); err == nil || removes != 0 {
					t.Fatal("stale exact file observation authorized a Docker change")
				}
				return
			}
			if mode == "repeat sealed retry" {
				if err := plan.retire(ctx, parent, effects); err == nil || removes != 1 {
					t.Fatal("first dispatch did not leave the simulated pending state")
				}
				if err := plan.retire(ctx, parent, effects); err == nil || removes != 1 {
					t.Fatal("same retry grant dispatched Docker removal twice")
				}
				plan.grant.Replay, plan.grant.ExpiresAt = true, time.Now().UTC()
				next, err := plan.observeExpired(ctx, parent, effects)
				if err != nil || next.PreviousGrantRevision != plan.grant.Revision || next.Seal != observed.Seal ||
					next.SealSHA256 != observed.SealSHA256 || next.InventorySHA256 != observed.InventorySHA256 {
					t.Fatalf("second observation lost original sealed custody: %+v %v", next, err)
				}
				plan.grant = standbyAccessRetryGrant(plan.grant, next)
			}
			if err := plan.retire(ctx, parent, effects); err != nil || plan.confirmAbsent(ctx, parent, effects) != nil {
				t.Fatalf("reauthorized retirement failed: %v", err)
			}
			wanted := 1
			if mode == "repeat sealed retry" {
				wanted = 2
			} else if mode == "no volume created" {
				wanted = 0
			}
			if removes != wanted {
				t.Fatalf("Docker removals: got %d, want %d", removes, wanted)
			}
		})
	}
}

func standbyAccessRetryStageFixture(t *testing.T) (postgresStandbyAccessRetirementPlan, *os.File, *os.File) {
	t.Helper()
	path := t.TempDir()
	parent, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = parent.Close() })
	const name = "gp-pg-standby-access-test"
	active := filepath.Join(path, name)
	if err := os.Mkdir(active, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, file := range postgresStandbyAccessRetirementNames {
		if err := os.WriteFile(filepath.Join(active, file), []byte(file), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	stage, err := openPostgresReplicationSourceJournal(parent, name)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stage.Close() })
	uid, gid := uint32(os.Geteuid()), uint32(os.Getegid())
	storage, err := postgresReplicationSourceJournalIdentity(stage, uid, gid)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Now().UTC()
	grant := backingchange.PostgresReplicationStandbyAccessRetirementGrant{
		Revision: 25, RemovedRevision: 24, RemovedEvidence: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)},
		AdmittedAt: at, ExpiresAt: at.Add(backingchange.PostgresReplicationStandbyAccessRetirementWindow),
	}
	return postgresStandbyAccessRetirementPlan{
		active:  name,
		storage: storage,
		grant:   grant,
		uid:     uid,
		gid:     gid,
	}, parent, stage
}

func standbyAccessRetryGrant(previous backingchange.PostgresReplicationStandbyAccessRetirementGrant,
	observed backingchange.PostgresReplicationStandbyAccessRetirementRetryObservation,
) backingchange.PostgresReplicationStandbyAccessRetirementGrant {
	grant := previous
	grant.Revision++
	grant.Retry = &observed
	grant.RetryRevision = grant.Revision
	grant.RetryEvidence = workexecution.Input{ID: grant.RemovedEvidence.ID, SHA256: strings.Repeat("b", 64)}
	grant.Replay = false
	grant.AdmittedAt = time.Now().UTC()
	grant.ExpiresAt = grant.AdmittedAt.Add(backingchange.PostgresReplicationStandbyAccessRetirementWindow)
	return grant
}
