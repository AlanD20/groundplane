//go:build linux

package composehelper

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
)

func TestPostgresStandbyAccessRetirementKeepsExactStageCustody(t *testing.T) {
	for _, mode := range []string{"lost Docker reply", "never created volume", "volume still present", "interrupted reclaim", "foreign file"} {
		t.Run(mode, func(t *testing.T) {
			path := t.TempDir()
			parent, err := os.Open(path)
			if err != nil {
				t.Fatal(err)
			}
			defer parent.Close()
			const name = "gp-pg-standby-access-test"
			active := filepath.Join(path, name)
			retired := active + "-retired"
			if err := os.Mkdir(active, 0o700); err != nil {
				t.Fatal(err)
			}
			for _, file := range postgresStandbyAccessRetirementNames {
				if err := os.WriteFile(filepath.Join(active, file), []byte(file), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			// A separate volume directory can survive this primitive unchanged.
			seed := filepath.Join(path, "seed")
			if err := os.Mkdir(seed, 0o700); err != nil {
				t.Fatal(err)
			}
			stage, err := openPostgresReplicationSourceJournal(parent, name)
			if err != nil {
				t.Fatal(err)
			}
			defer stage.Close()
			uid, gid := uint32(os.Geteuid()), uint32(os.Getegid())
			storage, err := postgresReplicationSourceJournalIdentity(stage, uid, gid)
			if err != nil {
				t.Fatal(err)
			}
			at := time.Now().UTC()
			ctx := t.Context()
			grant := backingchange.PostgresReplicationStandbyAccessRetirementGrant{
				Revision: 25, RemovedRevision: 24, AdmittedAt: at,
				ExpiresAt: at.Add(backingchange.PostgresReplicationStandbyAccessRetirementWindow),
			}
			grant.Removed.Observation.AccessVolumePresent = mode != "never created volume"
			plan := postgresStandbyAccessRetirementPlan{
				active:  name,
				storage: storage,
				grant:   grant,
				uid:     uid,
				gid:     gid,
			}
			volume := grant.Removed.Observation.AccessVolumePresent
			removes := 0
			pass := func(context.Context) error { return nil }
			effects := postgresStandbyAccessRetirementEffects{
				readDocker: func(context.Context) (bool, error) { return volume, nil },
				removeVolume: func(context.Context) error {
					removes++
					volume = false
					return errors.New("lost Docker reply")
				},
				attest: pass, validateFiles: pass,
			}
			switch mode {
			case "volume still present", "interrupted reclaim", "foreign file":
				if err := plan.sealActive(ctx, parent, stage, pass); err != nil {
					t.Fatal(err)
				}
				plan.grant.Replay = true
			}
			if mode == "interrupted reclaim" || mode == "foreign file" {
				volume = false
				if err := os.Rename(active, retired); err != nil {
					t.Fatal(err)
				}
				file := filepath.Join(retired, postgresStandbyAccessRetirementNames[0])
				if mode == "foreign file" {
					foreign := filepath.Join(retired, "foreign")
					if err := os.WriteFile(foreign, []byte(postgresStandbyAccessRetirementNames[0]), 0o600); err != nil {
						t.Fatal(err)
					}
					if err := os.Rename(foreign, file); err != nil {
						t.Fatal(err)
					}
				} else if err := os.Remove(file); err != nil {
					t.Fatal(err)
				}
			}
			err = plan.retire(ctx, parent, effects)
			if mode == "volume still present" || mode == "foreign file" {
				if err == nil || removes != 0 {
					t.Fatalf("unsafe retirement or Docker replay: removals=%d, error=%v", removes, err)
				}
				return
			}
			wanted := 0
			if mode == "lost Docker reply" {
				wanted = 1
			}
			if err != nil || removes != wanted || plan.confirmAbsent(ctx, parent, effects) != nil {
				t.Fatalf("unexpected retirement: removals=%d, error=%v", removes, err)
			}
			if _, err := os.Stat(seed); err != nil {
				t.Fatalf("retirement touched Seed data: %v", err)
			}
		})
	}
}
