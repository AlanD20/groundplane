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

func TestPostgresReplicationWALUndoRestoresOriginalInodeAndResumesJournalReclaim(t *testing.T) {
	for _, scenario := range []string{"complete", "claim lost", "staged", "partial tombstone", "substituted inode", "foreign contents"} {
		t.Run(scenario, func(t *testing.T) {
			parentPath := t.TempDir()
			parent, err := os.Open(parentPath)
			if err != nil {
				t.Fatal(err)
			}
			defer parent.Close()
			path := filepath.Join(parentPath, "pgdata")
			if err := os.Mkdir(path, 0o700); err != nil {
				t.Fatal(err)
			}
			dir, err := os.Open(path)
			if err != nil {
				t.Fatal(err)
			}
			defer dir.Close()
			uid, gid := uint32(os.Getuid()), uint32(os.Getgid())
			owner := postgresReplicationWALFileOwner{uid: uid, gid: gid, journalUID: uid, journalGID: gid}
			before := []byte("# exact prior auto.conf\n")
			activePath := filepath.Join(path, postgresReplicationAuto)
			if err := os.WriteFile(activePath, before, 0o640); err != nil {
				t.Fatal(err)
			}
			now := time.Now().UTC()
			const limit = 128 * postgresWALMiB
			install := backingchange.PostgresReplicationWALInstallGrant{Revision: 7, AdmittedAt: now.Add(-time.Second),
				ExpiresAt: now.Add(5 * time.Second)}
			plan := postgresReplicationWALFilePlan{
				AttemptID:     "fixture",
				GrantRevision: install.Revision,
				ProposedLimit: limit,
				PriorAuto: postgresReplicationFileSHA(
					before,
				),
				NextAuto: postgresReplicationFileSHA(postgresReplicationWALConfig(before, 128)),
			}
			if scenario == "staged" {
				calls := 0
				_, err := publishPostgresReplicationWALAt(
					t.Context(),
					dir,
					parent,
					plan,
					install,
					func(context.Context) error {
						calls++
						if calls > 1 {
							return errors.New("publication interrupted")
						}
						return nil
					},
					uid,
					gid,
					uid,
					gid,
				)
				if err == nil {
					t.Fatal("expected interrupted forward publication")
				}
			} else {
				_, err := publishPostgresReplicationWALAt(t.Context(), dir, parent, plan, install, confirmedWALUndoFixture, uid, gid, uid, gid)
				if err != nil {
					t.Fatal(err)
				}
			}
			pinned, err := inspectPostgresReplicationWALAt(dir, parent, plan, install, uid, gid, uid, gid)
			if err != nil {
				t.Fatal(err)
			}
			undo := backingchange.PostgresReplicationWALUndoGrant{ExpiresAt: now.Add(time.Minute),
				Observation: backingchange.PostgresReplicationWALRecoveryObservation{Custody: pinned}}
			if scenario == "claim lost" {
				err := restorePostgresReplicationWALAt(
					t.Context(),
					dir, parent,
					plan,
					install,
					undo,
					func(context.Context) error {
						return errors.New("claim lost")
					},
					owner,
				)
				actual, probeErr := inspectPostgresReplicationWALAt(dir, parent, plan, install, uid, gid, uid, gid)
				if err == nil || probeErr != nil || actual != pinned {
					t.Fatalf("lost claim changed files: %+v, %v, %v", actual, err, probeErr)
				}
				return
			}
			if scenario != "staged" {
				if err := restorePostgresReplicationWALAt(t.Context(), dir, parent, plan, install, undo, confirmedWALUndoFixture, owner); err != nil {
					t.Fatal(err)
				}
			}
			journal := filepath.Join(parentPath, plan.journalName())
			retired := journal + "-retired"
			switch scenario {
			case "partial tombstone":
				if err := os.Rename(journal, retired); err != nil {
					t.Fatal(err)
				}
				if err := os.Remove(filepath.Join(retired, postgresReplicationAuto)); err != nil {
					t.Fatal(err)
				}
				undo.Replay, undo.ExpiresAt = true, now.Add(-time.Second)
			case "substituted inode":
				if err := os.Rename(activePath, activePath+".retained"); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(activePath, before, 0o640); err != nil {
					t.Fatal(err)
				}
			case "foreign contents":
				if err := os.WriteFile(filepath.Join(journal, "foreign"), []byte("keep"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			err = reclaimPostgresReplicationWALAt(t.Context(), dir, parent, plan, undo, confirmedWALUndoFixture, owner)
			if scenario == "substituted inode" || scenario == "foreign contents" {
				if _, exists := os.Stat(journal); err == nil || exists != nil {
					t.Fatalf("foreign custody could reclaim journal: %v, %v", err, exists)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			actual, err := inspectPostgresReplicationWALAt(dir, parent, plan, install, uid, gid, uid, gid)
			if err != nil || actual.State != PostgresReplicationWALOriginal || actual.PriorFile != pinned.PriorFile {
				t.Fatalf("original WAL config was not conclusively restored: %+v, %v", actual, err)
			}
			if _, err := os.Stat(retired); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("private retired journal remains: %v", err)
			}
		})
	}
}

func confirmedWALUndoFixture(context.Context) error { return nil }
