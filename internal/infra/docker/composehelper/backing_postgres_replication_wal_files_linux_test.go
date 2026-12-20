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

func TestPostgresReplicationWALJournalRetainsOriginalInode(t *testing.T) {
	for _, interrupted := range []bool{false, true} {
		name := "published"
		if interrupted {
			name = "interrupted before exchange"
		}
		t.Run(name, func(t *testing.T) {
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
			priorBytes := []byte("# original auto.conf\n")
			const limit = 128 * postgresWALMiB
			nextBytes := postgresReplicationWALConfig(priorBytes, limit/postgresWALMiB)
			if err := os.WriteFile(filepath.Join(path, postgresReplicationAuto), priorBytes, 0o640); err != nil {
				t.Fatal(err)
			}
			now := time.Now().UTC()
			grant := backingchange.PostgresReplicationWALInstallGrant{
				Revision:   7,
				AdmittedAt: now.Add(-time.Second),
				ExpiresAt:  now.Add(5 * time.Second),
			}
			plan := postgresReplicationWALFilePlan{
				AttemptID:     "fixture",
				GrantRevision: grant.Revision,
				ProposedLimit: limit,
				PriorAuto:     postgresReplicationFileSHA(priorBytes),
				NextAuto:      postgresReplicationFileSHA(nextBytes),
			}
			original, err := inspectPostgresReplicationWALAt(dir, parent, plan, grant, uid, gid, uid, gid)
			if err != nil || original.State != PostgresReplicationWALOriginal {
				t.Fatalf("original auto.conf custody was not established: %+v, %v", original, err)
			}
			calls := 0
			confirm := func(context.Context) error {
				calls++
				if interrupted && calls == 2 {
					return errors.New("claim lost after journal sync")
				}
				return nil
			}
			published, err := publishPostgresReplicationWALAt(
				t.Context(),
				dir, parent,
				plan,
				grant,
				confirm,
				uid,
				gid,
				uid,
				gid,
			)
			actual, readErr := inspectPostgresReplicationWALAt(dir, parent, plan, grant, uid, gid, uid, gid)
			if readErr != nil || actual.PriorFile != original.PriorFile || !actual.NextFile.Valid() ||
				actual.PriorFile == actual.NextFile {
				t.Fatalf("journal did not retain exact file identities: %+v, %v", actual, readErr)
			}
			if interrupted {
				if err == nil || actual.State != PostgresReplicationWALStaged {
					t.Fatalf("interrupted exchange did not leave the original active: %+v, %v", actual, err)
				}
			} else if err != nil || published != actual || actual.State != PostgresReplicationWALPublished {
				t.Fatalf("publication did not reopen exact retained original: %+v, %v", actual, err)
			}
			if _, err := os.Lstat(filepath.Join(path, plan.journalName())); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("WAL journal must stay outside PGDATA: %v", err)
			}
			grant.Replay = true
			if _, err := publishPostgresReplicationWALAt(t.Context(), dir, parent, plan, grant, confirm, uid, gid, uid, gid); err == nil {
				t.Fatal("replay accepted an exchange")
			}
			active := filepath.Join(path, postgresReplicationAuto)
			if err := os.Rename(active, active+".renamed"); err != nil {
				t.Fatal(err)
			}
			replacement := nextBytes
			if interrupted {
				replacement = priorBytes
			}
			if err := os.WriteFile(active, replacement, 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := inspectPostgresReplicationWALAt(dir, parent, plan, grant, uid, gid, uid, gid); err == nil {
				t.Fatal("matching bytes at a substituted active inode were accepted")
			}
		})
	}
}
