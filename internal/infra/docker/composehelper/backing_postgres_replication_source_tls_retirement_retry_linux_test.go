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
	"golang.org/x/sys/unix"
)

func TestPostgresProtectedSourceTLSRetryRequiresUnsealedCustody(t *testing.T) {
	for _, mode := range []string{"unchanged", "changed before retry", "in flight", "sealed", "retired name present"} {
		t.Run(mode, func(t *testing.T) {
			path := t.TempDir()
			source, err := os.Open(path)
			if err != nil {
				t.Fatal(err)
			}
			defer source.Close()
			const name = "gp-replication-access-fixture"
			ctx := t.Context()
			attest := func(context.Context) error { return nil }
			plan, files, key := preparePostgresSourceTLSRetirement(t, source, name, "fresh retirement")
			journal, err := openPostgresReplicationSourceJournal(source, name)
			if err != nil {
				t.Fatal(err)
			}
			defer journal.Close()
			switch mode {
			case "in flight":
				if err := unix.Flock(int(journal.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
					t.Fatal(err)
				}
			case "sealed":
				if err := plan.seal(ctx, journal, files); err != nil {
					t.Fatal(err)
				}
			case "retired name present":
				if err := os.Mkdir(filepath.Join(path, name+"-retired"), 0o700); err != nil {
					t.Fatal(err)
				}
			}
			plan.grant.Replay = true
			plan.grant.ExpiresAt = time.Now().UTC().Add(-time.Second)
			observed, digest, err := plan.observeUnsealed(ctx, source, name, attest)
			if mode == "in flight" || mode == "sealed" || mode == "retired name present" {
				if err == nil {
					t.Fatal("retry observation accepted unproven custody")
				}
				return
			}
			if err != nil || observed.State != PostgresReplicationSourceStaged || digest == "" {
				t.Fatalf("unsealed observation failed: %+v %v", observed, err)
			}
			if _, err := os.Stat(filepath.Join(path, name, postgresReplicationSourceTLSRetirementMarker)); !errors.Is(
				err,
				os.ErrNotExist,
			) {
				t.Fatalf("read-only observation created a seal: %v", err)
			}
			retry := backingchange.PostgresReplicationProtectedSourceTLSRetirementRetryObservation{
				PreviousGrantRevision: plan.grant.Revision, Files: observed, JournalInventorySHA256: digest,
			}
			retryAt := time.Now().UTC()
			plan.grant.Replay = false
			plan.grant.Retry = &retry
			plan.grant.RetryRevision = plan.grant.Revision + 1
			plan.grant.Revision += 2
			plan.grant.AdmittedAt = retryAt
			plan.grant.ExpiresAt = retryAt.Add(backingchange.PostgresReplicationProtectedSourceTLSRetirementWindow)
			if mode == "changed before retry" {
				filename := filepath.Join(path, name, key.Name)
				for _, mode := range []os.FileMode{0o400, 0o600} {
					if err := os.Chmod(filename, mode); err != nil {
						t.Fatal(err)
					}
				}
			}
			err = plan.retire(ctx, source, name, attest)
			if mode == "changed before retry" {
				if err == nil || !plan.exactUnsealedJournal(source, journal, name) {
					t.Fatal("fresh grant reused stale inventory evidence")
				}
			} else if err != nil || plan.confirmAbsent(source, name) != nil {
				t.Fatalf("fresh grant did not retire the unchanged journal: %v", err)
			}
		})
	}
}
