//go:build linux

package composehelper

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
)

func TestPostgresReplicationSourcePublicationRetainsExactOriginalFiles(t *testing.T) {
	for _, mode := range []string{"complete", "changed original", "incomplete publication"} {
		t.Run(mode, func(t *testing.T) {
			path := t.TempDir()
			dir, err := os.Open(path)
			if err != nil {
				t.Fatal(err)
			}
			defer dir.Close()
			uid, gid := uint32(os.Getuid()), uint32(os.Getgid())
			hba, auto := []byte("# previous hba\n"), []byte("# previous auto.conf\n")
			staged := []PostgresReplicationAccessFile{
				{Name: postgresReplicationHBA, Mode: 0o600, Content: []byte("# approved hba\n")},
				{Name: postgresReplicationAuto, Mode: 0o600, Content: []byte("# approved auto.conf\n")},
				{Name: "source-ca.crt", Mode: 0o600, Content: []byte("public CA")},
				{Name: "server.crt", Mode: 0o600, Content: []byte("public cert")},
				{Name: "server.key", Mode: 0o600, Content: []byte("protected key")},
			}
			intent := postgresReplicationSourceFileIntent{
				PriorHBA:  postgresReplicationFileSHA(hba),
				PriorAuto: postgresReplicationFileSHA(auto),
				NextHBA: postgresReplicationFileSHA(
					staged[0].Content,
				),
				NextAuto: postgresReplicationFileSHA(staged[1].Content),
			}
			manifest, err := postgresReplicationSourceManifest(intent.PriorHBA, intent.PriorAuto, staged)
			if err != nil {
				t.Fatal(err)
			}
			if mode == "changed original" {
				auto = []byte("# different current auto.conf\n")
			}
			if err := os.WriteFile(filepath.Join(path, postgresReplicationHBA), hba, 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(path, postgresReplicationAuto), auto, 0o600); err != nil {
				t.Fatal(err)
			}
			at := time.Now().UTC()
			grant := backingchange.PostgresReplicationProtectedSourceInstallGrant{
				AdmittedAt: at.Add(-time.Second),
				ExpiresAt:  at.Add(time.Minute),
			}
			const name = "gp-replication-access-fixture"
			ctx := t.Context()
			original, originalErr := inspectPostgresReplicationSourceAt(
				ctx,
				dir,
				name,
				intent,
				manifest,
				nil,
				grant,
				uid,
				gid,
			)
			if mode != "changed original" &&
				(originalErr != nil || original.State != PostgresReplicationSourceOriginal ||
					!original.HBA.Prior.Valid() || !original.Auto.Prior.Valid()) {
				t.Fatalf("original source custody: %+v %v", original, originalErr)
			}
			if mode == "incomplete publication" {
				journal, err := createPostgresReplicationSourceJournal(dir, name, uid, gid)
				if err != nil {
					t.Fatal(err)
				}
				defer journal.Close()
				for _, file := range staged {
					if err := writePostgresReplicationStageFile(journal, file, uid, gid); err != nil {
						t.Fatal(err)
					}
				}
				if _, err := inspectPostgresReplicationSourceAt(ctx, dir, name, intent, manifest, nil, grant, uid, gid); err == nil {
					t.Fatal("an unsealed journal produced custody evidence")
				}
				sealed, err := sealPostgresReplicationSourceJournal(
					ctx,
					journal,
					intent,
					original,
					staged,
					grant,
					uid,
					gid,
				)
				if err != nil {
					t.Fatal(err)
				}
				if err := writePostgresReplicationSourceRecord(journal, postgresReplicationSourceIntent, sealed, uid, gid); err != nil {
					t.Fatal(err)
				}
				assertProtectedSourceFileCustody(
					t,
					dir,
					name,
					intent,
					manifest,
					grant,
					uid,
					gid,
					PostgresReplicationSourceStaged,
					sealed,
				)
				if err := exchangePostgresReplicationConfig(dir, journal, postgresReplicationHBA, intent.PriorHBA, intent.NextHBA, sealed.HBA, uid, gid); err != nil {
					t.Fatal(err)
				}
				assertProtectedSourceFileCustody(
					t,
					dir,
					name,
					intent,
					manifest,
					grant,
					uid,
					gid,
					PostgresReplicationSourceHBAActive,
					sealed,
				)
				if _, err := confirmPostgresReplicationSourceAt(ctx, dir, name, intent, staged, grant, uid, gid); err == nil {
					t.Fatal("a half-installed source produced a reload authorization")
				}
				if !matchesPostgresReplicationFileSHA(journal, postgresReplicationHBA, intent.PriorHBA, uid, gid) ||
					!matchesPostgresReplicationFileSHA(dir, postgresReplicationAuto, intent.PriorAuto, uid, gid) {
					t.Fatal("interruption lost either original active file")
				}
				if err := exchangePostgresReplicationConfig(dir, journal, postgresReplicationAuto, intent.PriorAuto, intent.NextAuto, sealed.Auto, uid, gid); err != nil {
					t.Fatal(err)
				}
				assertProtectedSourceFileCustody(
					t,
					dir,
					name,
					intent,
					manifest,
					grant,
					uid,
					gid,
					PostgresReplicationSourcePublished,
					sealed,
				)
				wrongTLS := manifest
				wrongTLS.TLSFiles[2] = postgresReplicationFileSHA([]byte("other key"))
				if _, err := inspectPostgresReplicationSourceAt(ctx, dir, name, intent, wrongTLS, nil, grant, uid, gid); err == nil {
					t.Fatal("accepted a different TLS key commitment")
				}
				activeAuto := filepath.Join(path, postgresReplicationAuto)
				if err := os.Chmod(activeAuto, 0o640); err != nil {
					t.Fatal(err)
				}
				if _, err := inspectPostgresReplicationSourceAt(ctx, dir, name, intent, manifest, nil, grant, uid, gid); err == nil {
					t.Fatal("accepted a proposed config that allowed group read")
				}
				if err := os.Chmod(activeAuto, 0o600); err != nil {
					t.Fatal(err)
				}
				replacement := filepath.Join(path, "replacement")
				if err := os.WriteFile(replacement, staged[1].Content, 0o600); err != nil {
					t.Fatal(err)
				}
				if err := os.Rename(replacement, filepath.Join(path, postgresReplicationAuto)); err != nil {
					t.Fatal(err)
				}
				if _, err := inspectPostgresReplicationSourceAt(ctx, dir, name, intent, manifest, nil, grant, uid, gid); err == nil {
					t.Fatal("accepted replacement inode with identical auto.conf bytes")
				}
				return
			}
			installedAt, err := publishPostgresReplicationSourceAt(ctx, dir, name, intent, staged, grant, uid, gid)
			if mode == "changed original" {
				if _, statErr := os.Stat(filepath.Join(path, name)); err == nil ||
					!errors.Is(statErr, os.ErrNotExist) ||
					!matchesPostgresReplicationFileSHA(
						dir,
						postgresReplicationAuto,
						postgresReplicationFileSHA(auto),
						uid,
						gid,
					) {
					t.Fatal("stale planned source changed the live configuration or created a journal")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			confirmed, err := confirmPostgresReplicationSourceAt(ctx, dir, name, intent, staged, grant, uid, gid)
			if err != nil || !confirmed.Equal(installedAt) {
				t.Fatalf("durable publication did not reopen: %v", err)
			}
			for _, prior := range []struct {
				name string
				raw  []byte
			}{{postgresReplicationHBA, hba}, {postgresReplicationAuto, auto}} {
				raw, err := os.ReadFile(filepath.Join(path, name, prior.name))
				if err != nil || !bytes.Equal(raw, prior.raw) {
					t.Fatalf("lost original %s: %v", prior.name, err)
				}
			}
			if _, err := publishPostgresReplicationSourceAt(ctx, dir, name, intent, staged, grant, uid, gid); err == nil {
				t.Fatal("published the same install grant twice")
			}
			if err := os.WriteFile(filepath.Join(path, postgresReplicationAuto), []byte("# changed after install\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := confirmPostgresReplicationSourceAt(ctx, dir, name, intent, staged, grant, uid, gid); err == nil {
				t.Fatal("accepted different live configuration on readback")
			}
		})
	}
}

func assertProtectedSourceFileCustody(
	t *testing.T,
	dir *os.File,
	name string,
	intent postgresReplicationSourceFileIntent,
	manifest backingchange.PostgresReplicationSourceFileManifest,
	grant backingchange.PostgresReplicationProtectedSourceInstallGrant,
	uid, gid uint32,
	state PostgresReplicationSourceFileState,
	sealed postgresReplicationSourceJournalIntent,
) {
	t.Helper()
	got, err := inspectPostgresReplicationSourceAt(t.Context(), dir, name, intent, manifest, nil, grant, uid, gid)
	if err != nil || got.State != state || got.Journal != sealed.Journal || got.HBA != sealed.HBA ||
		got.Auto != sealed.Auto ||
		got.TLSFiles != sealed.TLSFiles ||
		!got.StagedAt.Equal(sealed.StagedAt) ||
		!got.InstalledAt.IsZero() {
		t.Fatalf("stage custody %s: %+v %v", state, got, err)
	}
}
