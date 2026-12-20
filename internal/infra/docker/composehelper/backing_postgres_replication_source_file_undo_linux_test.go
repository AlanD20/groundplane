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
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestPostgresProtectedSourceFileUndo(t *testing.T) {
	for _, mode := range []string{"original", "published", "interrupted", "foreign inode",
		"continued", "never entered", "continuation interrupted", "already restored", "continuation marker removed"} {
		t.Run(mode, func(t *testing.T) {
			path := t.TempDir()
			dir, err := os.Open(path)
			if err != nil {
				t.Fatal(err)
			}
			defer dir.Close()
			const name = "gp-replication-access-fixture"
			ctx := t.Context()
			uid, gid := uint32(os.Getuid()), uint32(os.Getgid())
			hba, auto := []byte("# previous hba\n"), []byte("# previous auto.conf\n")
			write := func(name string, content []byte) {
				t.Helper()
				if err := os.WriteFile(filepath.Join(path, name), content, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			write(postgresReplicationHBA, hba)
			write(postgresReplicationAuto, auto)
			staged := []PostgresReplicationAccessFile{
				{Name: postgresReplicationHBA, Mode: 0o600, Content: []byte("# approved hba\n")},
				{Name: postgresReplicationAuto, Mode: 0o600, Content: []byte("# approved auto.conf\n")},
				{Name: "source-ca.crt", Mode: 0o600, Content: []byte("public CA")},
				{Name: "server.crt", Mode: 0o600, Content: []byte("public cert")},
				{Name: "server.key", Mode: 0o600, Content: []byte("protected key")},
			}
			manifest, err := postgresReplicationSourceManifest(
				postgresReplicationFileSHA(hba),
				postgresReplicationFileSHA(auto),
				staged,
			)
			if err != nil {
				t.Fatal(err)
			}
			now := time.Now().UTC()
			install := backingchange.PostgresReplicationProtectedSourceInstallGrant{
				Revision: 11, AdmittedAt: now.Add(-time.Second), ExpiresAt: now.Add(time.Second),
			}
			intent := postgresReplicationSourceFileIntent{PriorHBA: manifest.PriorHBA, PriorAuto: manifest.PriorAuto,
				NextHBA: manifest.NextHBA, NextAuto: manifest.NextAuto, GrantRevision: install.Revision}
			if mode != "original" {
				if _, err := publishPostgresReplicationSourceAt(ctx, dir, name, intent, staged, install, uid, gid); err != nil {
					t.Fatal(err)
				}
			}
			before, err := inspectPostgresReplicationSourceAt(ctx, dir, name, intent, manifest, nil, install, uid, gid)
			if err != nil {
				t.Fatal(err)
			}
			actor := workexecution.Identity{Executor: workexecution.Agent, HostID: ids.New(ids.KindHost),
				AgentID: ids.New(ids.KindAgent), Generation: 2}
			undo := backingchange.PostgresReplicationProtectedSourceFileUndoGrant{
				Observation: backingchange.PostgresReplicationProtectedSourceRecoveryObservation{Files: before},
				Actor:       actor, Revision: 13, ObservationRevision: 12, AdmittedAt: now.Add(-time.Second), ExpiresAt: now.Add(5 * time.Second),
			}
			probe := func(grant backingchange.PostgresReplicationProtectedSourceFileUndoGrant, attest func(context.Context) error) error {
				_, err := restorePostgresReplicationSourceAt(
					ctx,
					dir,
					name,
					intent,
					manifest,
					install,
					grant,
					actor,
					attest,
					uid,
					gid,
				)
				return err
			}
			pass := func(context.Context) error { return nil }
			switch mode {
			case "continued",
				"never entered",
				"continuation interrupted",
				"already restored",
				"continuation marker removed":
				assertPostgresSourceUndoContinuation(
					t,
					mode,
					dir,
					name,
					intent,
					manifest,
					install,
					undo,
					actor,
					uid,
					gid,
				)
			case "foreign inode":
				write("foreign", staged[0].Content)
				if err := os.Rename(filepath.Join(path, "foreign"), filepath.Join(path, postgresReplicationHBA)); err != nil {
					t.Fatal(err)
				}
				if probe(undo, pass) == nil || !matchesPostgresReplicationSourceFile(dir, postgresReplicationAuto,
					manifest.NextAuto, before.Auto.Next, uid, gid) {
					t.Fatal("foreign HBA permitted rollback or moved auto.conf")
				}
			case "interrupted":
				stopped := errors.New("stop before HBA exchange")
				calls := 0
				if err := probe(undo, func(context.Context) error {
					calls++
					if calls == 3 {
						return stopped
					}
					return nil
				}); !errors.Is(err, stopped) {
					t.Fatalf("interruption did not happen between exchanges: %v", err)
				}
				undo.Replay = true
				if probe(undo, pass) == nil || !matchesPostgresReplicationSourceFile(dir,
					postgresReplicationHBA, manifest.NextHBA, before.HBA.Next, uid, gid) ||
					!matchesPostgresReplicationSourceFile(
						dir,
						postgresReplicationAuto,
						manifest.PriorAuto,
						before.Auto.Prior,
						uid,
						gid,
					) {
					t.Fatal("partial rollback replay changed files or reported completion")
				}
			default:
				if err := probe(undo, pass); err != nil {
					t.Fatal(err)
				}
				undo.Replay = true
				if err := probe(undo, pass); err != nil {
					t.Fatalf("completed rollback replay failed: %v", err)
				}
			}
		})
	}
}

func assertPostgresSourceUndoContinuation(
	t *testing.T,
	mode string,
	dir *os.File,
	name string,
	intent postgresReplicationSourceFileIntent,
	manifest backingchange.PostgresReplicationSourceFileManifest,
	install backingchange.PostgresReplicationProtectedSourceInstallGrant,
	undo backingchange.PostgresReplicationProtectedSourceFileUndoGrant,
	actor workexecution.Identity,
	uid, gid uint32,
) {
	t.Helper()
	now := time.Now().UTC()
	ctx := t.Context()
	pass := func(context.Context) error { return nil }
	undo.Replay = true
	undo.AdmittedAt = now.Add(-time.Minute)
	undo.ExpiresAt = now.Add(-30 * time.Second)
	journal, err := openPostgresReplicationSourceJournal(dir, name)
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Close()
	exchangeAuto := func() {
		t.Helper()
		pair := undo.Observation.Files.Auto
		if err := exchangePostgresReplicationConfig(dir, journal, postgresReplicationAuto, manifest.NextAuto, manifest.PriorAuto,
			PostgresReplicationSourceFilePair{Prior: pair.Next, Next: pair.Prior}, uid, gid); err != nil {
			t.Fatal(err)
		}
	}
	wantedState := PostgresReplicationSourcePublished
	wantMarker := false
	if mode == "continued" || mode == "already restored" {
		wantedState, wantMarker = PostgresReplicationSourceHBAActive, true
		marker := postgresReplicationSourceUndoIntent{InstallRevision: install.Revision, UndoRevision: undo.Revision,
			ObservationRevision: undo.ObservationRevision, Before: undo.Observation.Files, RecordedAt: undo.AdmittedAt}
		if err := writePostgresReplicationSourceRecord(journal, postgresReplicationSourceUndo, marker, uid, gid); err != nil {
			t.Fatal(err)
		}
		exchangeAuto()
	}
	if mode == "already restored" {
		wantedState = PostgresReplicationSourceStaged
		pair := undo.Observation.Files.HBA
		if err := exchangePostgresReplicationConfig(dir, journal, postgresReplicationHBA, manifest.NextHBA, manifest.PriorHBA,
			PostgresReplicationSourceFilePair{Prior: pair.Next, Next: pair.Prior}, uid, gid); err != nil {
			t.Fatal(err)
		}
	}
	if mode == "never entered" {
		exchangeAuto()
		if _, err := observePostgresReplicationSourceUndoAt(ctx, dir, name, intent, manifest, install, undo, nil, actor, pass, uid, gid); err == nil {
			t.Fatal("unmarked changed placement supplied a continuation observation")
		}
		pair := undo.Observation.Files.Auto
		if err := exchangePostgresReplicationConfig(dir, journal, postgresReplicationAuto, manifest.PriorAuto, manifest.NextAuto, pair, uid, gid); err != nil {
			t.Fatal(err)
		}
	}
	observed, err := observePostgresReplicationSourceUndoAt(
		ctx,
		dir,
		name,
		intent,
		manifest,
		install,
		undo,
		nil,
		actor,
		pass,
		uid,
		gid,
	)
	if err != nil || observed.Files.State != wantedState || observed.Marker.Valid() != wantMarker {
		t.Fatalf("unexpected first observation: %+v %v", observed, err)
	}
	grant := backingchange.PostgresReplicationProtectedSourceContinueUndoGrant{
		Revision:            15,
		ObservationRevision: 14,
		Actor:               actor,
		Observation:         observed,
		AdmittedAt:          time.Now().UTC(),
		ExpiresAt:           now.Add(5 * time.Second),
	}
	if mode == "continuation marker removed" {
		calls := 0
		removeMarker := func(context.Context) error {
			calls++
			if calls == 2 {
				err := os.Remove(filepath.Join(dir.Name(), name, postgresReplicationSourceContinuations,
					postgresSourceContinuationMarkerName(grant.Revision)))
				if err != nil {
					t.Fatal(err)
				}
			}
			return nil
		}
		_, err := continuePostgresReplicationSourceUndoAt(
			ctx,
			dir,
			name,
			intent,
			manifest,
			install,
			undo,
			grant,
			actor,
			removeMarker,
			uid,
			gid,
		)
		if err == nil || calls != 2 || !matchesPostgresReplicationSourceFile(dir, postgresReplicationAuto,
			manifest.NextAuto, observed.Files.Auto.Next, uid, gid) {
			t.Fatal("continuation changed auto.conf after losing the sealed marker")
		}
		return
	}
	if mode == "continuation interrupted" {
		// Record a historical continuation that stopped between its exchanges.
		grant.AdmittedAt = now.Add(-20 * time.Second)
		grant.ExpiresAt = now.Add(-10 * time.Second)
		grant.Observation.ObservedAt = grant.AdmittedAt
		if err := os.Mkdir(filepath.Join(dir.Name(), name, postgresReplicationSourceContinuations), 0o700); err != nil {
			t.Fatal(err)
		}
		markers, err := openPostgresSourceContinuationDirectory(journal)
		if err != nil {
			t.Fatal(err)
		}
		defer markers.Close()
		saved := postgresReplicationSourceContinuationIntent{
			Revision:            grant.Revision,
			ObservationRevision: grant.ObservationRevision,
			Before:              grant.Observation,
			RecordedAt:          grant.AdmittedAt,
		}
		if err := writePostgresReplicationSourceRecord(markers, postgresSourceContinuationMarkerName(grant.Revision), saved, uid, gid); err != nil {
			t.Fatal(err)
		}
		exchangeAuto()
		grant.Replay = true
		if _, err := continuePostgresReplicationSourceUndoAt(ctx, dir, name, intent, manifest, install, undo, grant, actor, pass, uid, gid); err == nil {
			t.Fatal("expired continuation replay completed an outstanding exchange")
		}
		second, err := observePostgresReplicationSourceUndoAt(
			ctx,
			dir,
			name,
			intent,
			manifest,
			install,
			undo,
			&grant,
			actor,
			pass,
			uid,
			gid,
		)
		if err != nil || second.Files.State != PostgresReplicationSourceHBAActive ||
			second.PreviousRevision != grant.Revision ||
			!second.Marker.Valid() {
			t.Fatalf("unexpected second observation: %+v %v", second, err)
		}
		grant = backingchange.PostgresReplicationProtectedSourceContinueUndoGrant{Revision: 17, ObservationRevision: 16,
			Actor: actor, Observation: second, AdmittedAt: time.Now().UTC(), ExpiresAt: now.Add(5 * time.Second)}
	}
	restored, err := continuePostgresReplicationSourceUndoAt(
		ctx,
		dir,
		name,
		intent,
		manifest,
		install,
		undo,
		grant,
		actor,
		pass,
		uid,
		gid,
	)
	if err != nil || restored.ValidateContinuation(undo, grant, actor) != nil {
		t.Fatalf("remaining exchanges did not complete: %+v %v", restored, err)
	}
	grant.Replay = true
	if _, err := continuePostgresReplicationSourceUndoAt(ctx, dir, name, intent, manifest, install, undo, grant, actor, pass, uid, gid); err != nil {
		t.Fatalf("completed continuation replay failed: %v", err)
	}
}
