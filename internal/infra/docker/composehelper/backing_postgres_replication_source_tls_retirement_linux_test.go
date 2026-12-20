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

func TestPostgresProtectedSourceTLSRetirement(t *testing.T) {
	for _, mode := range []string{"original only", "fresh retirement", "interrupted reclaim",
		"missing claimed journal", "foreign inode", "unsealed replay", "continued rollback"} {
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
			plan, files, key := preparePostgresSourceTLSRetirement(t, source, name, mode)
			untouched := filepath.Join(path, "unrelated")
			if err := os.WriteFile(untouched, []byte("unrelated"), 0o600); err != nil {
				t.Fatal(err)
			}
			switch mode {
			case "interrupted reclaim", "foreign inode":
				journal, err := openPostgresReplicationSourceJournal(source, name)
				if err != nil {
					t.Fatal(err)
				}
				defer journal.Close()
				if err := plan.seal(ctx, journal, files); err != nil {
					t.Fatal(err)
				}
				retired := filepath.Join(path, name+"-retired")
				if err := os.Rename(filepath.Join(path, name), retired); err != nil {
					t.Fatal(err)
				}
				if mode == "foreign inode" {
					if err := os.WriteFile(filepath.Join(retired, "foreign"), key.Content, 0o600); err != nil {
						t.Fatal(err)
					}
					if err := os.Rename(filepath.Join(retired, "foreign"), filepath.Join(retired, key.Name)); err != nil {
						t.Fatal(err)
					}
				} else if err := os.Remove(filepath.Join(retired, key.Name)); err != nil {
					t.Fatal(err)
				}
				plan.grant.Replay = true
			case "unsealed replay":
				plan.grant.Replay = true
			case "missing claimed journal":
				if err := os.Rename(filepath.Join(path, name), filepath.Join(path, "unrelated-journal")); err != nil {
					t.Fatal(err)
				}
			}
			err = plan.retire(ctx, source, name, attest)
			if mode == "missing claimed journal" || mode == "foreign inode" || mode == "unsealed replay" {
				if err == nil {
					t.Fatal("retirement accepted unproven absence or foreign journal custody")
				}
				return
			}
			if err != nil || plan.confirmAbsent(source, name) != nil {
				t.Fatalf("retirement failed: %v", err)
			}
			plan.grant.Replay = true
			if err := plan.retire(ctx, source, name, attest); err != nil {
				t.Fatalf("retirement replay failed: %v", err)
			}
			if contents, err := os.ReadFile(untouched); err != nil || string(contents) != "unrelated" {
				t.Fatalf("retirement touched unrelated file: %q, %v", contents, err)
			}
			for _, child := range []string{name, name + "-retired"} {
				if _, err := os.Stat(filepath.Join(path, child)); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("retirement retained protected directory %q: %v", child, err)
				}
			}
		})
	}
}

func preparePostgresSourceTLSRetirement(t *testing.T, dir *os.File, name, mode string,
) (postgresSourceTLSRetirement, PostgresReplicationSourceFileCustody, PostgresReplicationAccessFile) {
	t.Helper()
	ctx := t.Context()
	owner, group := uint32(os.Getuid()), uint32(os.Getgid())
	hba, auto := []byte("# previous hba\n"), []byte("# previous auto.conf\n")
	staged := []PostgresReplicationAccessFile{
		{Name: postgresReplicationHBA, Mode: 0o600, Content: []byte("# approved hba\n")},
		{Name: postgresReplicationAuto, Mode: 0o600, Content: []byte("# approved auto.conf\n")},
		{Name: "source-ca.crt", Mode: 0o600, Content: []byte("public CA")},
		{Name: "server.crt", Mode: 0o600, Content: []byte("public cert")},
		{Name: "server.key", Mode: 0o600, Content: []byte("protected key")},
	}
	if err := os.WriteFile(filepath.Join(dir.Name(), postgresReplicationHBA), hba, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir.Name(), postgresReplicationAuto), auto, 0o600); err != nil {
		t.Fatal(err)
	}
	manifest, err := postgresReplicationSourceManifest(
		postgresReplicationFileSHA(hba),
		postgresReplicationFileSHA(auto),
		staged,
	)
	if err != nil {
		t.Fatal(err)
	}
	installAt := time.Now().UTC()
	install := backingchange.PostgresReplicationProtectedSourceInstallGrant{
		Revision: 11, AdmittedAt: installAt, ExpiresAt: installAt.Add(backingchange.PostgresReplicationProtectedSourceInstallWindow),
	}
	intent := postgresReplicationSourceFileIntent{PriorHBA: manifest.PriorHBA, PriorAuto: manifest.PriorAuto,
		NextHBA: manifest.NextHBA, NextAuto: manifest.NextAuto, GrantRevision: install.Revision}
	if mode != "original only" {
		if _, err := publishPostgresReplicationSourceAt(ctx, dir, name, intent, staged, install, owner, group); err != nil {
			t.Fatal(err)
		}
	}
	files, err := inspectPostgresReplicationSourceAt(ctx, dir, name, intent, manifest, nil, install, owner, group)
	if err != nil {
		t.Fatal(err)
	}
	actor := workexecution.Identity{Executor: workexecution.Agent, HostID: ids.New(ids.KindHost),
		AgentID: ids.New(ids.KindAgent), Generation: 2}
	undoAt := time.Now().UTC()
	undo := backingchange.PostgresReplicationProtectedSourceFileUndoGrant{
		Observation: backingchange.PostgresReplicationProtectedSourceRecoveryObservation{Files: files},
		Actor:       actor, Revision: 13, ObservationRevision: 12, AdmittedAt: undoAt,
		ExpiresAt: undoAt.Add(backingchange.PostgresReplicationProtectedSourceFileUndoWindow),
	}
	attest := func(context.Context) error { return nil }
	var restored backingchange.PostgresReplicationProtectedSourceFilesRestored
	var continuation *backingchange.PostgresReplicationProtectedSourceContinueUndoGrant
	if mode == "continued rollback" {
		undo.Replay = true
		undo.AdmittedAt = undoAt.Add(-time.Minute)
		undo.ExpiresAt = undoAt.Add(-30 * time.Second)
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
			attest,
			owner,
			group,
		)
		if err != nil {
			t.Fatal(err)
		}
		continuationAt := time.Now().UTC()
		continuation = &backingchange.PostgresReplicationProtectedSourceContinueUndoGrant{
			Revision:            15,
			ObservationRevision: 14,
			Actor:               actor,
			Observation:         observed,
			AdmittedAt:          continuationAt,
			ExpiresAt:           continuationAt.Add(backingchange.PostgresReplicationProtectedSourceFileUndoWindow),
		}
		restored, err = continuePostgresReplicationSourceUndoAt(
			ctx,
			dir,
			name,
			intent,
			manifest,
			install,
			undo,
			*continuation,
			actor,
			attest,
			owner,
			group,
		)
		if err != nil {
			t.Fatal(err)
		}
	} else {
		restored, err = restorePostgresReplicationSourceAt(ctx, dir, name, intent, manifest, install, undo, actor, attest, owner, group)
		if err != nil {
			t.Fatal(err)
		}
	}
	input := PostgresReplicationSourceTLSRetirementInput{
		PostgresReplicationProtectedSourceReloadInput: PostgresReplicationProtectedSourceReloadInput{
			Install: install, Manifest: manifest, FileUndo: undo, Continuation: continuation,
		},
		Reload: backingchange.PostgresReplicationProtectedSourceReloadGrant{FilesRestored: restored},
	}
	retireAt := time.Now().UTC()
	grant := backingchange.PostgresReplicationProtectedSourceTLSRetirementGrant{
		Actor: actor, RoleRetiredRevision: 22, Revision: 23, AdmittedAt: retireAt,
		ExpiresAt: retireAt.Add(backingchange.PostgresReplicationProtectedSourceTLSRetirementWindow),
	}
	return postgresSourceTLSRetirement{
		intent: intent,
		input:  input,
		grant:  grant,
		uid:    owner,
		gid:    group,
	}, files, staged[4]
}
