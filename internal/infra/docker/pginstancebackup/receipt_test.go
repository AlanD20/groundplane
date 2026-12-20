package pginstancebackup

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/runner"
)

// BAK-24: run the fixed writer script with controlled client processes. A
// changed postmaster or catalog observation must not commit a receipt, and a
// directory/file sync failure must not report successful capture.
func TestWriterCommitsReceiptOnlyForStableSource(t *testing.T) {
	for _, variant := range []struct {
		name         string
		changed      string
		syncFails    bool
		wantReceipt  bool
		wantComplete bool
	}{
		{name: "stable", wantReceipt: true, wantComplete: true},
		{name: "catalog changed", changed: strings.Replace(catalogFixtureLine(), strings.Repeat("d", 64), strings.Repeat("e", 64), 1)},
		{name: "postmaster restarted", changed: strings.Replace(catalogFixtureLine(), "1796515200.000000", "1796515201.000000", 1)},
		{name: "fsync failed", syncFails: true, wantReceipt: true},
	} {
		t.Run(variant.name, func(t *testing.T) {
			nativeTools := t.TempDir()
			stage := t.TempDir()
			tools := map[string]string{
				"psql": `if [ -d "$FIXTURE_STAGE/data" ] && [ -n "$FIXTURE_CHANGED" ]; then
    printf '%s\n' "$FIXTURE_CHANGED"
else
    printf '%s\n' "$FIXTURE_BASELINE"
fi`,
				"pg_basebackup": `if [ "${1:-}" = --version ]; then
    printf 'pg_basebackup (PostgreSQL) 16.11 (fixture)\n'
    exit 0
fi
mkdir "$FIXTURE_STAGE/data"`,
				"fsync": `[ "$1" = "$FIXTURE_STAGE/.groundplane-postgres16-observation.json" ]
[ "$2" = "$FIXTURE_STAGE" ]
[ -f "$1" ]
[ "$FIXTURE_SYNC_FAIL" != "yes" ]`,
			}
			for name, content := range tools {
				if err := os.WriteFile(filepath.Join(nativeTools, name), []byte("#!/bin/sh -e\n"+content+"\n"), 0o700); err != nil {
					t.Fatal(err)
				}
			}
			syncMode := "no"
			if variant.syncFails {
				syncMode = "yes"
			}
			script := strings.NewReplacer(toolDirectory, nativeTools, stageDirectory, stage, "/bin/fsync", filepath.Join(nativeTools, "fsync")).
				Replace(writerScript)
			result, err := runner.New(nil).Run(t.Context(), runner.RunCmdOpts{
				Name: "/bin/sh", Args: []string{"-ec", script, writerShellName, catalogFixtureLine(), "16.11"},
				Env: []string{
					"PATH=/usr/bin:/bin",
					"FIXTURE_STAGE=" + stage,
					"FIXTURE_BASELINE=" + catalogFixtureLine(),
					"FIXTURE_CHANGED=" + variant.changed,
					"FIXTURE_SYNC_FAIL=" + syncMode,
				}, ReplaceEnv: true,
				Timeout: 5 * time.Second, CaptureLimitBytes: 16 * 1024,
			})
			if (err == nil && result.ExitCode == 0) != variant.wantComplete {
				t.Fatalf("status=%d error=%v stderr=%s", result.ExitCode, err, result.Stderr)
			}
			file := filepath.Join(stage, CatalogReceiptName)
			info, err := os.Stat(file)
			if !variant.wantReceipt {
				if !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("unexpected receipt after failure: %v", err)
				}
				return
			}
			if err != nil || info.Mode().Perm() != 0o600 || info.Size() > catalogReceiptSize {
				t.Fatalf("receipt stamp is invalid: %+v %v", info, err)
			}
			content, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			evidence, err := parseCatalogReceipt(content)
			if err != nil || evidence.SourceServerVersion != "16.9" || evidence.BackupToolVersion != "16.11" {
				t.Fatalf("evidence=%+v err=%v", evidence, err)
			}
		})
	}
}
