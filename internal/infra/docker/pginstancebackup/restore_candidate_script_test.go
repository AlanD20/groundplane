package pginstancebackup

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/runner"
)

// BAK-22 / BAK-24: the actual launcher discards stale ALTER SYSTEM state and
// creates private local-only config, while a standby/archive recovery signal
// causes rejection before any staged edits.
func TestRestoreCandidateLauncherIsolatesArchivedStartupConfiguration(t *testing.T) {
	for _, unsafe := range []bool{false, true} {
		name := "standalone recovery"
		if unsafe {
			name = "archived standby state"
		}
		t.Run(name, func(t *testing.T) {
			data, config, tooling := t.TempDir(), t.TempDir(), t.TempDir()
			autoConfig := filepath.Join(data, "postgresql.auto.conf")
			inputs := map[string]string{
				filepath.Join(data, "PG_VERSION"): "16\n",
				autoConfig:                        "archive_command = 'untrusted'\n",
			}
			if unsafe {
				inputs[filepath.Join(data, "standby.signal")] = ""
			}
			for file, value := range inputs {
				if err := os.WriteFile(file, []byte(value), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			postgres := filepath.Join(tooling, "postgres")
			if err := os.WriteFile(postgres, []byte("#!/bin/sh\nprintf '%s\\n' \"$@\"\n"), 0o700); err != nil {
				t.Fatal(err)
			}
			script := strings.NewReplacer(restoreClusterPath, data, restoreSocketDirectory, config,
				"/usr/local/bin/postgres", postgres).Replace(restoreCandidateScript)
			result, err := runner.New(nil).Run(t.Context(), runner.RunCmdOpts{Name: "/bin/sh",
				Args: []string{"-ec", script, restoreProgram}, Timeout: 5 * time.Second, CaptureLimitBytes: 16 * 1024})
			if unsafe {
				if err == nil || result.ExitCode == 0 {
					t.Fatal("archived standby state was allowed to start")
				}
				if _, err := os.Stat(autoConfig); err != nil {
					t.Fatalf("rejected archive was mutated: %v", err)
				}
				return
			}
			if err != nil || result.ExitCode != 0 {
				t.Fatalf("start=%d error=%v stderr=%s", result.ExitCode, err, result.Stderr)
			}
			if _, err := os.Stat(autoConfig); !os.IsNotExist(err) {
				t.Fatalf("archived auto config remained: %v", err)
			}
			hba, err := os.ReadFile(filepath.Join(config, "pg_hba.conf"))
			if err != nil || string(hba) != "local all postgres peer\n" ||
				!strings.Contains(string(result.Stdout), "listen_addresses=\n") ||
				!strings.Contains(string(result.Stdout), "archive_mode=off\n") {
				t.Fatalf(
					"candidate did not start with the local-only managed config: %s %s %v",
					hba,
					result.Stdout,
					err,
				)
			}
		})
	}
}
