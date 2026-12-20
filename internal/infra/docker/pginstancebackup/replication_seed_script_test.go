package pginstancebackup

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/runner"
)

func TestReplicationSeedScriptUsesRecordedSlotAndCreatesStandbyMarker(t *testing.T) {
	for _, changed := range []bool{false, true} {
		name := "same source"
		if changed {
			name = "source timeline changed"
		}
		t.Run(name, func(t *testing.T) {
			tools, stage := t.TempDir(), t.TempDir()
			resultTimeline := "3"
			if changed {
				resultTimeline = "4"
			}
			for name, stub := range map[string]string{
				"psql": `case "$*" in
    *IDENTIFY_SYSTEM) if [ -d "$STAGE/data" ]; then timeline="$AFTER_TIMELINE"; else timeline=3; fi
                     printf '867335|%s|0/64|\n' "$timeline" ;;
    *pg_tablespace*) printf 'ready\n' ;;
    *) exit 1 ;;
esac`,
				"pg_basebackup": `case " $* " in
    *" --slot=$EXPECTED_SLOT "*) ;;
    *) exit 1 ;;
esac
case "$*" in *"write-recovery-conf"*) exit 1 ;; esac
mkdir "$STAGE/data"
printf 'primary_conninfo=unapproved\n' > "$STAGE/data/postgresql.auto.conf"`,
				"fsync": `[ -f "$STAGE/data/standby.signal" ] && [ ! -s "$STAGE/data/postgresql.auto.conf" ]`,
			} {
				if err := os.WriteFile(filepath.Join(tools, name), []byte("#!/bin/sh -e\n"+stub+"\n"), 0o700); err != nil {
					t.Fatal(err)
				}
			}
			slot := "gp_r_" + strings.Repeat("a", 48)
			script := strings.NewReplacer(toolDirectory, tools, stageDirectory, stage, "/bin/fsync", filepath.Join(tools, "fsync")).
				Replace(replicationSeedScript)
			result, err := runner.New(nil).Run(t.Context(), runner.RunCmdOpts{
				Name: "/bin/sh", Args: []string{"-ec", script, "groundplane-pg16-replication-seed", slot, "867335", "3"},
				Env: []string{
					"PATH=/usr/bin:/bin",
					"STAGE=" + stage,
					"AFTER_TIMELINE=" + resultTimeline,
					"EXPECTED_SLOT=" + slot,
				},
				ReplaceEnv: true, Timeout: 5 * time.Second, CaptureLimitBytes: 16 * 1024,
			})
			if ok := err == nil && result.ExitCode == 0; ok == changed {
				t.Fatalf(
					"seed script accepted wrong lineage or rejected the same one: status=%d err=%v stderr=%s",
					result.ExitCode,
					err,
					result.Stderr,
				)
			}
			marker, err := os.Stat(filepath.Join(stage, "data", "standby.signal"))
			if changed {
				if !os.IsNotExist(err) {
					t.Fatal("changed physical lineage produced a verified standby marker")
				}
				return
			}
			if err != nil || marker.Size() != 0 || !marker.Mode().IsRegular() {
				t.Fatalf("successful seed did not create an empty standby marker: %+v %v", marker, err)
			}
		})
	}
}
