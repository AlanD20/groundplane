package backingfence

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
)

func TestMySQLInterruptedFenceReadsOnlyCompletedAdmittedShutdown(t *testing.T) {
	fixture := newMySQLOriginalFenceFixture(t)
	want, err := fixture.fence(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	disabled := fixture.actions[backingchange.MySQLFenceDisableRestart]
	shutdown := fixture.actions[backingchange.MySQLFenceRequestShutdown]
	recovery := MySQLInterruptedFenceRecovery{Revision: shutdown.Revision + 1, GrantedAt: fixture.input.GrantedAt,
		DisableRestart: &disabled, Shutdown: &shutdown}
	runtime := mySQLOriginalFenceRuntime{inspect: fixture.inspect, readLog: fixture.readLog,
		disableRestart: func(context.Context) error { t.Fatal("readback changed restart policy"); return nil },
		stop:           func(context.Context) error { t.Fatal("readback dispatched another stop"); return nil },
	}
	deadline := fixture.observed.FinishedAt.Add(time.Second)
	checks := 0
	got, err := observeMySQLStoppedOriginal(t.Context(), fixture.input, recovery, deadline, runtime,
		func(context.Context) error { checks++; return nil })
	if err != nil || got != want || checks != 2 {
		t.Fatalf("readback differs from the original proven clean stop or failed to bracket the proof: %v", err)
	}
	for _, trial := range []struct {
		name string
		edit func(*mysqlOriginalFenceFixture, *MySQLInterruptedFenceRecovery)
	}{
		{"shutdown never admitted", func(_ *mysqlOriginalFenceFixture, recovery *MySQLInterruptedFenceRecovery) { recovery.Shutdown = nil }},
		{"restart exclusion never admitted", func(_ *mysqlOriginalFenceFixture, recovery *MySQLInterruptedFenceRecovery) {
			recovery.DisableRestart = nil
		}},
		{"shutdown outside original deadline", func(f *mysqlOriginalFenceFixture, _ *MySQLInterruptedFenceRecovery) {
			f.observed.FinishedAt = deadline
		}},
		{"shutdown admitted but still running", func(f *mysqlOriginalFenceFixture, _ *MySQLInterruptedFenceRecovery) {
			f.observed.Status = Running
		}},
		{"restart exclusion missing on host", func(f *mysqlOriginalFenceFixture, _ *MySQLInterruptedFenceRecovery) {
			f.observed.RestartDisabled = false
		}},
		{"another storage inode", func(f *mysqlOriginalFenceFixture, _ *MySQLInterruptedFenceRecovery) { f.storage.Inode++ }},
		{"log segment changed after admission", func(f *mysqlOriginalFenceFixture, _ *MySQLInterruptedFenceRecovery) {
			f.raw = strings.Replace(f.raw, "engine log", "stale log", 1)
		}},
		{"lease not after admitted shutdown", func(_ *mysqlOriginalFenceFixture, recovery *MySQLInterruptedFenceRecovery) {
			recovery.Revision = shutdown.Revision
		}},
	} {
		t.Run(trial.name, func(t *testing.T) {
			original, lease := *fixture, recovery
			trial.edit(&original, &lease)
			input := runtime
			input.inspect, input.readLog = original.inspect, original.readLog
			if proof, err := observeMySQLStoppedOriginal(t.Context(), original.input, lease, deadline, input,
				func(context.Context) error { return nil }); err == nil || proof != (backingchange.MySQLFencePresent{}) {
				t.Fatal("an unresolved original was treated as cleanly fenced")
			}
		})
	}
	changed := errors.New("candidate changed across the proof")
	checks = 0
	if _, err := observeMySQLStoppedOriginal(t.Context(), fixture.input, recovery, deadline, runtime, func(context.Context) error {
		checks++
		if checks == 2 {
			return changed
		}
		return nil
	}); !errors.Is(
		err,
		changed,
	) {
		t.Fatalf("the after-proof candidate check did not stop settlement: %v", err)
	}
}

func TestMySQLInterruptedFenceLeaseKeepsOriginalGrantWindow(t *testing.T) {
	start, at := mySQLCandidateStartFixture(t)
	input := start.FinalData.Fence
	replacement := input.Attempt.Executor
	replacement.Generation++
	late := input.Attempt.Deadline.Add(time.Minute)
	recovery := MySQLInterruptedFenceRecovery{Replacement: replacement, Revision: input.GrantRevision + 1,
		GrantedAt: at, AdmittedAt: late, ExpiresAt: late.Add(time.Minute)}
	if !recovery.validLease(input, late) {
		t.Fatal("an exact historic grant could not be inspected after the old deadline")
	}
	foreign := recovery
	foreign.GrantedAt = input.Attempt.Deadline
	if foreign.validLease(input, late) {
		t.Fatal("a grant outside the historic action window was accepted")
	}
	foreign = recovery
	foreign.Replacement.HostID = ids.New(ids.KindHost)
	if foreign.validLease(input, late) {
		t.Fatal("an Agent on another Host was allowed to read back the fence")
	}
	input.ReviewedConsumers = []executionplan.MySQLFenceConsumer{{AttachID: ids.New(ids.KindAttach)}}
	if recovery.validLease(input, late) {
		t.Fatal("a connected restore bypassed the adopted certificate check")
	}
}
