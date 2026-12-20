package composehelper

import (
	"context"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestInterruptedPostgresWriterRecoveryDrainDispatchesOnlyApprovedBackendIdentities(t *testing.T) {
	pair, _ := replicationProofFixture(t)
	now := time.Now().UTC().Truncate(time.Microsecond)
	approved := []backingchange.PostgresReplicationWriterBackend{
		{PID: 20, StartedAt: now.Add(-time.Minute)},
		{PID: 25, StartedAt: now.Add(-time.Minute)},
	}
	reused := backingchange.PostgresReplicationWriterBackend{PID: 25, StartedAt: now.Add(-time.Second)}
	actor := workexecution.Identity{Executor: workexecution.Agent, Generation: 3}
	cases := []struct {
		name                                     string
		live                                     []backingchange.PostgresReplicationWriterBackend
		replay, expiry, blocked, remains, unsafe bool
		wantSignals, wantClosedChecks            int
		wantReceipt                              bool
	}{
		{name: "naturally closed subset", live: approved[1:], wantSignals: 1, wantReceipt: true},
		{name: "all writers already exited", wantReceipt: true},
		{name: "reused PID refused", live: []backingchange.PostgresReplicationWriterBackend{reused}},
		{name: "retained writer requires a later round", live: approved, remains: true, wantSignals: 1},
		{name: "prepared transaction refuses all signaling", live: approved, unsafe: true},
		{name: "replay returns positive empty census", replay: true, wantClosedChecks: 1, wantReceipt: true},
		{name: "replay refuses while a named backend survives", replay: true, blocked: true, wantClosedChecks: 1},
		{name: "expired grant never signals", expiry: true, live: approved, wantClosedChecks: 1},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			preflight := backingchange.PostgresReplicationWriterFenceRecoveryObservation{
				FenceRevision: 10, GrantRevision: 11, IsolationRevision: 12, State: backingchange.PostgresReplicationWriterIsolated,
				Source: pair.SourceFloor, Backends: approved, NoLocalWriters: true, NoPreparedTransactions: true,
				NoLogicalWriters: true, ObservedAt: now,
			}
			grant := backingchange.PostgresReplicationWriterRecoveryDrainGrant{
				Revision: 20, Actor: actor, Replay: tt.replay, Preflight: preflight, ExpiresAt: now.Add(time.Minute),
			}
			if tt.expiry {
				grant.ExpiresAt = now.Add(-time.Second)
			}
			var signals, closedChecks int
			effects := interruptedPostgresWriterRecoveryDrainEffects{
				observe: func(context.Context) (backingchange.PostgresReplicationWriterFenceRecoveryObservation, error) {
					current := preflight
					current.NoPreparedTransactions = !tt.unsafe
					if signals == 0 || tt.remains {
						current.Backends = tt.live
					} else {
						current.Backends = nil
					}
					return current, nil
				},
				confirmExpired: func(context.Context) error {
					closedChecks++
					if tt.blocked {
						return invalidReplicationProbe()
					}
					return nil
				},
				terminate: func(context.Context) error {
					signals++
					return invalidReplicationProbe() // Simulate a lost reply after dispatch.
				},
			}
			receipt, err := drainInterruptedPostgresReplicationWriters(t.Context(), grant, actor, effects)
			if (err == nil) != tt.wantReceipt || receipt.Observed.Drained() != tt.wantReceipt ||
				signals != tt.wantSignals || closedChecks != tt.wantClosedChecks {
				t.Fatalf(
					"unexpected result: receipt=%+v signals=%d expiry checks=%d error=%v",
					receipt,
					signals,
					closedChecks,
					err,
				)
			}
		})
	}
}
