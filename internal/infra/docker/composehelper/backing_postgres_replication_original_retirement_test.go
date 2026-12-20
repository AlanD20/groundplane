package composehelper

import (
	"context"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
)

func TestPostgresReplicationOriginalRetirementReadbackRequiresCleanGrantedExit(t *testing.T) {
	now := time.Now().UTC()
	grant := executionplan.PostgresReplicationOriginalRetirementGrant{
		AdmittedAt: now.Add(-time.Minute),
		ExpiresAt:  now.Add(-time.Second),
		Replay:     true,
	}
	cases := []struct {
		name        string
		status      backingfence.Status
		restartOff  bool
		exitCode    int
		finishedAt  time.Time
		wantSuccess bool
	}{
		{
			name:        "lost reply with clean in-window exit",
			status:      backingfence.Exited,
			restartOff:  true,
			finishedAt:  now.Add(-time.Minute),
			wantSuccess: true,
		},
		{
			name:       "already stopped before admission",
			status:     backingfence.Exited,
			restartOff: true,
			finishedAt: now.Add(-2 * time.Minute),
		},
		{name: "finished at expiry", status: backingfence.Exited, restartOff: true, finishedAt: grant.ExpiresAt},
		{
			name:       "killed or crashed",
			status:     backingfence.Exited,
			restartOff: true,
			exitCode:   137,
			finishedAt: now.Add(-30 * time.Second),
		},
		{name: "restart policy still active", status: backingfence.Exited, finishedAt: now.Add(-30 * time.Second)},
		{name: "old runtime missing", status: backingfence.Absent},
		{name: "old runtime still running", status: backingfence.Running, restartOff: true},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			inspect := func(context.Context, backingchange.FenceTarget) (backingfence.Observation, error) {
				return backingfence.Observation{Status: tt.status, RestartDisabled: tt.restartOff,
					ExitCode: tt.exitCode, FinishedAt: tt.finishedAt}, nil
			}
			_, err := waitForPostgresReplicationOriginalExit(t.Context(), inspect, grant)
			if (err == nil) != tt.wantSuccess {
				t.Fatalf("unexpected retirement readback outcome: %v", err)
			}
		})
	}
}
