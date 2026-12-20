package composehelper

import (
	"strings"
	"testing"
)

func TestPostgresReplicationStandbyStorageAllowsOnlyItsExactDockerUsers(t *testing.T) {
	seed, standby, foreign := strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("c", 64)
	for _, tt := range []struct {
		name, rows, seed, candidate, state string
		accepted                           bool
	}{
		{name: "known seed before Create", rows: seed + "|exited\n", seed: seed, accepted: true},
		{name: "access mount before Create", accepted: true},
		{name: "created candidate", rows: seed + "|exited\n" + standby + "|created\n", seed: seed, candidate: standby, state: "created", accepted: true},
		{name: "started candidate", rows: standby + "|running\n", candidate: standby, state: "running", accepted: true},
		{name: "stopped candidate", rows: seed + "|exited\n" + standby + "|exited\n", seed: seed, candidate: standby, state: "exited", accepted: true},
		{name: "still running after shutdown", rows: standby + "|running\n", candidate: standby, state: "exited"},
		{name: "external writer", rows: seed + "|exited\n" + foreign + "|running\n", seed: seed},
		{name: "candidate missing access", candidate: standby},
		{name: "already running at Create", rows: standby + "|running\n", candidate: standby, state: "created"},
		{name: "duplicate seed readback", rows: seed + "|exited\n" + seed + "|exited\n", seed: seed},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if accepted := matchesPostgresReplicationVolumeConsumers(tt.rows, tt.seed, tt.candidate, tt.state); accepted != tt.accepted {
				t.Fatalf("unexpected volume custody outcome: %t", accepted)
			}
		})
	}
}
