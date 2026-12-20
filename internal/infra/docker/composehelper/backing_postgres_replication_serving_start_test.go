package composehelper

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

func TestPostgresNativeReplicationServingStartChecksPromotedPrimaryLineage(t *testing.T) {
	const identifier = "7365051871061234567"
	start := StartedPostgresRestore{StartedAt: time.Now().UTC()}
	floor := postgres16protocol.ReplicationIdentity{SystemID: identifier, Timeline: 3, FlushLSN: "1/ABC0"}
	for _, trial := range []struct {
		name, primary, identity string
		ok                      bool
	}{
		{"exact promoted primary", "16.3|f|1/ABC1\n", identifier + "|3|1/ABC1|\n", true},
		{"recovery still active", "16.3|t|\n", "", false},
		{"foreign major version", "17.3|f|1/ABC1\n", "", false},
		{"newly initialized cluster", "16.3|f|1/ABC1\n", "7365051871061234568|3|1/ABC1|\n", false},
		{"different timeline", "16.3|f|1/ABC1\n", identifier + "|4|1/ABC1|\n", false},
		{"before accepted checkpoint", "16.3|f|1/ABBF\n", identifier + "|3|1/ABBF|\n", false},
	} {
		t.Run(trial.name, func(t *testing.T) {
			commands := runner.NewFake()
			commands.RunFunc = func(_ context.Context, invocation runner.RunCmdOpts) (runner.Result, error) {
				if invocation.Args[len(invocation.Args)-1] == "IDENTIFY_SYSTEM" {
					if trial.identity == "" {
						t.Fatal("an unhealthy candidate should not reach identity verification")
					}
					return runner.Result{Stdout: []byte(trial.identity)}, nil
				}
				return runner.Result{Stdout: []byte(trial.primary)}, nil
			}
			got, identity, err := verifyPostgresReplicationPrimary(
				t.Context(),
				commands,
				strings.Repeat("d", 64),
				floor,
				func(context.Context) (StartedPostgresRestore, error) { return start, nil },
			)
			if (err == nil) != trial.ok ||
				trial.ok && (got != start || identity.SystemID != identifier || identity.FlushLSN != "1/ABC1") {
				t.Fatalf("unexpected primary proof: %+v %+v %v", got, identity, err)
			}
		})
	}
}
