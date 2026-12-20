package composehelper

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestInspectPostgresConsumedEnableRequiresCreatedRuntimePolicy(t *testing.T) {
	tests := []struct {
		name       string
		policy     string
		startedAt  string
		restarts   int
		maxRetries int
		want       bool
	}{
		{name: "disabled", policy: "no", want: true},
		{name: "never started with unless stopped", policy: "unless-stopped", want: true},
		{name: "always", policy: "always"},
		{name: "on failure", policy: "on-failure"},
		{name: "reported retry configuration", policy: "unless-stopped", maxRetries: 1},
		{name: "nonzero restart count", policy: "no", restarts: 1},
		{name: "started despite created label", policy: "unless-stopped", startedAt: "2026-01-02T03:04:05Z"},
		{name: "missing start evidence", policy: "unless-stopped", startedAt: "missing"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			id := strings.Repeat("a", 64)
			start := tt.startedAt
			if start == "" {
				start = "0001-01-01T00:00:00Z"
			}
			state := `{"Status":"created","Pid":0,"FinishedAt":"0001-01-01T00:00:00Z"`
			if start != "missing" {
				state += fmt.Sprintf(`,"StartedAt":%q`, start)
			}
			state += "}"
			docker := runner.NewFake()
			docker.RunFunc = func(_ context.Context, call runner.RunCmdOpts) (runner.Result, error) {
				if len(call.Args) != 5 || call.Args[0] != "container" || call.Args[1] != "inspect" ||
					call.Args[4] != id {
					t.Fatalf("unexpected command %v", call.Args)
				}
				return runner.Result{Stdout: fmt.Appendf(nil,
					`{"Id":%q,"State":%s,"RestartCount":%d,"Policy":{"Name":%q,"MaximumRetryCount":%d}}`,
					id, state, tt.restarts, tt.policy, tt.maxRetries)}, nil
			}
			policy, err := inspectPostgresConsumedEnablePolicy(t.Context(), docker, id)
			if (err == nil) != tt.want || tt.want && policy != tt.policy || !tt.want && policy != "" {
				t.Fatalf("policy=%q err=%v", policy, err)
			}
		})
	}
}

func TestInspectPostgresConsumedEnableRejectsCandidateBridgeMembership(t *testing.T) {
	id := strings.Repeat("a", 64)
	bridge := strings.Repeat("b", 64)
	spec := dormantPostgresSpec{
		network:  "gp_net_reviewed",
		project:  "project",
		artifact: &agentpb.ComposeArtifact{OwnerId: "environment"},
	}
	for _, member := range []string{strings.Repeat("c", 64), id} {
		docker := runner.NewFake()
		docker.RunFunc = func(_ context.Context, call runner.RunCmdOpts) (runner.Result, error) {
			if len(call.Args) != 5 || call.Args[0] != "network" || call.Args[1] != "inspect" {
				t.Fatalf("unexpected command %v", call.Args)
			}
			switch call.Args[4] {
			case spec.network:
				return runner.Result{Stdout: fmt.Appendf(nil, `{"Id":%q,"Name":%q,"Driver":"bridge","Labels":{
					"com.groundplane.managed":"true","com.groundplane.kind":"network","com.groundplane.project-id":"project",
					"com.groundplane.environment-id":"environment"}}`, bridge, spec.network)}, nil
			case bridge:
				return runner.Result{Stdout: fmt.Appendf(nil, `{"Id":%q,"Containers":{%q:{}}}`, bridge, member)}, nil
			default:
				t.Fatalf("unexpected network %q", call.Args[4])
				return runner.Result{}, nil
			}
		}
		err := inspectPostgresConsumedEnableNetwork(t.Context(), docker, spec, id)
		if (err != nil) != (member == id) {
			t.Fatalf("membership=%q err=%v", member, err)
		}
	}
}

func TestPostgresConsumedEnableFenceRequiresRetainedInodeAndCleanExit(t *testing.T) {
	started := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	finished := started.Add(time.Minute)
	data := backingchange.PostgresStorageIdentity{Device: 1, Inode: 2}
	id := strings.Repeat("a", 64)
	want := executionplan.PostgresOriginalRecoveryFence{
		ContainerID: id,
		StartedAt:   started,
		FinishedAt:  finished,
		Data:        data,
	}
	fence := backingfence.Observation{
		ContainerID:     id,
		Status:          backingfence.Exited,
		StartedAt:       started,
		FinishedAt:      finished,
		RestartDisabled: true,
	}

	if !matchesPostgresConsumedEnableFence(want, fence, data) {
		t.Fatal("exact clean predecessor and original storage refused")
	}
	if matchesPostgresConsumedEnableFence(want, fence, backingchange.PostgresStorageIdentity{Device: 1, Inode: 3}) {
		t.Fatal("substituted predecessor directory accepted")
	}
	fence.ExitCode = 1
	if matchesPostgresConsumedEnableFence(want, fence, data) {
		t.Fatal("unclean predecessor exit accepted")
	}
	fence.ExitCode, fence.RestartDisabled = 0, false
	if matchesPostgresConsumedEnableFence(want, fence, data) {
		t.Fatal("unfenced predecessor accepted")
	}
}
