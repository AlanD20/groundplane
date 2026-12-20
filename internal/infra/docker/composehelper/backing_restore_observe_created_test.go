package composehelper

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/runner"
)

func TestObserveExistingDormantPostgresDoesNotCreateAMissingContainer(t *testing.T) {
	request, observed := postgresDormantHelperFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	docker := runner.NewFake()
	occupied := false
	docker.RunFunc = func(_ context.Context, command runner.RunCmdOpts) (runner.Result, error) {
		if !slices.Equal(command.Args[:2], []string{"container", "ls"}) || !slices.Contains(command.Args, "--all") ||
			!slices.Contains(command.Args, "--filter=label=com.docker.compose.service=postgres") {
			t.Fatalf("unexpected operation while observing candidate membership: %v", command.Args)
		}
		if occupied {
			return runner.Result{Stdout: []byte(strings.ToLower(observed.ContainerID) + "\n")}, nil
		}
		return runner.Result{}, nil
	}
	if got, err := ObserveExistingDormantPostgresRestore(ctx, docker, request.Input); err == nil ||
		got != (DormantPostgresRestore{}) {
		t.Fatalf("a missing candidate yielded a dormant observation: %+v, %v", got, err)
	}
	if err := RequireNoDormantPostgresRestore(ctx, docker, request.Input); err != nil {
		t.Fatalf("an empty Compose scope could not be proven: %v", err)
	}
	occupied = true
	if err := RequireNoDormantPostgresRestore(ctx, docker, request.Input); err == nil {
		t.Fatal("an occupied Compose scope was reported empty")
	}
}
