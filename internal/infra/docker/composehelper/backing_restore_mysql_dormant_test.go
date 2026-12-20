package composehelper

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/runner"
)

func TestDormantMySQLRestoreCreateCannotStartOrRecreate(t *testing.T) {
	fixture, container, _ := dormantPostgresFixture()
	spec := dormantMySQLSpec{
		artifact: fixture.artifact,
		service:  fixture.service,
		image:    fixture.image,
		network:  fixture.network,
	}
	spec.service.ImageReference = "mysql@sha256:" + strings.Repeat("a", 64)
	created := false
	commands := runner.NewFake()
	commands.RunFunc = func(_ context.Context, options runner.RunCmdOpts) (runner.Result, error) {
		switch strings.Join(options.Args[:2], " ") {
		case "image inspect":
			return runner.Result{Stdout: []byte(spec.image + "\n")}, nil
		case "volume inspect":
			return dormantFixtureVolume(t, fixture, options.Args[len(options.Args)-1]), nil
		case "container ls":
			if !created {
				t.Fatal("lookup ran before dormant creation")
			}
			return runner.Result{Stdout: []byte(container.ID + "\n")}, nil
		}
		want := []string{
			"up",
			"--no-start",
			"--no-deps",
			"--no-build",
			"--pull",
			"never",
			"--no-recreate",
			"--",
			spec.service.ComposeName,
		}
		if created || len(options.Args) < len(want) || options.Args[0] != "compose" ||
			!slices.Equal(options.Args[len(options.Args)-len(want):], want) {
			t.Fatalf("MySQL dormant stage attempted an unexpected Docker command: %v", options.Args)
		}
		created = true
		return runner.Result{}, nil
	}
	containers, err := createDormantMySQLContainer(t.Context(), commands, spec)
	if err != nil || len(containers) != 1 || containers[0] != container.ID {
		t.Fatalf("MySQL dormant preparation did not return the exact unstarted container: %v", err)
	}
}
