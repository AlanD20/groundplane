package softwarepreparation

import (
	"context"
	"errors"
	"os/exec"
	"slices"
	"strings"
	"testing"

	commandrunner "github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestBuildxFailureReportsStageWithoutDockerOutput(t *testing.T) {
	for _, test := range []struct {
		name  string
		args  []string
		stage string
		cause error
	}{
		{name: "creation", args: []string{"buildx", "create"}, stage: "create builder", cause: &exec.ExitError{}},
		{name: "bootstrap", args: []string{"buildx", "inspect", "builder", "--bootstrap"}, stage: "start builder"},
	} {
		t.Run(test.name, func(t *testing.T) {
			const privateOutput = "Docker returned unexpected private output"
			commands := commandrunner.NewFake()
			commands.RunFunc = func(context.Context, commandrunner.RunCmdOpts) (commandrunner.Result, error) {
				return commandrunner.Result{Stderr: []byte(privateOutput), ExitCode: 125}, test.cause
			}
			operation := dockerOperation{preparer: &Preparer{commands: commands}}
			_, err := operation.run(t.Context(), commandTimeout, test.args...)
			var domain *errs.Error
			if !errors.As(err, &domain) || domain.Kind() != errs.KindRequestUnavailable {
				t.Fatalf("unexpected error: %v", err)
			}
			want := "Software preparation could not " + test.stage + " (Docker build client exited with status 125)."
			if domain.ToProblem().Detail != want || strings.Contains(err.Error(), privateOutput) {
				t.Fatalf("unsafe or incomplete diagnostic: %v", err)
			}
		})
	}
}

func TestBuildxClientRetainsExitUntilOwnedRemoval(t *testing.T) {
	commands := commandrunner.NewFake()
	operation := dockerOperation{
		preparer:    &Preparer{commands: commands},
		builder:     "owned-builder",
		operationID: "owned-operation",
	}
	identity := strings.Repeat("a", 64)
	created, removed := false, false
	commands.RunFunc = func(_ context.Context, options commandrunner.RunCmdOpts) (commandrunner.Result, error) {
		switch {
		case options.Args[0] == "run":
			if created || slices.Contains(options.Args, "--rm") {
				t.Fatalf("builder exit would not be retained: %v", options.Args)
			}
			created = true
			return commandrunner.Result{Stdout: []byte("build complete\n")}, nil
		case slices.Equal(options.Args[:2], []string{"container", "ls"}):
			if !created || removed ||
				!slices.Contains(options.Args, "label=com.groundplane.software-operation=owned-operation") ||
				!slices.Contains(options.Args, "name=^/owned-builder-client$") {
				t.Fatalf("cleanup queried an unconfirmed owner: %v", options.Args)
			}
			return commandrunner.Result{Stdout: []byte(identity + "\n")}, nil
		case slices.Equal(options.Args, []string{"container", "rm", "--force", identity}):
			removed = true
			return commandrunner.Result{}, nil
		default:
			t.Fatalf("unexpected Docker call: %v", options.Args)
			return commandrunner.Result{}, nil
		}
	}
	result, err := operation.run(t.Context(), commandTimeout, "buildx", "build")
	if err != nil || !removed || string(result.Stdout) != "build complete\n" {
		t.Fatalf("build exit and cleanup did not settle together: removed=%t, error=%v", removed, err)
	}
}
