package softwarepreparation

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/pkg/errs"
)

func TestAbsentWorkspaceDoesNotHideRetainedDockerResources(t *testing.T) {
	for _, retained := range []string{"volume", "client", "builder", "tag", ""} {
		t.Run("retained-"+retained, func(t *testing.T) {
			commands := runner.NewFake()
			operation := staleDockerOperation(
				&Preparer{commands: commands},
				filepath.Join(t.TempDir(), "missing"),
				"operation",
				ResolvedSource{Selection: SelectionAgent, SourceKind: SourceRef, ResolvedSHA: strings.Repeat("a", 40)},
			)
			commands.RunFunc = func(_ context.Context, opts runner.RunCmdOpts) (runner.Result, error) {
				switch opts.Args[0] + " " + opts.Args[1] {
				case "volume ls":
					if retained == "volume" {
						return runner.Result{Stdout: []byte(operation.builderVolume + "\n")}, nil
					}
				case "volume inspect":
					return runner.Result{Stdout: []byte(`{"Name":"` + operation.builderVolume + `"}`)}, nil
				case "container ls":
					client := slices.Contains(opts.Args, "name=^/"+operation.builder+"-client$")
					builder := slices.Contains(opts.Args, "name=^/buildx_buildkit_"+operation.builder+"0$")
					if retained == "client" && client || retained == "builder" && builder {
						return runner.Result{Stdout: []byte("retained container\n")}, nil
					}
				case "image ls":
					if retained == "tag" {
						return runner.Result{Stdout: []byte("retained image\n")}, nil
					}
				default:
					return runner.Result{}, fmt.Errorf("unexpected or mutating Docker command: %s", opts.Args[0])
				}
				return runner.Result{}, nil
			}
			err := operation.verifyAbsentBuildResources(t.Context())
			if retained == "" {
				if err != nil {
					t.Fatalf("verified absence did not permit cleanup: %v", err)
				}
			} else if !errors.Is(err, errs.New(errs.KindStateConflict, "")) {
				t.Fatalf("missing workspace concealed retained %s: %v", retained, err)
			}
		})
	}
}
