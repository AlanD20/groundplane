package softwarepreparation

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/runner"
)

// Source builds place the large BuildKit state on the capacity-checked
// workspace filesystem. An interrupted builder setup must still remove only
// the exact labeled volume and never adopt a different owner or host path.
func TestBuilderVolumeOwnedPathAndInterruptedCleanup(t *testing.T) {
	commands := &builderVolumeRunner{failBuilderCreate: true}
	workspace := t.TempDir()
	operation, err := newDockerOperation(&Preparer{commands: commands}, workspace, "invalid-for-agent-cleanup")
	if err != nil {
		t.Fatal(err)
	}
	if err := operation.ensureBuilder(t.Context()); err == nil ||
		strings.Contains(err.Error(), "builder setup failed") {
		t.Fatalf("ensure builder error = %v", err)
	}
	wantDevice := filepath.Join(workspace, "buildkit-state")
	if commands.volume.Options["device"] != wantDevice ||
		commands.volume.Labels["com.groundplane.software-operation"] != operation.operationID {
		t.Fatalf("builder volume = %#v", commands.volume)
	}

	wantOwner := commands.volume.Labels["com.groundplane.software-operation"]
	for name, change := range map[string]func(){
		"device": func() { commands.volume.Options["device"] = "/root/not-owned" },
		"owner":  func() { commands.volume.Labels["com.groundplane.software-operation"] = "foreign" },
	} {
		t.Run(name, func(t *testing.T) {
			change()
			if err := operation.removeBuilderVolume(t.Context()); err == nil || commands.removed {
				t.Fatalf("foreign builder volume removal = %v, removed=%t", err, commands.removed)
			}
			commands.volume.Options["device"] = wantDevice
			commands.volume.Labels["com.groundplane.software-operation"] = wantOwner
		})
	}
	if err := operation.cleanupBuilder(t.Context()); err != nil || !commands.removed {
		t.Fatalf("interrupted cleanup = %v, removed=%t", err, commands.removed)
	}
}

// Buildx must actually attach the pre-created volume to its BuildKit state
// path. A naming change must fail before the source build can consume root.
func TestBuilderVolumeVerifiesBuildxMount(t *testing.T) {
	commands := &builderVolumeRunner{}
	workspace := t.TempDir()
	operation, err := newDockerOperation(&Preparer{commands: commands}, workspace, "mount-proof")
	if err != nil {
		t.Fatal(err)
	}
	commands.mountName = operation.builderVolume
	if err := operation.ensureBuilder(t.Context()); err != nil {
		t.Fatalf("ensure builder = %v", err)
	}
	commands.mountName = "foreign-state"
	if err := operation.verifyBuilderVolume(t.Context()); err == nil {
		t.Fatal("accepted foreign BuildKit state mount")
	}
}

// Recovery can remove the exact owned builder without launching Buildx again.
// Removing the builder must leave its volume available for a separate check.
func TestBuilderCleanupKeepsStateForOwnedRemoval(t *testing.T) {
	commands := &builderVolumeRunner{}
	workspace := t.TempDir()
	operation, err := newDockerOperation(&Preparer{commands: commands}, workspace, "cleanup-proof")
	if err != nil {
		t.Fatal(err)
	}
	commands.mountName = operation.builderVolume
	if err := operation.ensureBuilder(t.Context()); err != nil {
		t.Fatal(err)
	}
	commands.mountName = "foreign-state"
	if err := operation.cleanupBuilder(t.Context()); err == nil || !commands.builderExists || commands.removed {
		t.Fatalf("cleanup accepted a foreign mount: %v", err)
	}
	commands.mountName = operation.builderVolume
	if err := operation.cleanupBuilder(t.Context()); err != nil {
		t.Fatal(err)
	}
	if commands.builderExists || !commands.removed || !commands.volumePresentAtBuilderRemoval {
		t.Fatalf("cleanup builder-exists=%t removed=%t volume-at-container-rm=%t",
			commands.builderExists, commands.removed, commands.volumePresentAtBuilderRemoval)
	}
}

type builderVolumeRunner struct {
	volume                        volumeInspection
	removed                       bool
	failBuilderCreate             bool
	mountName                     string
	builderName                   string
	builderExists                 bool
	volumePresentAtBuilderRemoval bool
}

func (commands *builderVolumeRunner) Run(_ context.Context, opts runner.RunCmdOpts) (runner.Result, error) {
	args := dockerBuildxArgs(opts.Args)
	switch {
	case len(opts.Args) > 0 && opts.Args[0] == "volume" && slices.Contains(opts.Args, "create"):
		commands.volume = volumeInspection{
			Name: opts.Args[len(opts.Args)-1], Driver: "local",
			Labels: map[string]string{
				"com.groundplane.managed": "true",
				"com.groundplane.kind":    "software-build-state",
				"com.groundplane.software-operation": optionValue(
					opts.Args,
					"--label",
					"com.groundplane.software-operation=",
				),
			},
			Options: map[string]string{
				"type":   optionValue(opts.Args, "--opt", "type="),
				"o":      optionValue(opts.Args, "--opt", "o="),
				"device": optionValue(opts.Args, "--opt", "device="),
			},
		}
		return runner.Result{Stdout: []byte(commands.volume.Name)}, nil
	case slices.Equal(args[:min(len(args), 2)], []string{"buildx", "create"}):
		if commands.failBuilderCreate {
			return runner.Result{Stderr: []byte("builder setup failed"), ExitCode: 102}, nil
		}
		commands.builderName = argumentAfter(args, "--name")
		return runner.Result{}, nil
	case slices.Equal(args[:min(len(args), 2)], []string{"buildx", "inspect"}):
		commands.builderExists = true
		return runner.Result{}, nil
	case len(opts.Args) >= 2 && slices.Equal(opts.Args[:2], []string{"container", "inspect"}):
		encoded, err := json.Marshal([]containerMountInspection{{
			Type: "volume", Name: commands.mountName, Destination: "/var/lib/buildkit",
		}})
		return runner.Result{Stdout: encoded}, err
	case len(opts.Args) >= 2 && slices.Equal(opts.Args[:2], []string{"volume", "ls"}):
		if commands.removed || commands.volume.Name == "" {
			return runner.Result{}, nil
		}
		return runner.Result{Stdout: []byte(commands.volume.Name + "\n")}, nil
	case len(opts.Args) >= 2 && slices.Equal(opts.Args[:2], []string{"volume", "inspect"}):
		encoded, err := json.Marshal(commands.volume)
		return runner.Result{Stdout: encoded}, err
	case len(opts.Args) >= 2 && slices.Equal(opts.Args[:2], []string{"volume", "rm"}):
		commands.removed = true
		return runner.Result{}, nil
	case len(opts.Args) >= 2 && slices.Equal(opts.Args[:2], []string{"container", "ls"}):
		if commands.builderExists && slices.Contains(opts.Args, "name=^/buildx_buildkit_"+commands.builderName+"0$") {
			return runner.Result{Stdout: []byte(strings.Repeat("a", 64) + "\n")}, nil
		}
		return runner.Result{}, nil
	case slices.Equal(opts.Args, []string{"container", "rm", "--force", strings.Repeat("a", 64)}):
		commands.volumePresentAtBuilderRemoval = !commands.removed
		commands.builderExists = false
		return runner.Result{}, nil
	default:
		return runner.Result{}, fmt.Errorf("unexpected builder volume command: %v", opts.Args)
	}
}

func (commands *builderVolumeRunner) Stream(
	ctx context.Context, opts runner.RunCmdOpts, _ func(bool, string),
) (runner.Result, error) {
	return commands.Run(ctx, opts)
}

func dockerBuildxArgs(args []string) []string {
	for index, argument := range args {
		if argument == buildClientImage && index+1 < len(args) {
			return args[index+1:]
		}
	}
	return args
}

func optionValue(args []string, option, prefix string) string {
	for index := 0; index+1 < len(args); index++ {
		if args[index] == option && strings.HasPrefix(args[index+1], prefix) {
			return strings.TrimPrefix(args[index+1], prefix)
		}
	}
	return ""
}

func argumentAfter(args []string, option string) string {
	for index := 0; index+1 < len(args); index++ {
		if args[index] == option {
			return args[index+1]
		}
	}
	return ""
}
