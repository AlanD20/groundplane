package pginstancebackup

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/runner"
)

func TestRetireRestoreVerifierChecksExactReadonlyHolder(t *testing.T) {
	for _, changed := range []string{"", "image", "mount", "argv", "network"} {
		t.Run("variant-"+changed, func(t *testing.T) {
			fixture := newRestoreFixture(t, "")
			request := fixture.request
			tools := testRelease()
			id := strings.Repeat("3", 64)
			tool := toolboxRequest{stage: request.Stage, phase: "verify", tool: "pg_verifybackup",
				arguments: []string{"--exit-on-error", clusterDirectory}}
			var observed restoreCandidateInspection
			observed.ID, observed.Name, observed.Image = id, "/"+tool.name(), tools.ImageID
			observed.Config.Image, observed.Config.User = tools.RepositoryDigest, "70:70"
			observed.Config.Entrypoint, observed.Config.Command = []string{
				tool.entrypoint(),
			}, slices.Clone(
				tool.arguments,
			)
			observed.Config.Labels = map[string]string{AttemptLabel: request.Stage.AttemptID}
			observed.HostConfig.NetworkMode, observed.HostConfig.ReadonlyRootfs = "none", true
			observed.HostConfig.CapDrop, observed.HostConfig.SecurityOpt = []string{
				"ALL",
			}, []string{
				"no-new-privileges",
			}
			observed.HostConfig.RestartPolicy.Name = "no"
			observed.State = toolCompletion{Status: "running", Running: true, StartedAt: time.Now().UTC()}
			mount := `[{"Type":"volume","Name":"` + request.Stage.VolumeName() + `","Destination":"` + stageDirectory + `","RW":false}]`
			if err := json.Unmarshal([]byte(mount), &observed.Mounts); err != nil {
				t.Fatal(err)
			}
			switch changed {
			case "image":
				observed.Image = "sha256:" + strings.Repeat("f", 64)
			case "mount":
				observed.Mounts[0].Writable = true
			case "argv":
				observed.Config.Command[0] = "--other-command"
			case "network":
				observed.HostConfig.NetworkMode = "bridge"
			}
			updated, removed := false, false
			fake := runner.NewFake()
			fake.RunFunc = func(_ context.Context, args runner.RunCmdOpts) (runner.Result, error) {
				command := args.Args[1:]
				last := command[len(command)-1]
				switch strings.Join(command[:2], " ") {
				case "container ls":
					if !slices.Contains(command, "--filter=name="+tool.name()) &&
						!slices.Contains(command, "--filter=id="+id) {
						t.Fatal("looked up a different holder")
					}
					if !removed {
						return runner.Result{Stdout: []byte(id)}, nil
					}
				case "volume inspect":
					if last != request.Stage.VolumeName() {
						t.Fatal("inspected a different stage")
					}
					return fixture.encodeVolume(), nil
				case "image inspect":
					if last != tools.RepositoryDigest {
						t.Fatal("inspected a different tools image")
					}
					return runner.Result{Stdout: []byte(tools.ImageID)}, nil
				case "container inspect":
					if last != id {
						t.Fatal("inspected a foreign container")
					}
					raw, err := json.Marshal(observed)
					return runner.Result{Stdout: raw}, err
				case "container stop":
					if last != id || updated {
						t.Fatal("stopped the wrong holder or stopped it twice")
					}
					updated = true
					observed.State.Running, observed.State.Status = false, "exited"
					observed.State.FinishedAt = observed.State.StartedAt.Add(time.Millisecond)
				case "container rm":
					if last != id || !updated || removed || slices.Contains(command, "--force") {
						t.Fatal("removed a different, running, or previously removed holder")
					}
					removed = true
				default:
					t.Fatalf("unexpected Docker call: %v", command)
				}
				return runner.Result{}, nil
			}
			executor := RestoreExecutor{runtime: *fixture.executor}
			executor.runtime.commands = fake
			err := executor.RetireRestoreVerifier(t.Context(), request, tools.RepositoryDigest)
			if (err == nil) != (changed == "") || removed != (changed == "") || updated != (changed == "") {
				t.Fatalf("stop=%t remove=%t err=%v", updated, removed, err)
			}
		})
	}
}
