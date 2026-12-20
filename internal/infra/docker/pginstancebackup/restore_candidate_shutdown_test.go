package pginstancebackup

import (
	"context"
	"crypto/sha256"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/runner"
)

func TestShutdownRestoreCandidateRequiresExactDockerAndDiskEvidence(t *testing.T) {
	for _, variant := range []string{"clean and replay", "forced termination", "new runtime", "recovery state", "CRC warning"} {
		t.Run(variant, func(t *testing.T) {
			fixture := newRestoreFixture(t, "")
			verified, err := fixture.executor.PrepareRestoreCandidate(t.Context(), fixture.request, fixture.record)
			if err != nil {
				t.Fatal(err)
			}
			const cleanControl = "Database cluster state:               shut down\n"
			commands := runner.NewFake()
			stops, reads := 0, 0
			commands.RunFunc = func(ctx context.Context, options runner.RunCmdOpts) (runner.Result, error) {
				args := options.Args[1:]
				switch strings.Join(args[:2], " ") {
				case "container stop":
					if args[len(args)-1] != verified.ContainerID || !slices.Contains(args, "--signal=SIGINT") {
						t.Fatal("stop does not bind the exact PostgreSQL postmaster")
					}
					stops++
					fixture.state.Status = "exited"
					fixture.state.Running = false
					fixture.state.FinishedAt = fixture.state.StartedAt.Add(time.Second)
					if variant == "forced termination" {
						fixture.state.ExitCode = 137
					}
					return runner.Result{}, nil
				case "container run":
					if !slices.Contains(args, "--entrypoint=/usr/local/bin/pg_controldata") ||
						!slices.Contains(args, fixture.request.ImageID) ||
						!slices.Contains(args, "--network=none") ||
						!slices.Contains(
							args,
							"--mount="+volumeMount(fixture.request.Stage.VolumeName(), restoreMountDirectory, true),
						) {
						t.Fatal("disk receipt read needs only the pinned image and isolated read-only stage")
					}
					reads++
					result := runner.Result{Stdout: []byte(cleanControl)}
					switch variant {
					case "recovery state":
						result.Stdout = []byte("Database cluster state:               shut down in recovery\n")
					case "CRC warning":
						result.Stderr = []byte("control-file CRC check failed\n")
					}
					return result, nil
				}
				return fixture.run(ctx, options)
			}
			fixture.executor.commands = commands
			if variant == "new runtime" {
				fixture.state.StartedAt = fixture.state.StartedAt.Add(time.Second)
			}
			proof, err := fixture.executor.ShutdownRestoreCandidate(
				t.Context(),
				fixture.request,
				fixture.recorded,
				verified,
			)
			if variant != "clean and replay" {
				if err == nil || variant == "new runtime" && stops != 0 ||
					variant == "forced termination" && reads != 0 {
					t.Fatalf("unsafe shutdown or disk evidence accepted: stops=%d reads=%d err=%v", stops, reads, err)
				}
				return
			}
			if err != nil || proof.Verified != verified || proof.ControlSHA256 != sha256.Sum256([]byte(cleanControl)) {
				t.Fatalf("expected the exact clean control receipt, got %+v err=%v", proof, err)
			}
			replay, err := fixture.executor.ShutdownRestoreCandidate(
				t.Context(),
				fixture.request,
				fixture.recorded,
				verified,
			)
			if err != nil || replay != proof || stops != 1 || reads != 2 {
				t.Fatalf(
					"shutdown replay changed the exact receipt or stopped twice: stops=%d reads=%d err=%v",
					stops,
					reads,
					err,
				)
			}
		})
	}
}
