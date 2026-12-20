package pginstancebackup

import (
	"context"
	"crypto/sha256"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/runner"
)

func TestRetireStoppedUnadoptedRestoreVerifiesControlAndNeverStops(t *testing.T) {
	for _, variant := range []string{"exact", "wrong digest", "running", "changed finish", "changed destination", "already removed", "lost Docker reply"} {
		t.Run(variant, func(t *testing.T) {
			fixture := newRestoreFixture(t, "")
			before, err := fixture.executor.PrepareRestoreCandidate(t.Context(), fixture.request, fixture.record)
			if err != nil {
				t.Fatal(err)
			}
			finished := before.StartedAt.Add(time.Second)
			if variant != "running" {
				fixture.state.Status, fixture.state.Running, fixture.state.FinishedAt = "exited", false, finished
			}
			if variant == "changed finish" {
				fixture.state.FinishedAt = finished.Add(time.Second)
			}
			fixture.candidateRetired = variant == "already removed"
			const cleanControl = "Database cluster state:               shut down\n"
			digest := sha256.Sum256([]byte(cleanControl))
			if variant == "wrong digest" {
				digest[0]++
			}
			commands := runner.NewFake()
			var deletes, control, checks int
			commands.RunFunc = func(ctx context.Context, options runner.RunCmdOpts) (runner.Result, error) {
				switch options.Args[2] {
				case "run":
					if !slices.Contains(options.Args, "--entrypoint=/usr/local/bin/pg_controldata") ||
						!slices.Contains(options.Args, "--read-only") {
						t.Fatal("unexpected runtime command during stopped-helper retirement")
					}
					control++
					return runner.Result{Stdout: []byte(cleanControl)}, nil
				case "rm":
					if checks != 1 || control != 1 || options.Args[len(options.Args)-1] != before.ContainerID ||
						slices.Contains(options.Args, "--force") {
						t.Fatal("removed a runtime without its exact clean stop, control and destination readback")
					}
					deletes++
					if variant == "lost Docker reply" {
						fixture.candidateRetired = true
						return runner.Result{}, errors.New("reply lost")
					}
				case "stop", "start":
					t.Fatal("stopped retirement tried to start or stop a database")
				}
				return fixture.run(ctx, options)
			}
			fixture.executor.commands = commands
			executor := &RestoreExecutor{runtime: *fixture.executor}
			err = executor.RetireStoppedUnadoptedRestoreCandidate(
				t.Context(),
				fixture.request,
				fixture.recorded,
				before.StartedAt,
				finished,
				digest,
				func(context.Context) error {
					checks++
					if variant == "changed destination" {
						return errors.New("the adopted path now exists")
					}
					return nil
				},
			)
			switch variant {
			case "exact", "lost Docker reply":
				if err != nil || deletes != 1 || !fixture.candidateRetired {
					t.Fatalf("expected exact stopped retirement: %v, removals %d", err, deletes)
				}
			case "already removed":
				if err != nil || deletes != 0 || control != 1 {
					t.Fatalf("already-removed replay ran a second effect or skipped storage proof: %v", err)
				}
			default:
				if err == nil || deletes != 0 || fixture.candidateRetired {
					t.Fatalf("unverified stopped helper was removed: %v, removals %d", err, deletes)
				}
			}
		})
	}
}
