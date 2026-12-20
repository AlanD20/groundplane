package pginstancebackup

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

func TestInterruptedSeedClassifiesOnlyExactAdmittedLifecycle(t *testing.T) {
	input := replicationSeedInterruptionFixture(t)
	admission, request := input.Admission, input.Request
	created := admission.Launch.ObservedAt.Add(-time.Millisecond)
	started := admission.RecordedAt.Add(time.Millisecond)
	tests := []struct {
		name  string
		state toolCompletion
		want  backingchange.PostgresReplicationSeedState
	}{
		{
			name:  "never started",
			state: toolCompletion{Status: "created"},
			want:  backingchange.PostgresReplicationSeedCreated,
		},
		{
			name:  "running",
			state: toolCompletion{Status: "running", Running: true, StartedAt: started},
			want:  backingchange.PostgresReplicationSeedRunning,
		},
		{name: "exited after deadline", state: toolCompletion{Status: "exited", ExitCode: 2, StartedAt: started,
			FinishedAt: request.Attempt.Deadline.Add(time.Second)}, want: backingchange.PostgresReplicationSeedExited},
		{
			name: "started before admission",
			state: toolCompletion{
				Status:    "running",
				Running:   true,
				StartedAt: admission.RecordedAt.Add(-time.Millisecond),
			},
		},
		{name: "paused", state: toolCompletion{Status: "running", Running: true, Paused: true, StartedAt: started}},
		{name: "exited without a finish", state: toolCompletion{Status: "exited", ExitCode: 2, StartedAt: started}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			helper := replicationSeedObservation{Launch: admission.Launch, CreatedAt: created,
				DockerState: test.state, State: replicationSeedWriterState(test.state, request.SlotReceipt.ObservedAt)}
			got, err := classifyInterruptedSeedHelper(request, admission, helper, time.Now().UTC())
			if (err != nil) != (test.want == "") || got.State != test.want ||
				test.want != "" && got.LaunchRevision != admission.Revision {
				t.Fatalf("seed lifecycle = %+v, error %v, want %q", got, err, test.want)
			}
			if test.want == backingchange.PostgresReplicationSeedExited &&
				(got.ExitCode == nil || *got.ExitCode != test.state.ExitCode) {
				t.Fatalf("exit status lost: %+v", got)
			}
			helper.Launch.StageStorage.Inode++
			got, err = classifyInterruptedSeedHelper(request, admission, helper, time.Now().UTC())
			if err == nil || got.State != "" {
				t.Fatalf("accepted another stage: %+v, error %v", got, err)
			}
		})
	}
}

func TestInterruptedSeedAbsenceRequiresBothNameAndKnownID(t *testing.T) {
	input := replicationSeedInterruptionFixture(t)
	admission := input.Admission
	name := replicationSeedToolName(input.Request)
	for _, renamed := range []bool{false, true} {
		var queries []string
		commands := replicationSeedObservationRunner(
			func(_ context.Context, options runner.RunCmdOpts) (runner.Result, error) {
				switch {
				case slices.Contains(options.Args, "--filter=name="+name):
					queries = append(queries, "name")
					return runner.Result{}, nil
				case slices.Contains(options.Args, "--filter=id="+admission.Launch.HelperContainerID):
					queries = append(queries, "id")
					if renamed {
						return runner.Result{Stdout: []byte(admission.Launch.HelperContainerID)}, nil
					}
					return runner.Result{}, nil
				default:
					t.Errorf("unexpected Docker action: %v", options.Args)
					return runner.Result{}, errors.New("unexpected Docker action")
				}
			},
		)
		executor, err := New(commands, input.Request.Tools)
		if err != nil {
			t.Fatal(err)
		}
		got, err := executor.observeInterruptedSeedDocker(t.Context(), input)
		if !slices.Equal(queries, []string{"name", "id"}) || renamed && (err == nil || got.State != "") ||
			!renamed && (err != nil || got.State != backingchange.PostgresReplicationSeedAbsent) {
			t.Fatalf("rename %t, queries %v, result %+v, error %v", renamed, queries, got, err)
		}
	}
}

type replicationSeedObservationRunner func(context.Context, runner.RunCmdOpts) (runner.Result, error)

func (run replicationSeedObservationRunner) Run(ctx context.Context, options runner.RunCmdOpts) (runner.Result, error) {
	return run(ctx, options)
}

func (replicationSeedObservationRunner) Stream(
	context.Context,
	runner.RunCmdOpts,
	func(bool, string),
) (runner.Result, error) {
	return runner.Result{}, errors.New("seed observation must not stream or wait on Docker")
}

func replicationSeedInterruptionFixture(t *testing.T) InterruptedPostgresReplicationSeedInput {
	t.Helper()
	from, launch := replicationSeedHelperRetirementFixture(t)
	request := from.Request
	request.Stage.TaskID, request.Stage.AttemptID = request.Attempt.TaskID, request.Attempt.ID
	request.SlotReceipt.ObservedAt = request.Attempt.AssignedAt.Add(100 * time.Millisecond)
	launch.ObservedAt = request.SlotReceipt.ObservedAt.Add(100 * time.Millisecond)
	return InterruptedPostgresReplicationSeedInput{Request: request, Actor: from.Actor, ConfirmClaim: from.ConfirmClaim,
		Admission: ReplicationSeedAdmission{Launch: launch, Revision: request.SlotReceiptRevision + 1,
			RecordedAt: launch.ObservedAt.Add(100 * time.Millisecond), Replay: true}}
}
