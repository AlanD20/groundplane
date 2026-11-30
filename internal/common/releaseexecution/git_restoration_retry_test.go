package releaseexecution

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

// A Git compensation Retry must retain the real first or repeated failure.
// Otherwise an unrelated Agent, fabricated failure, or skipped attempt could
// be used to inspect or mutate the original Host's captured runtime.
func TestGitRestorationRetryBindsExactInterruptedAttempt(t *testing.T) {
	at := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	ref := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)}
	host := workexecution.Identity{
		Executor: workexecution.Agent, HostID: ids.New(ids.KindHost), AgentID: ids.New(ids.KindAgent), Generation: 1,
	}
	source := workexecution.Attempt{
		ID: ids.New(ids.KindAttempt), TaskID: ids.New(ids.KindTask), WorkItemID: ids.New(ids.KindWorkItem),
		Number: 1, Executor: host, Direction: workexecution.Forward, Input: ref, AssignedAt: at,
		Deadline: at.Add(time.Minute), StartedAt: &at, FinishedAt: &at, Outcome: workexecution.Succeeded, Result: &ref,
	}
	edge := source
	edge.ID, edge.WorkItemID, edge.Executor.HostID = ids.New(
		ids.KindAttempt,
	), ids.New(
		ids.KindWorkItem,
	), ids.New(
		ids.KindHost,
	)
	for _, outcome := range []workexecution.Outcome{workexecution.Cancelled, workexecution.Superseded} {
		edge.Outcome = outcome
		if _, err := NewGitRestorationAuthority(ref, source, &edge, nil); err != nil {
			t.Fatalf("exact started edge receipt with %s was refused: %v", outcome, err)
		}
	}
	edge.Outcome = workexecution.Failed
	for _, outcome := range []workexecution.Outcome{workexecution.Cancelled, workexecution.Superseded} {
		stopped := source
		stopped.Outcome = outcome
		noStart := GitRestorationNoStart{
			TaskID: source.TaskID, WorkItemID: edge.WorkItemID, Outcome: outcome, Result: ref, SettledAt: at,
		}
		got, err := NewGitRestorationAuthority(ref, stopped, nil, &noStart)
		if err != nil || got.NoStart.Outcome != outcome {
			t.Fatalf("completed %s source with exact edge no-Start was refused: %v", outcome, err)
		}
		if _, err := NewGitRestorationAuthority(ref, stopped, &edge, nil); err == nil {
			t.Fatalf("completed %s source was admitted with a started edge", outcome)
		}
	}
	authority, err := NewGitRestorationAuthority(ref, source, &edge, nil)
	if err != nil {
		t.Fatal(err)
	}
	previous := source
	previous.ID, previous.WorkItemID, previous.Input.SHA256 = ids.New(
		ids.KindAttempt,
	), ids.New(
		ids.KindWorkItem,
	), strings.Repeat(
		"b",
		64,
	)
	previous.FinishedAt, previous.Outcome, previous.Result = nil, "", nil
	makeFailure := func(previous workexecution.Attempt) RestorationInterruption {
		t.Helper()
		at := previous.AssignedAt.Add(time.Second)
		failure := Failure{AttemptID: previous.ID, Input: previous.Input, Reason: ExecutionInterrupted, RecordedAt: at}
		_, result, err := EncodeFailure(previous, failure)
		if err != nil {
			t.Fatal(err)
		}
		previous.FinishedAt, previous.Outcome, previous.Result = &at, workexecution.Failed, &result
		return RestorationInterruption{Attempt: previous, Failure: failure}
	}
	for range 2 {
		failure := makeFailure(previous)
		current := previous
		current.ID, current.Direction, current.StartedAt = ids.New(ids.KindAttempt), workexecution.Recovery, nil
		current.Number++
		current.Executor.Generation++
		current.AssignedAt = *failure.Attempt.FinishedAt
		input := RecoveryInput{
			Input: Input{Attempt: current}, Forward: source, Git: authority, Interruption: &failure,
			Disposition: agentpb.WorkReleaseRecoveryDisposition_WORK_RELEASE_RECOVERY_DISPOSITION_RESTORE_CAPTURED,
		}
		if err := input.ValidateIdentity(); err != nil {
			t.Fatalf("exact native Retry %d was refused: %v", current.Number, err)
		}
		input.Input.Attempt.Executor.HostID = ids.New(ids.KindHost)
		if err := input.ValidateIdentity(); err == nil {
			t.Fatal("retry accepted a foreign Host")
		}
		input.Input.Attempt = current
		input.Input.Attempt.Number++
		if err := input.ValidateIdentity(); err == nil {
			t.Fatal("retry skipped a native attempt")
		}
		input.Input.Attempt = current
		input.Interruption.Failure.Reason = ExecutionFailed
		if err := input.ValidateIdentity(); err == nil {
			t.Fatal("retry accepted a fabricated failure result")
		}
		previous = current
	}
}
