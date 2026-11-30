package publicingressoperator

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/ingressexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestGitPruneContinuationRequiresExactRecordedStagedRecovery(t *testing.T) {
	state, staged, _ := gitStagedRestorationFixture(t)
	plan := ingressexecution.RestoredPrivateEdgePrunePlan{HostID: state.HostID, TaskID: state.GitRefresh.TaskID,
		Capture: ingressexecution.RestoredPrivateEdgePrune{Source: *staged.Receipt, Observed: *staged.PrivateEdge}}
	at := time.Now().UTC().Truncate(time.Second)
	input := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("1", 64)}
	item := workexecution.Item{ID: ids.New(ids.KindWorkItem), TaskID: plan.TaskID, Input: &input,
		Placement: workexecution.Placement{Executor: workexecution.Agent, HostID: plan.HostID}}
	attempt := workexecution.Attempt{ID: ids.New(ids.KindAttempt), TaskID: item.TaskID, WorkItemID: item.ID,
		Direction: workexecution.Recovery, Number: 2, Input: input, Outcome: workexecution.Failed,
		Executor: workexecution.Identity{Executor: workexecution.Agent, HostID: plan.HostID, Generation: 1,
			AgentID: ids.New(ids.KindAgent)},
		AssignedAt: at.Add(
			-time.Second,
		), StartedAt: &at, FinishedAt: &at, Deadline: at.Add(time.Minute), Result: &input}
	proof := ingressexecution.Report{Result: ingressexecution.RestoredPrivateEdgeStaged,
		Receipt: staged.Receipt, PrivateEdge: staged.PrivateEdge}
	evidence, err := ingressexecution.ResultReference(attempt, proof)
	if err != nil {
		t.Fatal(err)
	}
	attempt.Result, item.CleanupResult = &evidence, &evidence
	if staged, err := matchesGitPruneRetryResult(item, attempt, plan); err != nil || !staged {
		t.Fatalf("exact staged Recovery did not admit explicit continuation: %v", err)
	}
	noStart := attempt
	noStart.StartedAt = nil
	if staged, err := matchesGitPruneRetryResult(item, noStart, plan); err == nil || staged {
		t.Fatal("a Recovery that never started authorized a write")
	}
	other := attempt
	other.Executor.HostID = ids.New(ids.KindHost)
	if staged, err := matchesGitPruneRetryResult(item, other, plan); err == nil || staged {
		t.Fatal("another Host's receipt authorized a write")
	}
	changed := plan
	changed.Capture.Observed.Digest = "sha256:" + strings.Repeat("c", 64)
	if staged, err := matchesGitPruneRetryResult(item, attempt, changed); err == nil || staged {
		t.Fatal("a different sealed manifest authorized a write")
	}
	unknown, err := gitPruneUncertainReference(attempt)
	if err != nil {
		t.Fatal(err)
	}
	attempt.Result, item.CleanupResult = &unknown, &unknown
	if staged, err := matchesGitPruneRetryResult(item, attempt, plan); err != nil || staged {
		t.Fatalf("uncertain Recovery must remain observation-only: %v", err)
	}
}
