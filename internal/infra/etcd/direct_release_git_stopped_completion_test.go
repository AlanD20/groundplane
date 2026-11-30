package etcd

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/releaseexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	domain "github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releases"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releasework"
	"github.com/AlanD20/groundplane/internal/infra/etcd/runtimeconfiguration"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestGitStoppedReleaseRequiresActualCompletionPublication(t *testing.T) {
	store := &releaseLogMemoryStore{memoryHierarchyStore: newMemoryHierarchyStore()}
	ledger := &ReleaseLedger{store: store}
	mutation := func(key, kind string, value any) keyvalue.Mutation {
		t.Helper()
		raw, err := recordcodec.Encode(kind, value)
		if err != nil {
			t.Fatal(err)
		}
		return keyvalue.Mutation{Type: keyvalue.MutationPut, Key: key, Value: raw}
	}
	put := func(mutations ...keyvalue.Mutation) int64 {
		t.Helper()
		result, err := store.Transact(t.Context(), nil, mutations)
		if err != nil || !result.Succeeded {
			t.Fatalf("persisting native Release evidence: %#v %v", result, err)
		}
		return result.Revision
	}
	at := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	identity := workexecution.Identity{
		Executor: workexecution.Agent, HostID: ids.New(ids.KindHost), AgentID: ids.New(ids.KindAgent), Generation: 1,
	}
	placement := workexecution.Placement{Executor: workexecution.Agent, HostID: identity.HostID}
	ref := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)}
	active := workexecution.Attempt{
		ID: ids.New(ids.KindAttempt), TaskID: ids.New(ids.KindTask), WorkItemID: ids.New(ids.KindWorkItem),
		Number: 1, Executor: identity, Direction: workexecution.Forward, Input: ref, AssignedAt: at,
		Deadline: at.Add(time.Minute), StartedAt: &at,
	}
	summaryAt := at.Add(3 * time.Second)
	progress := releaseexecution.Progress{
		AttemptID: active.ID, Sequence: 6, Phase: releaseexecution.Complete, UpdatedAt: at.Add(time.Second),
	}
	report := releaseexecution.CheckpointReport{Sequence: 8, StageID: ids.New(ids.KindStep), Progress: progress}
	checkpoint, err := report.Checkpoint(active)
	if err != nil {
		t.Fatal(err)
	}
	serving := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("b", 64)}
	cursor := releasework.Record{
		TaskID: active.TaskID, WorkItemID: active.WorkItemID, Input: active.Input, Progress: progress,
		CheckpointSequence: report.Sequence, StageID: report.StageID,
		Serving: &releasework.ServingProofReference{Evidence: serving},
	}
	intent := domain.Intent{ID: ids.New(ids.KindDeployment), ServiceID: ids.New(ids.KindService)}
	request := DirectReleasePreparation{
		Intent: intent, Configuration: runtimeconfiguration.WorkCapture{Placement: placement},
		Remote: &DirectReleaseRemoteSource{Executor: identity},
	}
	task := workexecution.Task{
		ID: active.TaskID, Stop: &workexecution.StopRequest{Outcome: workexecution.Cancelled, RequestedAt: at},
	}
	running := workexecution.Item{
		ID: active.WorkItemID, TaskID: active.TaskID, Operation: workexecution.Release,
		TargetID: intent.ServiceID, Placement: placement, Claims: []workexecution.Claim{{ScopeID: intent.ServiceID}},
		Phase: workexecution.Running, Cleanup: workexecution.CleanupNone, Input: &ref,
		ActiveAttemptID: active.ID, AttemptNumber: 1, CreatedAt: at, UpdatedAt: at, Deadline: active.Deadline,
	}
	item, attempt, err := workexecution.Finish(running, active, workexecution.Completion{
		Outcome: task.Stop.Outcome, Evidence: checkpoint.Evidence, EffectsSettled: true,
	}, summaryAt)
	if err != nil {
		t.Fatal(err)
	}
	view := workqueue.View{
		Task: workqueue.TaskSnapshot{Task: task}, Item: workqueue.ItemSnapshot{Item: item},
	}
	snapshot := workqueue.AttemptSnapshot{Attempt: attempt}
	if !matchesGitReleaseRestorationForward(view, attempt, request, true) ||
		matchesGitReleaseRestorationForward(view, attempt, request, false) {
		t.Fatal("a stopped completed source must require an edge that never started")
	}
	checkpointRow := mutation(workqueue.CheckpointKey(active.ID), "execution_checkpoint", checkpoint)
	cursorRow := mutation(releasework.ProgressKey(active.ID), "release-work-progress", cursor)
	cursorRevision := put(checkpointRow, cursorRow)
	view.ReadRevision = cursorRevision
	if _, complete, err := ledger.readGitStoppedReleaseCompletion(t.Context(), view, snapshot, request); err != nil ||
		complete {
		t.Fatalf("completed cursor alone claimed a candidate publication: %t %v", complete, err)
	}
	terminal := domain.TerminalSummary{
		ReleaseID: intent.ID, FinalServingReleaseID: intent.ID, Outcome: domain.StateCompleted, CompletedAt: summaryAt,
		AttemptIDs: []string{active.ID}, EffectDigests: []string{serving.SHA256},
	}
	summaryKey := releases.ReleaseTerminalKey(intent.ID)
	summaryRow := mutation(summaryKey, "release-terminal-summary", terminal)
	attemptValue, err := workqueue.EncodeAttempt(attempt)
	if err != nil {
		t.Fatal(err)
	}
	itemValue, err := workqueue.EncodeItem(item)
	if err != nil {
		t.Fatal(err)
	}
	terminalRevision := put(summaryRow,
		keyvalue.Mutation{Type: keyvalue.MutationPut, Key: workqueue.ItemKey(item.ID), Value: itemValue},
		keyvalue.Mutation{Type: keyvalue.MutationPut, Key: workqueue.AttemptKey(active.ID), Value: attemptValue},
	)
	view.ReadRevision, view.Item.Revision, snapshot.Revision = terminalRevision, terminalRevision, terminalRevision
	guards, complete, err := ledger.readGitStoppedReleaseCompletion(t.Context(), view, snapshot, request)
	if err != nil || !complete || len(guards) != 3 || guards[0].ModRevision != terminalRevision ||
		guards[1].ModRevision != cursorRevision || guards[2].ModRevision != cursorRevision {
		t.Fatalf("exact stopped Release publication was not proved: %#v %t %v", guards, complete, err)
	}
	view.ReadRevision = put(cursorRow)
	if _, complete, err := ledger.readGitStoppedReleaseCompletion(t.Context(), view, snapshot, request); err == nil ||
		complete {
		t.Fatal("a cursor rewritten outside its checkpoint transaction authorized restoration")
	}
	view.ReadRevision = put(summaryRow)
	if _, complete, err := ledger.readGitStoppedReleaseCompletion(t.Context(), view, snapshot, request); err == nil ||
		complete {
		t.Fatal("a summary rewritten outside its native attempt transaction authorized restoration")
	}
}
