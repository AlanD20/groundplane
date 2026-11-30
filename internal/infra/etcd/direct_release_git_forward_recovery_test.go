package etcd

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/releaseexecution"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releasework"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestGitForwardNoEffectsRequiresExactAtomicTerminalFailure(t *testing.T) {
	store := &releaseLogMemoryStore{memoryHierarchyStore: newMemoryHierarchyStore()}
	ledger := &ReleaseLedger{store: store}
	assigned := time.Now().UTC().Add(-time.Minute)
	finished := assigned.Add(time.Second)
	attempt := workexecution.Attempt{
		ID: ids.New(ids.KindAttempt), WorkItemID: ids.New(ids.KindWorkItem), TaskID: ids.New(ids.KindTask), Number: 1,
		Executor: workexecution.Identity{
			Executor:   workexecution.Agent,
			HostID:     ids.New(ids.KindHost),
			AgentID:    ids.New(ids.KindAgent),
			Generation: 1,
		},
		Direction:  workexecution.Forward,
		Input:      workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)},
		AssignedAt: assigned, Deadline: assigned.Add(time.Hour), StartedAt: &assigned,
	}
	failure := releaseexecution.Failure{
		AttemptID: attempt.ID, Input: attempt.Input, Reason: releaseexecution.ExecutionFailed, RecordedAt: finished,
	}
	raw, ref, err := releaseexecution.EncodeFailure(attempt, failure)
	if err != nil {
		t.Fatal(err)
	}
	attempt.FinishedAt, attempt.Outcome, attempt.Result = &finished, workexecution.Failed, &ref
	at, err := store.Put(t.Context(), releasework.FailureKey(ref.ID), raw)
	if err != nil {
		t.Fatal(err)
	}
	snapshot := workqueue.AttemptSnapshot{Attempt: attempt, Revision: at}
	view := workqueue.View{ReadRevision: at}
	releaseID := ids.New(ids.KindDeployment)
	guards, err := ledger.readGitForwardNoEffects(t.Context(), view, snapshot, releaseID)
	if err != nil || len(guards) != 4 ||
		guards[1] != (keyvalue.Condition{Key: workqueue.CheckpointKey(attempt.ID)}) {
		t.Fatalf("exact before-effect failure was not proved: %#v %v", guards, err)
	}
	if _, err := store.Put(t.Context(), releasework.ProgressKey(attempt.ID), []byte("effect progress")); err != nil {
		t.Fatal(err)
	}
	view.ReadRevision++
	if _, err := ledger.readGitForwardNoEffects(t.Context(), view, snapshot, releaseID); err == nil {
		t.Fatal("a failure result hid native effect progress")
	}
}

func TestGitForwardRecoveryBindsNativeReportSequenceAndStage(t *testing.T) {
	forward := workexecution.Attempt{
		ID:     ids.New(ids.KindAttempt),
		Result: &workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)},
	}
	checkpoint := workexecution.Checkpoint{
		AttemptID: ids.New(ids.KindAttempt), Sequence: 15, StageID: ids.New(ids.KindStep), RecordedAt: time.Now().UTC(),
	}
	record := releasework.RecoveryRecord{
		ForwardAttemptID: forward.ID, SourceResult: *forward.Result,
		Disposition: agentpb.WorkReleaseRecoveryDisposition_WORK_RELEASE_RECOVERY_DISPOSITION_RESTORE_CAPTURED,
		Report: releaseexecution.RecoveryReport{
			Sequence: checkpoint.Sequence, StageID: checkpoint.StageID,
			Progress: releaseexecution.RecoveryProgress{
				AttemptID: checkpoint.AttemptID, Phase: releaseexecution.RecoveryComplete,
				Sequence: 12, UpdatedAt: checkpoint.RecordedAt,
			},
		},
	}
	value, err := recordcodec.Encode("release-work-recovery", record)
	if err != nil {
		t.Fatal(err)
	}
	if !matchesGitForwardRecoveryProgress(value, forward, checkpoint) {
		t.Fatal("native report with its independent progress counter was rejected")
	}
	checkpoint.StageID = ids.New(ids.KindStep)
	if matchesGitForwardRecoveryProgress(value, forward, checkpoint) {
		t.Fatal("a substituted checkpoint stage was accepted")
	}
}
