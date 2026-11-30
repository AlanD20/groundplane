package etcd

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releases"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/internal/infra/serviceruntimerecord"
)

func TestGitFinishRequiresPositiveLatestCompensationReceipt(t *testing.T) {
	at := time.Now().UTC()
	failed := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)}
	restored := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("b", 64)}
	attempt := workexecution.Attempt{
		Direction: workexecution.Forward, Outcome: workexecution.Succeeded, StartedAt: &at, FinishedAt: &at, Result: &restored,
	}
	item := workexecution.Item{
		Outcome:   workexecution.Succeeded,
		Cleanup:   workexecution.CleanupNone,
		Result:    &restored,
		UpdatedAt: at,
	}
	if !matchesSettledGitCompensation(item, attempt) {
		t.Fatal("verified first compensation was rejected")
	}
	attempt.Direction = workexecution.Recovery
	if matchesSettledGitCompensation(item, attempt) {
		t.Fatal("a Recovery attempt used the forward result slot")
	}
	item.Outcome, item.Cleanup, item.Result, item.CleanupResult =
		workexecution.Failed, workexecution.CleanupComplete, &failed, &restored
	if !matchesSettledGitCompensation(item, attempt) {
		t.Fatal("positive latest cleanup could not retain the prior failed attempt")
	}
	item.CleanupResult = &failed
	if matchesSettledGitCompensation(item, attempt) {
		t.Fatal("different cleanup receipt was accepted")
	}
	item.CleanupResult = &restored
	attempt.Outcome = workexecution.Failed
	if matchesSettledGitCompensation(item, attempt) {
		t.Fatal("failed latest attempt was accepted from a positive earlier receipt")
	}
}

func TestGitFinishRejectsRestoredRuntimeFromAnotherSettlement(t *testing.T) {
	at := time.Now().UTC()
	ref := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)}
	releaseID := ids.New(ids.KindDeployment)
	attempt := workqueue.AttemptSnapshot{Revision: 12, Attempt: workexecution.Attempt{
		ID: ids.New(ids.KindAttempt), WorkItemID: ids.New(ids.KindWorkItem), TaskID: ids.New(ids.KindTask),
		Input: ref, FinishedAt: &at, Result: &ref,
	}}
	checkpoint := workexecution.Checkpoint{
		AttemptID: attempt.Attempt.ID, StageID: ids.New(ids.KindStep), Sequence: 12, Evidence: ref, RecordedAt: at,
	}
	artifact := []byte("retained witness")
	sources := GitReleaseRestorationSources{Release: ReleaseWorkSources{Predecessors: []BlueprintNativePredecessor{{
		Serving:         &releases.BlueprintNativeServingPredecessor{ServingReleaseID: releaseID, Target: "singleton"},
		CurrentArtifact: artifact,
	}}}}
	runtime := keyvalue.Versioned[serviceruntimerecord.Record]{
		Revision: attempt.Revision,
		Record: serviceruntimerecord.Record{
			Runtime: executionplan.CandidateRuntime{
				ReleaseID:       releaseID,
				Target:          "singleton",
				CurrentArtifact: artifact,
			},
			Source: serviceruntimerecord.Acknowledgement{
				TaskID: attempt.Attempt.TaskID, WorkItemID: attempt.Attempt.WorkItemID, AttemptID: attempt.Attempt.ID,
				Input: ref, Checkpoint: checkpoint, AcknowledgedAt: at,
			},
		},
	}
	if !matchesGitRestoredRuntime(runtime, attempt, checkpoint, sources) {
		t.Fatal("exact restored acknowledgement could not finish")
	}
	runtime.Revision++
	if matchesGitRestoredRuntime(runtime, attempt, checkpoint, sources) {
		t.Fatal("same runtime copied to another settlement revision authorized finish")
	}
	runtime.Revision = attempt.Revision
	runtime.Record.Source.Checkpoint.Sequence++
	if matchesGitRestoredRuntime(runtime, attempt, checkpoint, sources) {
		t.Fatal("different checkpoint in restored runtime authorized finish")
	}
}
