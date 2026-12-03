package blueprintunits

import (
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// An exact failed resolver dependency must settle ready Blueprint DNS
// work immediately, retaining its causal Task without inventing an attempt or
// undoing the already successful Release and network work.
func TestDNSDependencyFailureSettlesBlueprintWork(t *testing.T) {
	t.Parallel()

	at := time.Date(2026, 12, 3, 1, 25, 0, 0, time.UTC)
	taskID, resolverTaskID := ids.NewAt(ids.KindTask, at, 1), ids.NewAt(ids.KindTask, at, 2)
	environmentID := ids.NewAt(ids.KindEnvironment, at, 3)
	intent := workexecution.Input{
		ID:     ids.NewAt(ids.KindPlan, at, 4),
		SHA256: strings.Repeat("a", 64),
	}
	task := workexecution.Task{
		ID: taskID, Action: workexecution.ActionApply, Actor: workexecution.OperatorActor,
		Scope: workexecution.Scope{
			TenantID:      ids.NewAt(ids.KindTenant, at, 5),
			ProjectID:     ids.NewAt(ids.KindProject, at, 6),
			EnvironmentID: environmentID,
		},
		TargetID: environmentID, TargetName: "qualification", Intent: intent, ExpectedItems: 3,
		CreatedAt: at, UpdatedAt: at, Deadline: at.Add(time.Hour),
		PublicationComplete: true, Progress: workexecution.Progress{Ready: 1, Succeeded: 2},
	}
	item := workexecution.Item{
		ID: ids.NewAt(
			ids.KindWorkItem,
			at,
			7,
		), TaskID: task.ID, TargetID: ids.NewAt(ids.KindDNSRecord, at, 8),
		Operation: workexecution.ResourceDefinition, Placement: workexecution.Placement{Executor: workexecution.Controller},
		Input: &intent, Phase: workexecution.Ready, Cleanup: workexecution.CleanupNone,
		CreatedAt: at, UpdatedAt: at, Deadline: task.Deadline,
	}
	item.Claims = []workexecution.Claim{{ScopeID: item.TargetID}}
	view := workqueue.View{
		Task: workqueue.TaskSnapshot{
			Task:     task,
			Revision: 5,
		}, Item: workqueue.ItemSnapshot{Item: item, Revision: 4},
		ReadRevision: 6,
	}
	change, err := PrepareDNSWorkFailure(view, resolverTaskID, at.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	defer keyvalue.ClearMutationValues(change.Mutations)

	receiptKey := DefinitionWorkResultKey(item.ID)
	for _, expected := range []keyvalue.Condition{
		{Key: workqueue.TaskKey(task.ID), ModRevision: view.Task.Revision},
		{Key: workqueue.ItemKey(item.ID), ModRevision: view.Item.Revision},
		{Key: receiptKey},
	} {
		if !slices.Contains(change.Conditions, expected) {
			t.Fatalf("settlement omitted its comparison for %s", expected.Key)
		}
	}

	var settledItem workexecution.Item
	var settledTask workexecution.Task
	var receiptBytes []byte
	for _, mutation := range change.Mutations {
		switch mutation.Key {
		case workqueue.ItemKey(item.ID):
			settledItem, err = workqueue.DecodeItem(mutation.Value)
		case workqueue.TaskKey(task.ID):
			settledTask, err = workqueue.DecodeTask(mutation.Value)
		case receiptKey:
			receiptBytes = mutation.Value
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	receipt, err := recordcodec.Decode[unstartedDefinitionResult](
		receiptBytes,
		"blueprint-definition-unstarted",
	)
	if err != nil || receipt.ResolverTaskID != resolverTaskID || receipt.TaskID != taskID ||
		receipt.WorkID != item.ID ||
		receipt.Outcome != workexecution.Failed {
		t.Fatalf("invalid resolver dependency receipt: %#v, %v", receipt, err)
	}
	digest := sha256.Sum256(receiptBytes)
	if settledItem.Phase != workexecution.Settled || settledItem.Outcome != workexecution.Failed ||
		settledItem.AttemptNumber != 0 || settledItem.ActiveAttemptID != "" || settledItem.Result == nil ||
		settledItem.Result.SHA256 != hex.EncodeToString(digest[:]) {
		t.Fatalf("unexpected DNS work settlement: %#v", settledItem)
	}
	if settledTask.Progress.Failed != 1 || settledTask.Progress.Succeeded != 2 ||
		settledTask.Progress.Ready != 0 {
		t.Fatalf("unexpected Apply progress: %#v", settledTask.Progress)
	}
}
