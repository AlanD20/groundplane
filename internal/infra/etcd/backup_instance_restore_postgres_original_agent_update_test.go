package etcd

import (
	"testing"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	changeledger "github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func verifyConsumedPostgresStartAgentUpdate(
	t *testing.T,
	ledger *changeledger.Repository,
	queue *workqueue.Repository,
	ref changeledger.AttemptRef,
	replacement workexecution.Identity,
	dispatchRevision, revision int64,
	commit func(...workqueue.Change) int64,
) int64 {
	t.Helper()
	ctx := t.Context()
	qualify := ledger.QualifyInterruptedPostgresCandidateForAgentUpdate
	if eligible, err := queue.HostBackingRecoveryUpgradeWindow(ctx, ref.Executor, dispatchRevision, qualify); err != nil ||
		eligible {
		t.Fatalf("the original live process qualified for an interrupted Agent update: %v", err)
	}
	if eligible, err := queue.HostBackingRecoveryUpgradeWindow(ctx, replacement, revision, qualify); err != nil ||
		!eligible {
		t.Fatalf("the exact older consumed candidate start did not qualify for recovery-only Agent update: %v", err)
	}
	if idle, err := queue.HostIdle(ctx, replacement.HostID, revision); err != nil || idle {
		t.Fatalf("qualification released the original host reservation: %v", err)
	}
	view, err := queue.ReadResumeAt(ctx, ref.TaskID, ref.WorkID, ref.AttemptID, ref.Executor, revision)
	if err != nil {
		t.Fatal(err)
	}
	foreignView := view.Work
	foreignView.Item.Revision++
	if eligible, err := qualify(ctx, foreignView, view.Attempt.Attempt, replacement); err != nil || eligible {
		t.Fatalf("qualification accepted a foreign native work revision: %v", err)
	}
	foreign := replacement
	foreign.Generation++
	if eligible, err := qualify(ctx, view.Work, view.Attempt.Attempt, foreign); err != nil || eligible {
		t.Fatalf("qualification accepted an unregistered replacement process: %v", err)
	}
	enabled := changeledger.ReceiptKey(ref.WorkID, 4)
	raced := commit(workqueue.Change{Conditions: []keyvalue.Condition{{Key: enabled}},
		Mutations: []keyvalue.Mutation{
			{Type: keyvalue.MutationPut, Key: enabled, Value: []byte("foreign running candidate receipt")},
		}})
	if eligible, err := queue.HostBackingRecoveryUpgradeWindow(ctx, replacement, raced, qualify); err != nil ||
		eligible {
		t.Fatalf("qualification accepted inconsistent candidate running evidence: %v", err)
	}
	return commit(workqueue.Change{Conditions: []keyvalue.Condition{{Key: enabled, ModRevision: raced}},
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationDelete, Key: enabled}}})
}
