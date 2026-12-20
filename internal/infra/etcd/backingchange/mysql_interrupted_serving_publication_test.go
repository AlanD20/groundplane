package backingchange

import (
	"bytes"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestInterruptedMySQLServingReplaysOnlyPublicationOwnedReadback(t *testing.T) {
	ctx := t.Context()
	store, _, ref, now := nativeCutoverFixture(t)
	repository, err := NewRepository(sourceStageRevisionStore{store})
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := repository.load(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	replacement := ref.Executor
	replacement.Generation++
	attempt := loaded.view.Attempt.Attempt
	wire, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		t.Fatal(err)
	}
	lease := store.revision
	proof := testInput("b")
	report := &agentpb.BackingChangeMySQLServingReadbackReport{Scope: &agentpb.BackingChangeMySQLServingReadbackScope{
		Forward: wire, ForwardStartedAtUnixNano: attempt.StartedAt.UnixNano(),
		ReplacementHostId: replacement.HostID, ReplacementAgentId: replacement.AgentID, ReplacementGeneration: replacement.Generation,
		LeaseRevision: lease, ServingReceiptRevision: lease - 1, AdmittedAtUnixNano: now.UnixNano(),
		ExpiresAtUnixNano: now.Add(2 * time.Minute).UnixNano(), ServingProof: &agentpb.WorkInputReference{
			InputId: proof.ID, Sha256: bytes.Repeat([]byte{0xbb}, 32),
		},
	}, ObservedAtUnixNano: now.Add(time.Second).UnixNano(), ObservationSha256: bytes.Repeat([]byte{7}, 32)}
	result, err := encodeMySQLServingReadbackResult(ref, report)
	if err != nil {
		t.Fatal(err)
	}
	finished := now.Add(2 * time.Second)
	attempt.FinishedAt, attempt.Outcome, attempt.Result = &finished, workexecution.Succeeded, &proof
	attemptRaw, err := workqueue.EncodeAttempt(attempt)
	if err != nil {
		t.Fatal(err)
	}
	attemptKey, resultKey := workqueue.AttemptKey(attempt.ID), mysqlServingReadbackResultKey(ref.WorkID)
	executorKey := workqueue.ExecutorKey(replacement)
	settlement := store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: attemptKey, Value: attemptRaw},
		{Type: keyvalue.MutationPut, Key: resultKey, Value: result},
		{Type: keyvalue.MutationPut, Key: executorKey, Value: []byte("authenticated replacement fixture")},
	}})
	view := workqueue.ResumeView{Attempt: workqueue.AttemptSnapshot{Attempt: attempt, Revision: settlement}}
	view.Work.ReadRevision = settlement
	session := []keyvalue.Condition{{Key: executorKey, ModRevision: settlement}}
	duplicate := proto.CloneOf(report)
	duplicate.ObservedAtUnixNano = now.Add(3 * time.Second).UnixNano()
	if revision, err := repository.ReplayInterruptedMySQLRestore(ctx, view, duplicate, replacement, session); err != nil ||
		revision != settlement ||
		store.revision != settlement {
		t.Fatalf("same lease and runtime failed to recover the lost acknowledgment: %d %v", revision, err)
	}
	duplicate.ObservationSha256[0]++
	if _, err := repository.ReplayInterruptedMySQLRestore(ctx, view, duplicate, replacement, session); err == nil {
		t.Fatal("changed physical observation replayed the publication")
	}
	store.commit(
		t,
		workqueue.Change{
			Mutations: []keyvalue.Mutation{
				{Type: keyvalue.MutationPut, Key: executorKey, Value: []byte("replacement changed")},
			},
		},
	)
	if _, err := repository.ReplayInterruptedMySQLRestore(ctx, view, report, replacement, session); err == nil {
		t.Fatal("superseded authenticated session replayed the publication")
	}
}
