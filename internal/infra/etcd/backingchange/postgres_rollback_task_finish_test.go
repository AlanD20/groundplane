package backingchange

import (
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestPostgresRollbackTaskFinishRequiresCoCommittedServingCheckpoint(t *testing.T) {
	store, repository, ref, at := nativeCutoverFixture(t)
	loaded, err := repository.load(t.Context(), ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	source, progress := postgresRollbackFenceFixture(t, loaded.state.Plan, at)
	forward := ref
	forward.TaskID, forward.WorkID, forward.AttemptID = ids.New(
		ids.KindTask,
	), ids.New(
		ids.KindWorkItem,
	), ids.New(
		ids.KindAttempt,
	)
	state := storedPostgresRollback{
		TaskID:   ref.TaskID,
		WorkID:   ref.WorkID,
		Forward:  forward,
		Plan:     source.Plan,
		Progress: progress,
	}
	advance := func(step change.RollbackStep, raw []byte) change.RollbackReceipt {
		t.Helper()
		progress, receipt, err := acknowledgePostgresRollbackObservation(state, step, raw)
		if err != nil {
			t.Fatal(err)
		}
		state.Progress = progress
		return receipt
	}
	advance(change.FenceCurrent, []byte("candidate fenced"))
	advance(change.VerifyOriginal, []byte("original verified"))
	advance(change.EnableOriginal, []byte("original started"))
	observed := at.Add(time.Second)
	request := PostgresRollbackOriginalServingRequest{StableAlias: "approved-alias", ObservedAt: observed}
	value := func(kind, key string, row any) *keyvalue.KeyValue {
		t.Helper()
		raw, err := encode(kind, row)
		if err != nil {
			t.Fatal(err)
		}
		return &keyvalue.KeyValue{Key: key, ModRevision: 10, Version: 1, Value: raw}
	}
	endpoint := value(postgresRollbackOriginalEndpointKind, postgresRollbackOriginalEndpointKey(ref.WorkID),
		rollbackEndpointRecord(ref, request, observed))
	endpointReceipt := advance(change.SwitchToOriginal, endpoint.Value)
	serving := value(
		postgresRollbackOriginalServingKind,
		postgresRollbackOriginalServingKey(ref.WorkID),
		storedPostgresRollbackOriginalServing{
			Attempt:       ref,
			Request:       request,
			EndpointProof: endpointReceipt.Proof,
			RecordedAt:    observed,
		},
	)
	servingReceipt := advance(change.VerifyOriginalServing, serving.Value)
	task := loaded.view.Work.Task.Task
	checkpoint := workexecution.Checkpoint{AttemptID: ref.AttemptID, Sequence: 6, RecordedAt: observed,
		StageID: postgresRollbackStageID(task, change.VerifyOriginalServing), Evidence: servingReceipt.Proof}
	checkpointValue := value("execution_checkpoint", workqueue.CheckpointKey(ref.AttemptID), checkpoint)
	stateValue := value(postgresRollbackStateKind, postgresRollbackStateKey(ref.WorkID), state)
	attempt := loaded.view.Attempt.Attempt
	started, finished := at, observed.Add(time.Second)
	attempt.Input, attempt.StartedAt, attempt.FinishedAt, attempt.Result = state.Progress.Plan, &started, &finished, &servingReceipt.Proof
	terminal := workqueue.AttemptSnapshot{Attempt: attempt, Revision: 11}
	if opened, witness, err := verifyPostgresRollbackFinishWitness(task, ref, terminal, stateValue, checkpointValue, endpoint, serving, 20); err != nil ||
		opened.Forward != forward ||
		witness.EndpointProof != endpointReceipt.Proof {
		t.Fatalf("delayed terminal verification lost immutable endpoint evidence: %+v, %v", witness, err)
	}
	wrong := *endpoint
	wrong.ModRevision++
	if _, _, err := verifyPostgresRollbackFinishWitness(task, ref, terminal, stateValue, checkpointValue, &wrong, serving, 20); err == nil {
		t.Fatal("terminal finish accepted an independently rewritten endpoint witness")
	}
	checkpoint.Sequence--
	wrongCheckpoint := value("execution_checkpoint", workqueue.CheckpointKey(ref.AttemptID), checkpoint)
	if _, _, err := verifyPostgresRollbackFinishWitness(task, ref, terminal, stateValue, wrongCheckpoint, endpoint, serving, 20); err == nil {
		t.Fatal("terminal finish accepted a non-serving checkpoint for the same proof")
	}
}
