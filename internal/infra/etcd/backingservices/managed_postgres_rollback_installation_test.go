package backingservices

import (
	"testing"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestManagedPostgresRollbackInstallationRequiresExactNativeCheckpointAndServingEvidence(t *testing.T) {
	_, fixture := managedPromotionFixture(t)
	terminal := fixture.Terminal
	running := terminal
	running.FinishedAt, running.Result, running.Outcome = nil, nil, ""
	attemptBytes, err := workqueue.EncodeAttempt(running)
	if err != nil {
		t.Fatal(err)
	}
	servingBytes := []byte("immutable serving receipt from native checkpoint")
	checkpoint := workexecution.Checkpoint{AttemptID: terminal.ID, Sequence: 5, StageID: ids.New(ids.KindStep),
		Evidence: workexecution.Input{
			ID:     terminal.Input.ID,
			SHA256: managedPromotionSHA(servingBytes),
		}, RecordedAt: *terminal.FinishedAt}
	checkpointBytes, err := recordcodec.Encode("execution_checkpoint", checkpoint)
	if err != nil {
		t.Fatal(err)
	}
	input := ManagedPostgresRollbackInstallationInput{Terminal: terminal, PriorRevision: 20,
		Assignment: executionplan.ManagedPostgresRollbackAssignment{
			ServingRevision: 36,
			ServingProof:    checkpoint.Evidence,
		},
		AttemptGuard:    keyvalue.Condition{Key: workqueue.AttemptKey(terminal.ID), ModRevision: 27},
		CheckpointGuard: keyvalue.Condition{Key: workqueue.CheckpointKey(terminal.ID), ModRevision: 36},
		ServingGuard:    keyvalue.Condition{Key: "/serving", ModRevision: 36},
	}
	store := &managedPromotionTestReader{revision: 38, rows: map[string]*keyvalue.KeyValue{
		input.AttemptGuard.Key: {Key: input.AttemptGuard.Key, ModRevision: 27, Version: 2, Value: attemptBytes},
		input.CheckpointGuard.Key: {
			Key:         input.CheckpointGuard.Key,
			ModRevision: 36,
			Version:     5,
			Value:       checkpointBytes,
		},
		input.ServingGuard.Key: {Key: input.ServingGuard.Key, ModRevision: 36, Version: 1, Value: servingBytes},
	}}
	repository, err := NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	seen, err := repository.readManagedPostgresRollbackInstallationCheckpoint(t.Context(), 38, input)
	if err != nil || seen.Sequence != 5 || seen.AttemptID != checkpoint.AttemptID ||
		seen.Evidence != checkpoint.Evidence || !seen.RecordedAt.Equal(checkpoint.RecordedAt) {
		t.Fatalf("publication did not reopen its exact native checkpoint: %+v, %v", seen, err)
	}
	changed := input
	changed.Terminal.Executor.Generation++
	if _, err := repository.readManagedPostgresRollbackInstallationCheckpoint(t.Context(), 38, changed); err == nil {
		t.Fatal("publication credited a different Agent generation")
	}
	store.rows[input.ServingGuard.Key].Value = []byte("substituted serving receipt")
	if _, err := repository.readManagedPostgresRollbackInstallationCheckpoint(t.Context(), 38, input); err == nil {
		t.Fatal("publication credited rehashed or substituted serving evidence")
	}
	store.rows[input.ServingGuard.Key].Value = servingBytes
	store.rows[input.ServingGuard.Key].ModRevision--
	if _, err := repository.readManagedPostgresRollbackInstallationCheckpoint(t.Context(), 38, input); err == nil {
		t.Fatal("publication credited evidence outside the native checkpoint commit")
	}
}
