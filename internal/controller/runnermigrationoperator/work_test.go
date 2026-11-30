package runnermigrationoperator

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/runnerallocation"
	buildversion "github.com/AlanD20/groundplane/internal/common/version"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/githubconnection"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/runnerscoped"
	"github.com/AlanD20/groundplane/internal/infra/etcd/runnerwork"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

// RUN-10: a scoped migration must promote the original accepted Task into one
// executable Controller work item without weakening the shared promotion gate.
func TestAcceptedScopedMigrationPromotesItsCapturedPlan(t *testing.T) {
	at := time.Date(2026, 11, 30, 17, 0, 0, 0, time.UTC)
	runnerID := ids.NewAt(ids.KindRunner, at, 1)
	taskID := ids.NewAt(ids.KindTask, at, 2)
	record := scopedMigrationFixture(at, runnerID, taskID)
	encoded, err := recordcodec.Encode("runner_scoped_migration", record)
	if err != nil {
		t.Fatal(err)
	}
	store := &migrationRecordStore{
		key: runnerscoped.Key(runnerID), value: encoded, revision: 7,
	}
	queue, err := workqueue.NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	acceptedIntent := workexecution.Input{
		ID: ids.NewAt(ids.KindPlan, at, 3), SHA256: strings.Repeat("f", 64),
	}
	task := workexecution.Task{
		ID: taskID, Actor: workexecution.OperatorActor, Action: workexecution.ActionUpdate,
		TargetID: runnerID, TargetName: "qa-scope",
		Scope: workexecution.Scope{
			TenantID: ids.NewAt(ids.KindTenant, at, 4), ProjectID: ids.NewAt(ids.KindProject, at, 5),
			EnvironmentID: ids.NewAt(ids.KindEnvironment, at, 6),
		},
		AcceptedIntent: &acceptedIntent, CreatedAt: at, UpdatedAt: at, Deadline: at.Add(24 * time.Hour),
	}
	acceptance, err := queue.PrepareAcceptedTask(t.Context(), task, scopedMigrationMarker(task))
	if err != nil {
		t.Fatal(err)
	}
	accepted, err := taskFromMutation(acceptance, task.ID)
	if err != nil {
		t.Fatal(err)
	}
	snapshot := workqueue.TaskSnapshot{Task: accepted, Revision: 11}
	work := &Work{operator: &Operator{records: runnerscoped.NewRepository(store)}, queue: queue}
	prepared, err := work.prepareAccepted(
		t.Context(), snapshot, snapshot.Revision, at.Add(time.Second),
		acceptedMigration{RunnerID: runnerID, PlanDigest: record.Candidate.Digest()},
	)
	if err != nil {
		t.Fatal(err)
	}
	if err := prepared.Task.Intent.Validate(); err != nil {
		t.Fatalf("prepared Runner migration reference is invalid: %v", err)
	}
	if len(prepared.Graph) != 1 {
		t.Fatalf("prepared Runner migration work count = %d", len(prepared.Graph))
	}
	if _, err := work.load(t.Context(), prepared.Graph[0]); err != nil {
		t.Fatalf("prepared Runner migration cannot recover its captured plan: %v", err)
	}
	promotion, err := queue.PrepareAcceptedTaskPromotion(
		t.Context(), snapshot, prepared.Task, prepared.Graph, prepared.Initial, prepared.Staged, at.Add(2*time.Second),
	)
	if err != nil {
		t.Fatal(err)
	}
	promoted, err := taskFromMutation(promotion, task.ID)
	if err != nil {
		t.Fatal(err)
	}
	if promoted.PendingPreparation() || !promoted.PublicationComplete || promoted.Intent != prepared.Task.Intent ||
		promoted.ExpectedItems != 1 || promoted.Progress.Ready != 1 ||
		prepared.Graph[0].Input == nil || *prepared.Graph[0].Input != promoted.Intent {
		t.Fatalf(
			"accepted migration was not promoted as one exact work item: task=%#v graph=%#v",
			promoted,
			prepared.Graph,
		)
	}
}

func scopedMigrationFixture(at time.Time, runnerID, taskID string) runnerscoped.Migration {
	image := "registry.groundplane.internal:5000/groundplane-runner@sha256:" + strings.Repeat("a", 64)
	software := buildversion.ContainerIdentity{Image: image, ConfigDigest: "sha256:" + strings.Repeat("b", 64)}
	legacy := runnerallocation.RuntimePlan{
		RunnerID: runnerID, RuntimeEpoch: 1, Container: runnerallocation.RunnerContainer{ImageRef: image},
	}
	candidate := legacy
	candidate.RuntimeEpoch = 2
	candidate.Egress.ScopedEndpoint = netip.MustParseAddrPort("127.0.0.1:8443")
	candidate.Egress.ScopedRegistry = netip.MustParseAddrPort("127.0.0.1:5001")
	return runnerscoped.Migration{
		ID: taskID, Phase: runnerscoped.Pending,
		Legacy: runnerwork.AppliedRuntime{
			Plan: legacy,
			Evidence: runnerallocation.RunnerRuntimeEvidence{
				Software: software, ContainerID: strings.Repeat("c", 64), DaemonNonce: strings.Repeat("d", 64),
				SocketDevice: 1, SocketInode: 2,
			},
		},
		Candidate: candidate, CandidateSoftware: software, GitHubID: 1,
		Request: runnerscoped.Request{
			ConnectionID: ids.NewAt(githubconnection.IDKind, at, 7), RepositoryID: 1,
			KeyDigest: strings.Repeat("e", 64),
		},
		AcceptedAt: at,
	}
}

func scopedMigrationMarker(task workexecution.Task) idempotency.IdempotencyMarker {
	ciphertext := []byte("protected scoped migration intent")
	digest := sha256.Sum256(ciphertext)
	return idempotency.IdempotencyMarker{
		Kind: idempotency.IdempotencyMarkerTask, State: idempotency.IdempotencyMarkerPending,
		Locator: idempotency.IdempotencyLocator{
			ScopeKind: idempotency.IdempotencyScopeEnvironment, ScopeID: task.Scope.EnvironmentID,
			Method: http.MethodPost, Route: Route, Key: "runner-migration-test-key",
		},
		Intent: idempotency.ProtectedIntentRecord{
			EnvelopeVersion: 1, Cipher: "age-x25519", DigestAlgorithm: "sha256",
			CiphertextDigest: hex.EncodeToString(digest[:]), Ciphertext: ciphertext,
		},
		Response: idempotency.IdempotencyResponse{
			Status: http.StatusAccepted, ContentKind: "application/json",
			Body: []byte(`{"task_id":"` + task.ID + `"}`),
		},
		TaskID: task.ID, CreatedAt: task.CreatedAt, UpdatedAt: task.CreatedAt,
	}
}

func taskFromMutation(change workqueue.Change, taskID string) (workexecution.Task, error) {
	for _, mutation := range change.Mutations {
		if mutation.Key == workqueue.TaskKey(taskID) && mutation.Type == keyvalue.MutationPut {
			return workqueue.DecodeTask(mutation.Value)
		}
	}
	return workexecution.Task{}, fmt.Errorf("Task mutation is missing")
}

type migrationRecordStore struct {
	key      string
	value    []byte
	revision int64
}

func (*migrationRecordStore) Health(context.Context) error { return nil }
func (store *migrationRecordStore) Get(_ context.Context, key string) (*keyvalue.GetResult, error) {
	result := &keyvalue.GetResult{ReadRevision: store.revision}
	if key == store.key {
		result.Entry = &keyvalue.KeyValue{
			Key: key, Value: append([]byte(nil), store.value...), Version: 1, ModRevision: store.revision,
		}
	}
	return result, nil
}
func (*migrationRecordStore) GetMany(context.Context, keyvalue.GetManyRequest) (*keyvalue.GetManyResult, error) {
	return nil, fmt.Errorf("unexpected GetMany")
}
func (*migrationRecordStore) Put(context.Context, string, []byte) (int64, error) {
	return 0, fmt.Errorf("unexpected Put")
}
func (*migrationRecordStore) Delete(context.Context, string) (int64, error) {
	return 0, fmt.Errorf("unexpected Delete")
}
func (*migrationRecordStore) Range(context.Context, keyvalue.RangeRequest) (*keyvalue.RangeResult, error) {
	return nil, fmt.Errorf("unexpected Range")
}
func (*migrationRecordStore) MeasureTransaction(
	context.Context, []keyvalue.Condition, []keyvalue.Mutation,
) (keyvalue.TransactionBudget, error) {
	return keyvalue.TransactionBudget{}, fmt.Errorf("unexpected MeasureTransaction")
}
func (*migrationRecordStore) Transact(
	context.Context, []keyvalue.Condition, []keyvalue.Mutation,
) (keyvalue.TransactionResult, error) {
	return keyvalue.TransactionResult{}, fmt.Errorf("unexpected Transact")
}
func (*migrationRecordStore) Watch(context.Context, string, int64) (*keyvalue.WatchStream, error) {
	return nil, fmt.Errorf("unexpected Watch")
}
func (*migrationRecordStore) Snapshot(context.Context, io.Writer) error {
	return fmt.Errorf("unexpected Snapshot")
}
func (*migrationRecordStore) Close() error { return nil }
