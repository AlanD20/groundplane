package etcd

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backupobject"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/acceptedactions"
	"github.com/AlanD20/groundplane/internal/infra/etcd/idempotency"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/pkg/errs"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

func TestAcceptedDirectPostgresRestoreUsesBoundedSameRevisionReplay(t *testing.T) {
	ctx := t.Context()
	backend := &fakeClient{
		transactionResponse: &clientv3.TxnResponse{Header: &etcdserverpb.ResponseHeader{Revision: 20}, Succeeded: true},
	}
	storage, err := newStore(backend, "/groundplane/")
	if err != nil {
		t.Fatal(err)
	}
	marker, proof, changes := acceptedDirectPostgresRestoreFixture(t, storage)
	submissionChanges := func() []workqueue.Change {
		copy := slices.Clone(changes)
		for index := range copy {
			copy[index].Mutations = keyvalue.CloneMutations(copy[index].Mutations)
		}
		return copy
	}
	repository, err := NewIdempotencyRepository(storage)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repository.PublishAcceptedAction(ctx, marker, submissionChanges()...); !isKind(
		err,
		errs.KindValidationFailed,
	) {
		t.Fatalf("ordinary acceptance ceiling changed: %v", err)
	}
	result, err := repository.PublishAcceptedDirectPostgresRestore(ctx, marker, proof, submissionChanges()...)
	if err != nil || result.kind != idempotencyTransactionApplied ||
		len(backend.transaction.conditions) <= keyvalue.MaximumOperations ||
		len(backend.transaction.conditions) != len(backend.transaction.otherwise) {
		t.Fatalf("widened acceptance lost captured guards or exact failure evidence: %v, %v", result, err)
	}
	markerKey, err := idempotency.IdempotencyMarkerKey(marker.Locator)
	if err != nil {
		t.Fatal(err)
	}
	replay, err := idempotency.EncodeIdempotencyMarker(marker)
	if err != nil {
		t.Fatal(err)
	}
	failed := &clientv3.TxnResponse{Header: &etcdserverpb.ResponseHeader{Revision: 24}}
	for _, operation := range backend.transaction.otherwise {
		response := &etcdserverpb.RangeResponse{}
		if string(operation.KeyBytes()) == "/groundplane"+markerKey {
			response.Kvs = []*mvccpb.KeyValue{{Key: operation.KeyBytes(), Value: replay, ModRevision: 21}}
		}
		failed.Responses = append(failed.Responses, &etcdserverpb.ResponseOp{
			Response: &etcdserverpb.ResponseOp_ResponseRange{ResponseRange: response},
		})
	}
	backend.transactionResponse = failed
	result, err = repository.PublishAcceptedDirectPostgresRestore(ctx, marker, proof, submissionChanges()...)
	if err != nil || result.kind != idempotencyTransactionExisting || result.revision != 24 ||
		result.marker.TaskID != marker.TaskID ||
		backend.getKey != "" {
		t.Fatalf(
			"lost publication did not return the exact existing receipt at the failed decision: %v, %v",
			result,
			err,
		)
	}
	bad := marker
	bad.Response.Body = []byte(`{"task_id":"different"}`)
	if _, err := repository.PublishAcceptedDirectPostgresRestore(ctx, bad, proof, changes...); !isKind(
		err,
		errs.KindStateConflict,
	) {
		t.Fatalf("a substituted acceptance body was permitted: %v", err)
	}
	for index := range 256 {
		changes[0].Conditions = append(
			changes[0].Conditions,
			keyvalue.Condition{Key: fmt.Sprintf("/unbounded/%d", index)},
		)
	}
	backend.transaction = nil
	if _, err := repository.PublishAcceptedDirectPostgresRestore(ctx, marker, proof, changes...); !isKind(
		err,
		errs.KindValidationFailed,
	) ||
		backend.transaction != nil {
		t.Fatalf("over-budget acceptance reached storage: %v", err)
	}
}

func acceptedDirectPostgresRestoreFixture(
	t *testing.T,
	storage *store,
) (idempotency.IdempotencyMarker, DirectPostgresRestoreAcceptance, []workqueue.Change) {
	t.Helper()
	marker := testDirectMarker()
	input := func() workexecution.Input {
		return workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: testBackupDigest}
	}
	artifact, absence := input(), input()
	plan := backingchange.Plan{
		ID:             ids.New(ids.KindPlan),
		BackingProject: ids.New(ids.KindProject),
		Environment:    ids.New(ids.KindEnvironment),
		Service: ids.New(
			ids.KindService,
		),
		Mode:        backingchange.Direct,
		Operation:   backingchange.RestoreInstance,
		Maintenance: true,
		RecoveryPoint: ids.New(
			ids.KindRecoveryPoint,
		),
		RestoreArtifact: &artifact,
		PriorAbsence:    &absence,
		CandidateInput:  input(),
		CandidateVolume: ids.New(ids.KindVolume),
		Consumers:       input(),
	}
	approval, err := plan.Reference()
	if err != nil {
		t.Fatal(err)
	}
	task := workexecution.Task{
		ID:     ids.New(ids.KindTask),
		Actor:  workexecution.OperatorActor,
		Action: workexecution.ActionRestore,
		Scope: workexecution.Scope{
			ProjectID:     plan.BackingProject,
			EnvironmentID: plan.Environment,
		},
		TargetID:  plan.BackingProject,
		CreatedAt: marker.CreatedAt,
		UpdatedAt: marker.CreatedAt,
		Deadline:  marker.CreatedAt.Add(time.Hour),
	}
	request := backingchange.RestoreInstanceApplyRequest{
		BackingProjectID: plan.BackingProject,
		RecoveryPointID:  plan.RecoveryPoint,
		Approval:         approval,
	}
	if _, err := PrepareDirectPostgresRestoreAcceptance(task, request, plan, backupobject.SourceFormatMySQLInstance); !isKind(
		err,
		errs.KindStateConflict,
	) {
		t.Fatalf("non-PostgreSQL operation selected the specialized acceptance: %v", err)
	}
	proof, err := PrepareDirectPostgresRestoreAcceptance(task, request, plan, backupobject.SourceFormatPostgresInstance)
	if err != nil {
		t.Fatal(err)
	}
	marker.Kind, marker.State = idempotency.IdempotencyMarkerTask, idempotency.IdempotencyMarkerPending
	marker.TaskID, marker.TerminalAt, marker.RetainUntil = task.ID, time.Time{}, time.Time{}
	marker.Locator.Route, marker.Locator.Method = backingchange.RestoreInstanceRoute, http.MethodPost
	marker.Locator.ScopeKind, marker.Locator.ScopeID = idempotency.IdempotencyScopeProject, task.TargetID
	marker.Response.Status = http.StatusAccepted
	marker.Response.Body, err = json.Marshal(acceptedDirectPostgresRestoreResponse{TaskID: task.ID})
	if err != nil {
		t.Fatal(err)
	}
	payloads, err := acceptedactions.NewRepository(storage)
	if err != nil {
		t.Fatal(err)
	}
	ciphertext := []byte("test opaque protected payload")
	digest := sha256.Sum256(ciphertext)
	record, err := acceptedactions.NewRecord(
		task.ID,
		workqueue.BackingInstanceRestorePreparationKind,
		ids.New(ids.KindPlan),
		10,
		[]acceptedactions.Part{
			{Bytes: uint32(len(ciphertext)), PlaintextBytes: 10, SHA256: hex.EncodeToString(digest[:])},
		},
		ciphertext,
	)
	if err != nil {
		t.Fatal(err)
	}
	conditions, mutations, err := payloads.Stage(t.Context(), record, ciphertext)
	if err != nil {
		t.Fatal(err)
	}
	task.AcceptedIntent = &record.Reference
	accepted, err := workqueue.PrepareTask(task, marker)
	if err != nil {
		t.Fatal(err)
	}
	for consumer := range 8 {
		accepted.Conditions = append(
			accepted.Conditions,
			keyvalue.Condition{Key: fmt.Sprintf("/consumers/%d/effects/", consumer), Prefix: true},
		)
		for authority := range 15 {
			accepted.Conditions = append(
				accepted.Conditions,
				keyvalue.Condition{Key: fmt.Sprintf("/consumers/%d/captured/%d", consumer, authority), ModRevision: 19},
			)
		}
	}
	return marker, proof, []workqueue.Change{accepted, {Conditions: conditions, Mutations: mutations}}
}
