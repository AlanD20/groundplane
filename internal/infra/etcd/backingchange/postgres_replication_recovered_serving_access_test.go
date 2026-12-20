package backingchange

import (
	"encoding/json"
	"maps"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgrescandidateaccess"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func verifyRecoveredPostgresReplicationMatrixCustody(
	t *testing.T,
	original *mvccStore,
	ref AttemptRef,
	actor workexecution.Identity,
	scope InterruptedPostgresReplicationVerifyServing,
	request postgrescandidateaccess.ServingRequest,
	at time.Time,
) {
	t.Helper()
	store := &mvccStore{records: maps.Clone(original.records), revision: original.revision}
	repository, err := NewRepository(&protectedPostgresCleanupStore{mvccStore: store})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	loaded, err := repository.load(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	token := interruptedReplicationServingProbe{
		Forward: ref, Actor: actor, GrantRevision: scope.GrantRevision, SwitchRevision: scope.Endpoint.SwitchRevision,
		Endpoint: request.EndpointProof, Consumers: loaded.state.Plan.Consumers, Candidate: scope.Candidate, AccessRequired: true,
		RecordedAt: at, ExpiresAt: at.Add(interruptedPostgresServingProbeTTL),
	}
	key := postgresReplicationServingProbeKey(ref.WorkID, actor.Generation, false)
	raw, err := encode(interruptedReplicationServingProbeKind, token)
	if err != nil {
		t.Fatal(err)
	}
	authorization := putRollbackJoined(t, store, key, raw)
	process, err := postgresServingProcessDigest(request.Observation)
	if err != nil {
		t.Fatal(err)
	}
	replacement := postgrescandidateaccess.ServingReplacement{
		Identity:              actor,
		AuthorizationRevision: authorization,
		ExpiresAt:             token.ExpiresAt,
	}
	proof := storedPostgresServingAccessProof{EndpointProof: request.EndpointProof, ProcessSHA256: process,
		Review: testInput(
			"8",
		), ChecksSHA256: testInput("9").SHA256, CheckCount: 1, ObservedAt: at, Replacement: replacement}
	proof.Review.ID = loaded.state.Cutover.Plan.ID
	value, err := json.Marshal(proof)
	if err != nil {
		t.Fatal(err)
	}
	proofKey := postgresServingAccessProofKey(ref.WorkID)
	change := workqueue.Change{
		Conditions: []keyvalue.Condition{{Key: proofKey}, {Key: key, ModRevision: authorization},
			{Key: GrantKey(ref.WorkID, 6), ModRevision: scope.GrantRevision}, {Key: ReceiptKey(ref.WorkID, 6)}},
		Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: proofKey, Value: value}},
	}
	if result, err := repository.CommitInterruptedPostgresReplicationServingAccessProof(ctx, change); err != nil ||
		!result.Succeeded {
		t.Fatalf("attached matrix proof could not bind its current probe token: %v", err)
	}
	markFixtureFirstVersion(store, proofKey)
	proofRevision := store.revision
	loaded.view.Work.ReadRevision = proofRevision
	access := PostgresCandidateAccess{
		Consumers:   []backupplanning.InstanceRestoreConsumer{{}},
		Credentials: []PostgresCandidateCredential{{}},
	}
	newActor := actor
	newActor.AgentID, newActor.Generation = ids.New(ids.KindAgent), actor.Generation+1
	request.Replacement = postgrescandidateaccess.ServingReplacement{Identity: newActor,
		AuthorizationRevision: proofRevision + 1, ExpiresAt: token.ExpiresAt.Add(time.Minute)}
	request.Observation.ObservedAt = at.Add(time.Second)
	if revision, _, err := repository.readInterruptedReplicationServingAccessProof(
		ctx, ref, loaded, access, request, scope.Endpoint.SwitchRevision,
	); err != nil || revision != proofRevision {
		t.Fatalf("replacement could not reuse the exact durable proof and original token: %v", err)
	}
	loaded.view.Work.ReadRevision = putRollbackJoined(t, store, key, raw)
	if _, _, err := repository.readInterruptedReplicationServingAccessProof(ctx, ref, loaded, access, request, scope.Endpoint.SwitchRevision); err == nil {
		t.Fatal("proof accepted the old token rewritten at a new revision")
	}
}
