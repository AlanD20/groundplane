package backingchange

import (
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestMySQLInterruptedVerifyServingGrantDoesNotCompleteOrExtendTheAttempt(t *testing.T) {
	ctx := t.Context()
	store, repository, ref, _, _, endpointRevision := mySQLDirectEndpointFixture(t)
	loaded, err := repository.load(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	endpoint, err := repository.readMySQLHistoricalDirectEndpoint(ctx, ref, store.revision, loaded)
	if err != nil || endpoint.Revision != endpointRevision {
		t.Fatalf("the old Direct endpoint did not reopen: revision=%d error=%v", endpoint.Revision, err)
	}
	deadline := loaded.view.Attempt.Attempt.Deadline
	at := deadline.Add(time.Second)
	guards, err := repository.readInterruptedMySQLVerifyServingGuards(
		ctx,
		ref,
		loaded,
		endpoint,
		interruptedMySQLStartedTranscript{},
		at,
	)
	if err != nil {
		t.Fatal(err)
	}
	basis := interruptedMySQLVerifyServingBasis{
		loaded:     loaded,
		endpoint:   endpoint,
		conditions: append(loaded.guards(ref), guards...),
	}
	prepared, err := prepareInterruptedMySQLVerifyServingGrant(ref, basis, at)
	if err != nil || prepared.ReplayRevision != 0 ||
		!matchesMySQLVerifyServingEffect(prepared.Effect, endpoint.Receipt) ||
		len(prepared.Change.Mutations) != 3 ||
		!slices.Contains(prepared.Change.Conditions, keyvalue.Condition{Key: mysqlServingAccessKey(ref.WorkID)}) {
		t.Fatalf("incorrect continuation of the retained endpoint: %+v %v", prepared, err)
	}
	raced := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
	putRollbackJoined(t, raced, mysqlVerifyServingKey(ref.WorkID), []byte("later serving witness"))
	if result, err := raced.Transact(ctx, prepared.Change.Conditions, prepared.Change.Mutations); err != nil ||
		result.Succeeded {
		t.Fatalf("a serving witness raced read-only grant publication: %+v %v", result, err)
	}
	committed := store.commit(t, prepared.Change)
	loaded, err = repository.load(ctx, ref, store.revision)
	if err != nil || loaded.view.Checkpoint.Record.Sequence != 11 ||
		!loaded.view.Checkpoint.Record.RecordedAt.Equal(at) ||
		!loaded.view.Attempt.Attempt.Deadline.Equal(deadline) ||
		loaded.view.Attempt.Attempt.FinishedAt != nil {
		t.Fatalf("grant changed the closed attempt window or manufactured success: %v", err)
	}
	guards, err = repository.readInterruptedMySQLVerifyServingGuards(
		ctx,
		ref,
		loaded,
		endpoint,
		interruptedMySQLStartedTranscript{},
		at,
	)
	if err != nil {
		t.Fatal(err)
	}
	basis.loaded, basis.conditions = loaded, guards
	replay, err := prepareInterruptedMySQLVerifyServingGrant(ref, basis, at.Add(time.Second))
	if err != nil || replay.ReplayRevision != committed || replay.Effect != prepared.Effect ||
		len(replay.Change.Mutations) != 0 {
		t.Fatalf("pending VerifyServing did not replay the exact grant: %+v %v", replay, err)
	}
}

func TestMySQLInterruptedVerifyServingPreservesTheOriginalCredentialProof(t *testing.T) {
	ctx := t.Context()
	store, repository, ref, _, request, _ := mySQLDirectEndpointFixture(t)
	observed := request.ObservedAt.Add(time.Second)
	grant, err := repository.PrepareGrant(ctx, ref, store.revision, 6, observed)
	if err != nil {
		t.Fatal(err)
	}
	grantRevision := store.commit(t, grant.Change)
	loaded, err := repository.load(ctx, ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	endpoint, err := repository.readMySQLHistoricalDirectEndpoint(ctx, ref, store.revision, loaded)
	if err != nil {
		t.Fatal(err)
	}
	cert := [32]byte{1}
	transcript := interruptedMySQLStartedTranscript{
		inputs: InstanceInputs{
			Access: []backupplanning.InstanceRestoreConsumer{{AttachID: "original", CredentialAttachID: "original"}},
		},
		access: keyvalue.Condition{ModRevision: endpoint.Revision - 1},
		final: &agentpb.BackingChangeMySQLCommittedFinalData{Delivery: &agentpb.BackingChangeMySQLFinalDataDelivery{
			Candidate: &agentpb.BackingChangeMySQLFenceCandidateDelivery{CertificateSha256: cert[:]},
		}},
	}
	proof := storedMySQLServingAccess{
		Attempt:          ref,
		EndpointRevision: endpoint.Revision,
		CandidateAccess:  transcript.access.ModRevision,
		Scope: MySQLVerifyServingRequest{Grant: grant.Effect, GrantRevision: grantRevision, ObservedAt: observed,
			ServerVersion: "8.4.4", ServerUUID: endpoint.Request.Started.Started.Prepared.Storage.ServerUUID,
			Source: *loaded.state.Plan.RestoreArtifact, Consumers: loaded.state.Plan.Consumers},
		Review:            testInput("d"),
		ConsumerCount:     1,
		CredentialCount:   1,
		CertificateSHA256: cert,
		RecordedAt:        observed,
	}
	proofKey := mysqlServingAccessKey(ref.WorkID)
	raw, err := encode(mysqlServingAccessKind, proof)
	if err != nil {
		t.Fatal(err)
	}
	proofRevision := putRollbackJoined(t, store, proofKey, raw)
	loaded.view.Work.ReadRevision = store.revision
	at := loaded.view.Attempt.Attempt.Deadline.Add(time.Second)
	guards, err := repository.readInterruptedMySQLVerifyServingGuards(ctx, ref, loaded, endpoint, transcript, at)
	if err != nil || !slices.Contains(guards, keyvalue.Condition{Key: proofKey, ModRevision: proofRevision}) {
		t.Fatalf("inspection lost the original credential proof after its old deadline: %+v %v", guards, err)
	}
	proof.CertificateSHA256 = [32]byte{2}
	foreign, err := encode(mysqlServingAccessKind, proof)
	if err != nil {
		t.Fatal(err)
	}
	raced := &mvccStore{records: maps.Clone(store.records), revision: store.revision}
	putRollbackJoined(t, raced, proofKey, foreign)
	if result, err := raced.Transact(ctx, guards, []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: "/test/replacement-serving-inspection", Value: []byte("lease"),
	}}); err != nil || result.Succeeded {
		t.Fatalf("substituted credential proof raced the readback lease: %+v %v", result, err)
	}
	foreignRow := &keyvalue.KeyValue{Key: proofKey, Value: foreign, ModRevision: proofRevision, Version: 1}
	if err := validateInterruptedMySQLOriginalServingAccess(ref, loaded, endpoint, transcript, foreignRow, at); err == nil {
		t.Fatal("later replacement inspection accepted a different historical certificate")
	}
}
