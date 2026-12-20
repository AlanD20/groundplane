package backingchange

import (
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestMySQLServingAccessRecordsFreshProofAndReopensOnlyExactTerminalHistory(t *testing.T) {
	store, repository, ref, now := nativeCutoverFixture(t)
	key := mysqlServingAccessKey(ref.WorkID)
	endpointRevision, grantRevision := store.revision-1, store.revision
	observed := now.Add(time.Second)
	report := MySQLVerifyServingRequest{GrantRevision: grantRevision, ObservedAt: observed, Consumers: testInput("c")}
	access := PreparedMySQLServingAccess{
		basis: storedMySQLServingAccess{Attempt: ref, EndpointRevision: endpointRevision,
			CandidateAccess: endpointRevision - 1, Scope: report, ConsumerCount: 2, CredentialCount: 1, CertificateSHA256: [32]byte{1}},
	}
	access.Conditions = []keyvalue.Condition{{Key: key}}
	if _, err := access.PrepareProof(testInput("d"), observed.Add(time.Minute)); err == nil {
		t.Fatal("an old SQL observation could create a fresh serving proof")
	}
	mutation, err := access.PrepareProof(testInput("d"), observed)
	if err != nil {
		t.Fatal(err)
	}
	report.AccessProofRevision = store.commit(t, mutation)
	markFixtureFirstVersion(store, key)
	report.ObservedAt = observed.Add(time.Second)
	inputs := InstanceInputs{Access: []backupplanning.InstanceRestoreConsumer{
		{AttachID: "owner", CredentialAttachID: "owner"},
		{AttachID: "shared", CredentialAttachID: "owner"},
	}}
	servingRevision := report.AccessProofRevision + 1
	guard, err := repository.readMySQLTerminalServingAccess(
		t.Context(),
		ref,
		store.revision,
		endpointRevision,
		servingRevision,
		report,
		now,
		inputs,
	)
	if err != nil || guard != (keyvalue.Condition{Key: key, ModRevision: report.AccessProofRevision}) {
		t.Fatalf("the exact terminal proof did not reopen: %+v %v", guard, err)
	}
	if _, err := repository.readMySQLTerminalServingAccess(t.Context(), ref, store.revision, endpointRevision, servingRevision,
		report, now, InstanceInputs{}); err == nil {
		t.Fatal("an empty cohort accepted a connected serving proof")
	}
	report.Consumers = testInput("e")
	if _, err := repository.readMySQLTerminalServingAccess(t.Context(), ref, store.revision, endpointRevision, servingRevision, report, now, inputs); err == nil {
		t.Fatal("a different reviewed cohort reused terminal access proof")
	}
}

func TestMySQLReplacementServingProofOnlyReopensUnderItsLease(t *testing.T) {
	store, repository, ref, now := nativeCutoverFixture(t)
	ctx := t.Context()
	endpointRevision, grantRevision := store.revision-1, store.revision
	lease := store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: "/test/verify-serving-lease", Value: []byte("current lease"),
	}}})
	key := mysqlReplacementServingAccessKey(ref.WorkID, lease)
	at := now.Add(time.Second)
	report := MySQLVerifyServingRequest{GrantRevision: grantRevision, ObservedAt: at, Consumers: testInput("c")}
	access := PreparedMySQLServingAccess{
		basis: storedMySQLServingAccess{Attempt: ref, EndpointRevision: endpointRevision,
			CandidateAccess: endpointRevision - 1, Scope: report, ConsumerCount: 1, CredentialCount: 1,
			CertificateSHA256: [32]byte{1}, LeaseRevision: lease},
		proofKey: key,
	}
	proof, err := access.PrepareProof(testInput("d"), at)
	if err != nil {
		t.Fatal(err)
	}
	report.AccessProofRevision = store.commit(t, proof)
	markFixtureFirstVersion(store, key)
	report.ObservedAt = at.Add(time.Second)
	inputs := InstanceInputs{
		Access: []backupplanning.InstanceRestoreConsumer{{AttachID: "owner", CredentialAttachID: "owner"}},
	}
	servingRevision := report.AccessProofRevision + 1
	guard, err := repository.readMySQLTerminalServingAccessForLease(
		ctx,
		ref,
		store.revision,
		endpointRevision,
		servingRevision,
		report,
		now,
		inputs,
		lease,
	)
	if err != nil || guard != (keyvalue.Condition{Key: key, ModRevision: report.AccessProofRevision}) {
		t.Fatalf("the exact replacement proof did not reopen: %+v %v", guard, err)
	}
	for _, invalidLease := range []int64{0, lease + 1} {
		if _, err := repository.readMySQLTerminalServingAccessForLease(ctx, ref, store.revision, endpointRevision, servingRevision,
			report, now, inputs, invalidLease); err == nil {
			t.Fatal("a replacement proof reopened under different authority")
		}
	}
}
