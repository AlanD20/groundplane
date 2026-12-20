package backingchange

import (
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/attachments"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestPostgresCandidateAccessRetainsOnlyReviewedCurrentEncryptedOwners(t *testing.T) {
	store := &mvccStore{records: map[string][]keyvalue.KeyValue{}}
	repository, err := NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	plan := change.Plan{
		BackingProject: ids.New(ids.KindProject),
		Environment:    ids.New(ids.KindEnvironment),
		Service:        ids.New(ids.KindService),
	}
	environment, project, tenant := ids.New(ids.KindEnvironment), ids.New(ids.KindProject), ids.New(ids.KindTenant)
	network, taskID := ids.New(ids.KindNetwork), ids.New(ids.KindTask)
	connect := func(name string) attachments.Record {
		id := ids.New(ids.KindAttach)
		return attachments.Record{ID: id, Name: name, CredentialAttachID: id,
			EnvironmentID: environment, ServiceID: ids.New(ids.KindService), BackingProjectID: plan.BackingProject,
			BackingEnvironmentID: plan.Environment, BackingServiceID: plan.Service, BackingNetworkID: network,
			Status: core.AttachReady, Operation: attachments.AttachOperationProvision, TaskID: taskID, CreatedAt: time.Now().UTC(),
			FactSets: []attachments.FactSetMetadata{
				{Facts: []attachments.FactDefinition{{Key: "pg_PASSWORD", Secret: true}}},
			}}
	}
	owner, destination, alias := connect("owner"), connect("destination"), connect("alias")
	owner.GrantAttachIDs = []string{destination.ID}
	owner.FactSets = append(
		owner.FactSets,
		attachments.FactSetMetadata{GrantAttachID: destination.ID, Facts: owner.FactSets[0].Facts},
	)
	alias.CredentialAttachID, alias.FactSets = owner.ID, owner.FactSets
	facts := make(map[string]attachments.EncryptedFacts)
	var seed workqueue.Change
	put := func(key string, raw []byte, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		seed.Mutations = append(seed.Mutations, keyvalue.Mutation{Type: keyvalue.MutationPut, Key: key, Value: raw})
	}
	for _, record := range []attachments.Record{owner, destination} {
		encrypted, err := attachments.NewAttachEncryptedFacts(
			record.ID,
			1,
			"age-x25519",
			"sha256",
			[]byte("ciphertext for "+record.Name),
		)
		if err != nil {
			t.Fatal(err)
		}
		facts[record.ID] = encrypted
		raw, err := attachments.EncodeAttachEncryptedFacts(encrypted)
		put(attachments.AttachFactsKey(record.ID), raw, err)
	}
	for _, record := range []attachments.Record{owner, destination, alias} {
		raw, err := attachments.EncodeAttachRecord(record)
		put(attachments.AttachKey(record.ID), raw, err)
		credential := owner
		grants := []attachments.Record{destination}
		if record.ID == destination.ID {
			credential, grants = destination, nil
		}
		value := facts[credential.ID]
		binding := attachments.AppliedBinding{TaskID: taskID, WorkItemID: ids.New(ids.KindWorkItem),
			OperationID: ids.New(ids.KindOperation), Input: testInput("a"), AuthoredSpecSHA256: strings.Repeat("a", 64),
			Consumer: record, Credential: credential, Facts: &value, Grants: grants}
		raw, err = attachments.EncodeAppliedBinding(binding)
		put(attachments.AppliedBindingKey(record.ID), raw, err)
	}
	revision := store.commit(t, seed)
	digest := func(key string) string {
		t.Helper()
		value := store.at(key, revision)
		sum := sha256.Sum256(value.Value)
		return hex.EncodeToString(sum[:])
	}
	var reviewed []backupplanning.InstanceRestoreConsumer
	for _, record := range []attachments.Record{owner, destination, alias} {
		credential := owner
		if record.ID == destination.ID {
			credential = destination
		}
		reviewed = append(
			reviewed,
			backupplanning.InstanceRestoreConsumer{AttachID: record.ID, EnvironmentID: environment,
				ProjectID: project, TenantID: tenant, ServiceID: record.ServiceID,
				AttachRevision: revision, AttachSHA256: digest(attachments.AttachKey(record.ID)), AppliedBindingRevision: revision,
				AppliedBindingSHA256: digest(attachments.AppliedBindingKey(record.ID)),
				CredentialAttachID:   credential.ID, CredentialRevision: revision, CredentialSHA256: digest(attachments.AttachKey(credential.ID)),
				FactsRevision: revision, FactsCiphertextSHA256: facts[credential.ID].CiphertextSHA256, GrantAttachIDs: credential.GrantAttachIDs},
		)
	}
	slices.SortFunc(reviewed, func(left, right backupplanning.InstanceRestoreConsumer) int {
		return strings.Compare(left.AttachID, right.AttachID)
	})
	plan.Consumers, err = InstanceConsumerReference(ids.New(ids.KindPlan), reviewed)
	if err != nil {
		t.Fatal(err)
	}
	access, err := repository.readPostgresCandidateAccess(t.Context(), plan, reviewed, revision)
	if err != nil || len(access.Credentials) != 2 || len(access.Consumers) != 3 || len(access.Conditions) != 8 {
		t.Fatalf("current closure did not resolve exactly two encrypted owners: %v", err)
	}
	ownerIndex := slices.IndexFunc(
		access.Credentials,
		func(row PostgresCandidateCredential) bool { return row.Owner.Record.ID == owner.ID },
	)
	if ownerIndex < 0 || !slices.EqualFunc(access.Credentials[ownerIndex].Grants, []string{destination.ID},
		func(grant keyvalue.Versioned[attachments.Record], id string) bool { return grant.Record.ID == id }) {
		t.Fatal("reviewed additional database grant was changed or widened")
	}
	buffer := access.Credentials[ownerIndex].Facts.Record.Ciphertext
	access.Clear()
	for _, value := range buffer {
		if value != 0 {
			t.Fatal("clearing sealed access retained ciphertext bytes")
		}
	}
	omitted := slices.DeleteFunc(
		slices.Clone(reviewed),
		func(row backupplanning.InstanceRestoreConsumer) bool { return row.AttachID == destination.ID },
	)
	excluded := plan
	excluded.Consumers, err = InstanceConsumerReference(plan.Consumers.ID, omitted)
	if err != nil {
		t.Fatal(err)
	}
	if resolved, err := repository.readPostgresCandidateAccess(t.Context(), excluded, omitted, revision); err == nil ||
		len(resolved.Credentials) != 0 {
		t.Fatal("candidate access admitted a grant outside the sealed closure")
	}
	key := attachments.AttachFactsKey(owner.ID)
	store.commit(
		t,
		workqueue.Change{
			Mutations: []keyvalue.Mutation{
				{Type: keyvalue.MutationPut, Key: key, Value: store.at(key, revision).Value},
			},
		},
	)
	if resolved, err := repository.readPostgresCandidateAccess(t.Context(), plan, reviewed, store.revision); err == nil ||
		len(resolved.Credentials) != 0 {
		t.Fatal("candidate access substituted a new credential generation after review")
	}
}
