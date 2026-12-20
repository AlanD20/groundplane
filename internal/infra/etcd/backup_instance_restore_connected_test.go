package etcd

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/attachments"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingchange"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

const (
	rotateRestoreConsumer  = "rotate-connected-credential"
	publishRestoreConsumer = "publish-connected-restore"
	reprobeRestoreConsumer = "reprobe-connected-restore"
)

func TestDirectPostgresRestoreBlocksFenceWhenReviewedPasswordRotates(t *testing.T) {
	testInstanceRestoreSelectionAndWork(t, false, false, rotateRestoreConsumer)
}

func TestDirectPostgresConnectedRestorePublishesServingAndDesiredAtomically(t *testing.T) {
	testInstanceRestoreSelectionAndWork(t, true, false, publishRestoreConsumer)
}

func TestDirectPostgresConnectedRestoreRecoversWithoutOriginalServingProbe(t *testing.T) {
	testInstanceRestoreSelectionAndWork(t, true, false, reprobeRestoreConsumer)
}

func seedPostgresRestoreConsumers(
	t *testing.T,
	store *memoryHierarchyStore,
	backing backingservices.Record,
	prefix string,
	count int,
) {
	t.Helper()
	seedPostgresRestoreConsumerEnvironment(
		t,
		store,
		backing,
		ids.New(ids.KindTenant),
		ids.New(ids.KindProject),
		prefix,
		count,
	)
}

func seedPostgresRestoreConsumerEnvironment(t *testing.T, store *memoryHierarchyStore, backing backingservices.Record,
	tenant, project, prefix string, count int,
) {
	t.Helper()
	now := time.Date(2026, 8, 23, 12, 0, 0, 0, time.UTC)
	environment := ids.New(ids.KindEnvironment)
	var mutations []keyvalue.Mutation
	put := func(key string, raw []byte, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		mutations = append(mutations, keyvalue.Mutation{Type: keyvalue.MutationPut, Key: key, Value: raw})
	}
	raw, err := hierarchy.EncodeTenant(
		hierarchy.TenantRecord{ID: tenant, Slug: "consumer-tenant", Name: "Consumer tenant"},
	)
	put(hierarchy.TenantKey(tenant), raw, err)
	raw, err = hierarchy.EncodeProject(hierarchy.ProjectRecord{
		ID: project, TenantID: tenant, Kind: hierarchy.ProjectKindTenant, Slug: "consumer-project", Name: "Consumer project",
	})
	put(hierarchy.ProjectKey(project), raw, err)
	raw, err = hierarchy.EncodeEnvironment(hierarchy.EnvironmentRecord{
		ID: environment, ProjectID: project, Name: "consumer-env", NetworkPool: "10.0.0.0/24",
		VolumeDir:         "/data/" + tenant + "/" + project + "/" + environment,
		ProvisioningState: hierarchy.EnvironmentProvisioningReady, CreateTaskID: ids.New(ids.KindTask), CreatedAt: now,
	})
	put(hierarchy.EnvironmentKey(environment), raw, err)
	raw, err = backupruntime.EncodeEnvironmentMutationEpochRecord(
		backupruntime.EnvironmentMutationEpochRecord{EnvironmentID: environment},
	)
	put(hierarchy.EnvironmentMutationEpochKey(environment), raw, err)
	for i := range count {
		appendPostgresRestoreConsumer(t, backing, environment, fmt.Sprintf("%s-%d", prefix, i+1), now, put)
	}
	if written, err := store.Transact(t.Context(), nil, mutations); err != nil || !written.Succeeded {
		t.Fatalf("seed connected restore consumers: %v", err)
	}
}

func appendPostgresRestoreConsumer(t *testing.T, backing backingservices.Record, environment, name string,
	now time.Time, put func(string, []byte, error),
) {
	t.Helper()
	id := ids.New(ids.KindAttach)
	owner := attachments.Record{ID: id, CredentialAttachID: id, Name: name, ServiceID: ids.New(ids.KindService),
		EnvironmentID: environment, BackingProjectID: backing.ProjectID, BackingEnvironmentID: backing.EnvironmentID,
		BackingServiceID: backing.ServiceID, BackingNetworkID: backing.BackingNetworkID, Status: core.AttachReady,
		Operation: attachments.AttachOperationProvision, TaskID: ids.New(ids.KindTask), CreatedAt: now,
		FactSets: []attachments.FactSetMetadata{
			{Facts: []attachments.FactDefinition{{Key: "pg_PASSWORD", Secret: true}}},
		}}
	raw, err := attachments.EncodeAttachRecord(owner)
	put(attachments.AttachKey(id), raw, err)
	for _, key := range []string{
		attachments.AttachOwnerKey(environment, id),
		attachments.AttachServiceKey(owner.ServiceID, id),
		attachments.AttachBackingProjectKey(backing.ProjectID, id),
		attachments.AttachBackingServiceKey(backing.ServiceID, id),
	} {
		put(key, []byte(id), nil)
	}
	facts, err := attachments.NewAttachEncryptedFacts(
		id,
		1,
		"age-x25519",
		"sha256",
		[]byte("first opaque fixture password envelope"),
	)
	if err != nil {
		t.Fatal(err)
	}
	raw, err = attachments.EncodeAttachEncryptedFacts(facts)
	put(attachments.AttachFactsKey(id), raw, err)
	digest := strings.Repeat("a", 64)
	raw, err = attachments.EncodeAppliedBinding(attachments.AppliedBinding{
		TaskID: owner.TaskID, WorkItemID: ids.New(ids.KindWorkItem), OperationID: ids.New(ids.KindOperation),
		Input: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: digest}, AuthoredSpecSHA256: digest,
		Consumer: owner, Credential: owner, Facts: &facts,
	})
	put(attachments.AppliedBindingKey(id), raw, err)
}

func verifyPostgresRotationInvalidatesFence(t *testing.T, queue *workqueue.Repository, ledger *backingchange.Repository,
	ref backingchange.AttemptRef, consumers []backupplanning.InstanceRestoreConsumer,
	at time.Time, commit func(...workqueue.Change) int64,
) {
	t.Helper()
	ctx := t.Context()
	legacyRevision := reportConnectedRestoreCapability(t, queue, ref.Executor, false, commit)
	if _, err := ledger.PrepareInstanceGrant(ctx, ref, legacyRevision, 2, at); err == nil {
		t.Fatal("general Backing Change Ready granted the first connected predecessor fence")
	}
	currentRevision := reportConnectedRestoreCapability(t, queue, ref.Executor, true, commit)
	fence, err := ledger.PrepareInstanceGrant(ctx, ref, currentRevision, 2, at)
	if err != nil {
		t.Fatalf("explicit connected Ready could not prepare the predecessor fence: %v", err)
	}
	if len(consumers) != 1 || consumers[0].CredentialAttachID != consumers[0].AttachID {
		t.Fatalf("expected one current connected credential owner, got %d", len(consumers))
	}
	consumer := consumers[0]
	factsKey := attachments.AttachFactsKey(consumer.AttachID)
	for _, reviewed := range []keyvalue.Condition{
		{Key: attachments.AttachKey(consumer.AttachID), ModRevision: consumer.AttachRevision},
		{Key: attachments.AppliedBindingKey(consumer.AttachID), ModRevision: consumer.AppliedBindingRevision},
		{Key: factsKey, ModRevision: consumer.FactsRevision},
	} {
		if !slices.Contains(fence.Change.Conditions, reviewed) {
			t.Fatalf("predecessor fence omitted its current consumer guard for %s", reviewed.Key)
		}
	}
	next, err := attachments.NewAttachEncryptedFacts(consumer.AttachID, 1, "age-x25519", "sha256",
		[]byte("rotated opaque fixture password envelope"))
	if err != nil {
		t.Fatal(err)
	}
	raw, err := attachments.EncodeAttachEncryptedFacts(next)
	if err != nil {
		t.Fatal(err)
	}
	rev := commit(
		workqueue.Change{Conditions: []keyvalue.Condition{{Key: factsKey, ModRevision: consumer.FactsRevision}},
			Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: factsKey, Value: raw}}},
	)
	if result, err := queue.Commit(ctx, fence.Change); err != nil || result.Succeeded {
		t.Fatalf("prepared fence committed after its credential generation changed: %v", err)
	}
	if _, err := ledger.PrepareInstanceGrant(ctx, ref, rev, 2, at); err == nil {
		t.Fatal("fresh fence grant accepted a password generation the candidate never verified")
	}
	native, err := ledger.PrepareGrant(ctx, ref, rev, 2, at)
	if err != nil || native.ReplayRevision != 0 {
		t.Fatalf("failed connected fence left a committed effect grant: %v", err)
	}
}

func verifyConnectedRestoreAdmissionNeedsCapability(
	t *testing.T,
	queue *workqueue.Repository,
	ledger *backingchange.Repository,
	item workexecution.Item,
	identity workexecution.Identity,
	at time.Time,
	commit func(...workqueue.Change) int64,
) {
	t.Helper()
	ctx := t.Context()
	entries, err := queue.ScanReady(ctx, item.Placement, "")
	if err != nil || len(entries.Entries) != 1 {
		t.Fatalf("connected work did not enter the native scheduler: %v", err)
	}
	candidate, err := queue.ReadCandidate(ctx, entries.Entries[0], identity, at, nil)
	if err != nil || candidate.Wait != nil {
		t.Fatalf("general scheduler did not advertise ordinary Backing Change eligibility: %v", err)
	}
	assignment := candidate.Assignment
	_, err = ledger.ReadUnassignedAuthority(ctx, workqueue.View{
		Task: assignment.Task, Item: assignment.Item, ReadRevision: assignment.ReadRevision,
	}, true)
	if err == nil {
		t.Fatal("general Backing Change Ready authorized connected restore assignment")
	}
	reportConnectedRestoreCapability(t, queue, identity, true, commit)
}

func reportConnectedRestoreCapability(
	t *testing.T,
	queue *workqueue.Repository,
	identity workexecution.Identity,
	connected bool,
	commit func(...workqueue.Change) int64,
) int64 {
	t.Helper()
	snapshot, err := queue.ReadExecutor(
		t.Context(),
		workexecution.Placement{Executor: identity.Executor, HostID: identity.HostID},
	)
	if err != nil {
		t.Fatal(err)
	}
	snapshot.Record.BackingPostgresConnected = connected
	next, err := workqueue.PrepareAvailability(
		snapshot,
		identity,
		true,
		snapshot.Record.Capacity,
		snapshot.Record.UnavailableOperations,
	)
	if err != nil {
		t.Fatal(err)
	}
	return commit(next)
}
