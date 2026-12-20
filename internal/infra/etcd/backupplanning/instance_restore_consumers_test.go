package backupplanning

import (
	"context"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/attachments"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingservices"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/deletions"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func TestCaptureInstanceRestoreConsumersSealsDependenciesAndCreation(t *testing.T) {
	const readRevision = 10
	backing := backingservices.BackupOwner{Record: backingservices.Record{
		ProjectID: ids.New(ids.KindProject), EnvironmentID: ids.New(ids.KindEnvironment),
		ServiceID: ids.New(ids.KindService), BackingNetworkID: ids.New(ids.KindNetwork),
	}, ReadRevision: readRevision}
	rows := instanceConsumerTestRows{t: t, revision: readRevision, values: make(map[string]keyvalue.KeyValue)}
	write := func(key string, raw []byte) {
		rows.values[key] = keyvalue.KeyValue{Key: key, ModRevision: 7, Value: raw}
	}
	environment := ids.New(ids.KindEnvironment)
	project, tenant := ids.New(ids.KindProject), ids.New(ids.KindTenant)
	tenantRaw, err := hierarchy.EncodeTenant(hierarchy.TenantRecord{ID: tenant, Slug: "tenant", Name: "Tenant"})
	if err != nil {
		t.Fatal(err)
	}
	write(hierarchy.TenantKey(tenant), tenantRaw)
	projectRaw, err := hierarchy.EncodeProject(hierarchy.ProjectRecord{
		ID: project, TenantID: tenant, Kind: hierarchy.ProjectKindTenant, Slug: "project", Name: "Project",
	})
	if err != nil {
		t.Fatal(err)
	}
	write(hierarchy.ProjectKey(project), projectRaw)
	environmentRaw, err := hierarchy.EncodeEnvironment(hierarchy.EnvironmentRecord{
		ID: environment, ProjectID: project, Name: "app-env", NetworkPool: "10.0.0.0/24",
		VolumeDir:         "/data/" + tenant + "/" + project + "/" + environment,
		ProvisioningState: hierarchy.EnvironmentProvisioningReady, CreateTaskID: ids.New(ids.KindTask), CreatedAt: time.Now().UTC(),
	})
	if err != nil {
		t.Fatal(err)
	}
	write(hierarchy.EnvironmentKey(environment), environmentRaw)
	epochRaw, err := backupruntime.EncodeEnvironmentMutationEpochRecord(
		backupruntime.EnvironmentMutationEpochRecord{EnvironmentID: environment},
	)
	if err != nil {
		t.Fatal(err)
	}
	write(hierarchy.EnvironmentMutationEpochKey(environment), epochRaw)
	connect := func(name string) attachments.Record {
		id := ids.New(ids.KindAttach)
		return attachments.Record{ID: id, Name: name, CredentialAttachID: id, ServiceID: ids.New(ids.KindService),
			EnvironmentID: environment, BackingProjectID: backing.ProjectID,
			BackingEnvironmentID: backing.EnvironmentID, BackingServiceID: backing.ServiceID,
			BackingNetworkID: backing.BackingNetworkID, Status: core.AttachReady,
			Operation: attachments.AttachOperationProvision, TaskID: ids.New(ids.KindTask), CreatedAt: time.Now().UTC()}
	}
	credential, consumer, grant := connect("owner"), connect("reuses-credential"), connect("granted-database")
	credential.GrantAttachIDs = []string{grant.ID}
	fact := []attachments.FactDefinition{{Key: "RolePassword", Secret: true}}
	credential.FactSets = []attachments.FactSetMetadata{{Facts: fact}, {GrantAttachID: grant.ID, Facts: fact}}
	consumer.CredentialAttachID, consumer.FactSets = credential.ID, credential.FactSets
	facts, err := attachments.NewAttachEncryptedFacts(
		credential.ID, 1, "age-x25519", "sha256", []byte("opaque test ciphertext"),
	)
	if err != nil {
		t.Fatal(err)
	}
	rawFacts, err := attachments.EncodeAttachEncryptedFacts(facts)
	if err != nil {
		t.Fatal(err)
	}
	factsKey := attachments.AttachFactsKey(credential.ID)
	write(factsKey, rawFacts)
	write(attachments.AttachCredentialByKey(credential.ID, consumer.ID), []byte(consumer.ID))
	grantKey := attachments.AttachGrantedByKey(grant.ID, credential.ID)
	write(grantKey, []byte(credential.ID))
	digest := strings.Repeat("a", 64)
	for _, connection := range []attachments.Record{credential, consumer, grant} {
		raw, err := attachments.EncodeAttachRecord(connection)
		if err != nil {
			t.Fatal(err)
		}
		write(attachments.AttachKey(connection.ID), raw)
		for _, key := range []string{
			attachments.AttachOwnerKey(connection.EnvironmentID, connection.ID),
			attachments.AttachServiceKey(connection.ServiceID, connection.ID),
			attachments.AttachBackingProjectKey(backing.ProjectID, connection.ID),
			attachments.AttachBackingServiceKey(backing.ServiceID, connection.ID),
		} {
			write(key, []byte(connection.ID))
		}
		binding := attachments.AppliedBinding{TaskID: connection.TaskID, WorkItemID: ids.New(ids.KindWorkItem),
			OperationID: ids.New(
				ids.KindOperation,
			), Input: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: digest},
			AuthoredSpecSHA256: digest, Consumer: connection, Credential: connection}
		if connection.ID != grant.ID {
			binding.Credential, binding.Grants, binding.Facts = credential, []attachments.Record{grant}, &facts
		}
		raw, err = attachments.EncodeAppliedBinding(binding)
		if err != nil {
			t.Fatal(err)
		}
		write(attachments.AppliedBindingKey(connection.ID), raw)
	}
	// This unrelated Backing Project cannot contribute members or guards.
	unrelated := attachments.AttachBackingProjectKey(ids.New(ids.KindProject), ids.New(ids.KindAttach))
	write(unrelated, []byte("broken outside the selected scope"))
	capture := func() (InstanceRestoreConsumerSelection, error) {
		return captureInstanceRestoreConsumers(context.Background(), &restoreSnapshot{
			fixedSnapshotStore: fixedSnapshotStore{store: rows, revision: readRevision}, conditions: map[string]int64{},
		}, backing)
	}
	selection, err := capture()
	if err != nil {
		t.Fatal(err)
	}
	if selection.ReadRevision != readRevision || len(selection.Consumers) != 3 ||
		!slices.IsSortedFunc(selection.Consumers, func(left, right InstanceRestoreConsumer) int {
			return strings.Compare(left.AttachID, right.AttachID)
		}) {
		t.Fatalf("unexpected closure: %#v", selection.Consumers)
	}
	consumerIndex := slices.IndexFunc(selection.Consumers, func(value InstanceRestoreConsumer) bool {
		return value.AttachID == consumer.ID
	})
	if consumerIndex < 0 {
		t.Fatal("credential consumer is missing")
	}
	ref := selection.Consumers[consumerIndex]
	if ref.EnvironmentID != environment || ref.ProjectID != project || ref.TenantID != tenant ||
		ref.CredentialAttachID != credential.ID || ref.FactsRevision != 7 ||
		ref.FactsCiphertextSHA256 != facts.CiphertextSHA256 || !slices.Equal(ref.GrantAttachIDs, []string{grant.ID}) {
		t.Fatalf("unexpected credential reference: %#v", ref)
	}
	zoneKey := attachments.BackingZoneCreationKey(backing.BackingNetworkID)
	deletionKey := deletions.TombstoneKey(string(deletions.DeletionTargetEnvironment), environment)
	zoneDeletionKey := deletions.TombstoneKey(string(deletions.DeletionTargetZone), backing.BackingNetworkID)
	attachDeletion := deletions.TombstoneKey("attach", consumer.ID)
	canonicalGuards := []string{zoneKey, factsKey, attachments.AttachKey(grant.ID), attachments.AttachKey(consumer.ID),
		attachments.AppliedBindingKey(consumer.ID), attachDeletion, deletionKey, zoneDeletionKey}
	for _, key := range canonicalGuards {
		if !slices.ContainsFunc(selection.Conditions, func(guard keyvalue.Condition) bool {
			return guard.Key == key && guard.ModRevision == rows.values[key].ModRevision
		}) {
			t.Fatalf("missing compare for %s", key)
		}
	}
	derivedIndexes := []string{attachments.AttachBackingProjectKey(backing.ProjectID, consumer.ID),
		attachments.AttachBackingServiceKey(
			backing.ServiceID,
			consumer.ID,
		), attachments.AttachOwnerKey(environment, consumer.ID),
		attachments.AttachServiceKey(
			consumer.ServiceID,
			consumer.ID,
		), attachments.AttachCredentialByKey(credential.ID, consumer.ID), grantKey}
	for _, key := range derivedIndexes {
		if slices.ContainsFunc(selection.Conditions, func(guard keyvalue.Condition) bool { return guard.Key == key }) {
			t.Fatalf("duplicated canonical authority with derived index %s", key)
		}
		present := rows.values[key]
		delete(rows.values, key)
		if _, err := capture(); err == nil {
			t.Fatalf("accepted an incomplete binding missing index %s", key)
		}
		rows.values[key] = present
	}
	if slices.ContainsFunc(
		selection.Conditions,
		func(guard keyvalue.Condition) bool { return guard.Key == unrelated },
	) {
		t.Fatal("compared an unrelated project")
	}
	future := rows
	future.revision = readRevision + 1
	future.values = maps.Clone(rows.values)
	if err := keyvalue.CheckExactConditions(t.Context(), future, selection.Conditions, future.revision); err != nil {
		t.Fatalf("unchanged canonical authorities failed recheck: %v", err)
	}
	for _, key := range canonicalGuards {
		future.values = maps.Clone(rows.values)
		changed := future.values[key]
		changed.Key, changed.ModRevision = key, future.revision
		future.values[key] = changed
		if err := keyvalue.CheckExactConditions(t.Context(), future, selection.Conditions, future.revision); err == nil {
			t.Fatalf("concurrent change at %s escaped the compacted authority", key)
		}
	}
	write(deletionKey, []byte("deletion owns consumer"))
	if _, err := capture(); err == nil {
		t.Fatal("accepted a ready Attach during deletion of its Environment")
	}
	delete(rows.values, deletionKey)
	write(zoneDeletionKey, []byte("deletion owns zone"))
	if _, err := capture(); err == nil {
		t.Fatal("accepted a ready Attach during deletion of its Backing Zone")
	}
	delete(rows.values, zoneDeletionKey)
	write(attachDeletion, []byte("deletion owns Attach"))
	if _, err := capture(); err == nil {
		t.Fatal("accepted a ready Attach during its own deletion")
	}
}

type instanceConsumerTestRows struct {
	t        *testing.T
	revision int64
	values   map[string]keyvalue.KeyValue
}

func (rows instanceConsumerTestRows) Get(context.Context, string) (*keyvalue.GetResult, error) {
	rows.t.Fatal("snapshot must use fixed-revision reads")
	return nil, nil
}

func (rows instanceConsumerTestRows) GetMany(
	_ context.Context,
	request keyvalue.GetManyRequest,
) (*keyvalue.GetManyResult, error) {
	if request.Revision != rows.revision {
		rows.t.Fatalf("read at revision %d, want %d", request.Revision, rows.revision)
	}
	values := make([]*keyvalue.KeyValue, len(request.Keys))
	for index, key := range request.Keys {
		if row, exists := rows.values[key]; exists {
			row.Value = slices.Clone(row.Value)
			values[index] = &row
		}
	}
	return &keyvalue.GetManyResult{ReadRevision: rows.revision, Values: values}, nil
}

func (rows instanceConsumerTestRows) Range(
	_ context.Context,
	request keyvalue.RangeRequest,
) (*keyvalue.RangeResult, error) {
	if request.Revision != rows.revision {
		rows.t.Fatalf("range at revision %d, want %d", request.Revision, rows.revision)
	}
	var selected []keyvalue.KeyValue
	for key, row := range rows.values {
		if strings.HasPrefix(key, request.Prefix) {
			row.Value = slices.Clone(row.Value)
			selected = append(selected, row)
		}
	}
	slices.SortFunc(selected, func(left, right keyvalue.KeyValue) int { return strings.Compare(left.Key, right.Key) })
	return &keyvalue.RangeResult{ReadRevision: rows.revision, Values: selected}, nil
}
