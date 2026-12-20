package backingchange

import (
	"context"
	"strings"
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/attachments"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backupplanning"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestDirectMySQLAdmissionRequiresCurrentCapabilityAndEmptyConsumerIndexes(t *testing.T) {
	ctx := t.Context()
	store := &mvccStore{records: make(map[string][]keyvalue.KeyValue)}
	projectID, serviceID, networkID := ids.New(ids.KindProject), ids.New(ids.KindService), ids.New(ids.KindNetwork)
	prefixes := []string{
		attachments.AttachBackingProjectPrefix(projectID),
		attachments.AttachBackingServiceKey(serviceID, ""),
	}
	ledger, err := NewRepository(mysqlAdmissionStore{mvccStore: store})
	if err != nil {
		t.Fatal(err)
	}
	identity := workexecution.Identity{
		Executor:   workexecution.Agent,
		HostID:     ids.New(ids.KindHost),
		AgentID:    ids.New(ids.KindAgent),
		Generation: 1,
	}
	executorKey := workqueue.ExecutorKey(identity)
	executor := workqueue.ExecutorRecord{Identity: identity, ProcessGeneration: [16]byte{1}, Ready: true, Capacity: 1,
		MaxConcurrentTasks: 1, MaxParallelOperationsPerTask: 1, Operations: []workexecution.Operation{workexecution.BackingChange},
		BackingPostgresConnected: true}
	updateExecutor := func() int64 {
		t.Helper()
		value, err := workqueue.EncodeExecutor(executor)
		if err != nil {
			t.Fatal(err)
		}
		return store.commit(
			t,
			workqueue.Change{
				Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationPut, Key: executorKey, Value: value}},
			},
		)
	}
	loaded := snapshot{
		state: storedState{Plan: change.Plan{Mode: change.Direct, BackingProject: projectID, Service: serviceID}},
	}
	read := func() ([]keyvalue.Condition, error) {
		loaded.view.Work.ReadRevision = store.revision
		return ledger.readDirectMySQLPlacementGuards(ctx, loaded, networkID, identity.HostID, nil)
	}
	updateExecutor()
	if _, err := read(); err == nil {
		t.Fatal("generic Backing Change and connected PostgreSQL readiness admitted MySQL")
	}
	executor.BackingMySQLDirect = true
	executorRevision := updateExecutor()
	guards, err := read()
	if err != nil || len(guards) != 4 {
		t.Fatalf("read MySQL assignment guards: %+v %v", guards, err)
	}
	for _, prefix := range prefixes {
		consumer := prefix + ids.New(ids.KindAttach)
		store.commit(
			t,
			workqueue.Change{
				Mutations: []keyvalue.Mutation{
					{Type: keyvalue.MutationPut, Key: consumer, Value: []byte("new consumer owner")},
				},
			},
		)
		write := []keyvalue.Mutation{
			{Type: keyvalue.MutationPut, Key: "/test/mysql-assignment", Value: []byte("attempt")},
		}
		if saved, err := store.Transact(ctx, guards, write); err != nil || saved.Succeeded {
			t.Fatalf("assignment lost its consumer race guard: %+v %v", saved, err)
		}
		if _, err := read(); err == nil {
			t.Fatal("fresh read admitted MySQL while one reverse index shows an Attach")
		}
		store.commit(
			t,
			workqueue.Change{Mutations: []keyvalue.Mutation{{Type: keyvalue.MutationDelete, Key: consumer}}},
		)
	}
	loaded.view.ActiveAttempt = true
	loaded.view.Attempt.Attempt.Executor, loaded.view.ExecutorRevision = identity, executorRevision
	if _, err := read(); err != nil {
		t.Fatalf("the exact capable process could not Start: %v", err)
	}
	executor.Identity.Generation++
	executor.ProcessGeneration[0]++
	loaded.view.ExecutorRevision = updateExecutor()
	if _, err := read(); err == nil {
		t.Fatal("a replacement process inherited Start even with its own MySQL capability")
	}
	if _, err := ledger.readDirectMySQLAdmissionGuards(ctx, loaded, InstanceInputs{Access: []backupplanning.InstanceRestoreConsumer{
		{AttachID: ids.New(ids.KindAttach)},
	}}, identity.HostID); err == nil {
		t.Fatal("connected MySQL restore admitted an unsealed runtime and consumer cohort")
	}
}

func TestMySQLAdmissionRechecksExactConnectedCohortAndRejectsCredentialRotation(t *testing.T) {
	ctx, at := t.Context(), time.Now().UTC()
	store := managedRollbackAdmissionStore{
		&rollbackZeroEffectStore{&mvccStore{records: map[string][]keyvalue.KeyValue{}}},
	}
	ledger, err := NewRepository(store)
	if err != nil {
		t.Fatal(err)
	}
	archive := testInput("8")
	plan := change.Plan{ID: ids.New(ids.KindPlan), Mode: change.Managed, Operation: change.RestoreInstance,
		BackingProject: ids.New(
			ids.KindProject,
		), Environment: ids.New(ids.KindEnvironment), Service: ids.New(ids.KindService),
		RecoveryPoint: ids.New(
			ids.KindRecoveryPoint,
		), PriorVolume: ids.New(ids.KindVolume), CandidateVolume: ids.New(ids.KindVolume),
		CandidateInput: testInput("9"), RestoreArtifact: &archive, Consumers: testInput("7")}
	_, scope := seedLockHierarchy(t, store.mvccStore, plan, at)
	identity := workexecution.Identity{
		Executor:   workexecution.Agent,
		HostID:     ids.New(ids.KindHost),
		AgentID:    ids.New(ids.KindAgent),
		Generation: 1,
	}
	topology, _ := managedPublicationAssignment(t, workexecution.Attempt{Executor: identity, StartedAt: &at}, plan)
	networkID := topology.Current.ConsumerNetwork.ID
	seedManagedRollbackConsumerInputs(
		t,
		store,
		plan,
		topology.Original.Primary,
		networkID,
		at,
		[]workexecution.Scope{scope},
	)
	planner := backupplanning.NewPlanner(store)
	selected, err := planner.PrepareInstanceRestoreConsumers(ctx, plan.BackingProject, store.revision)
	if err != nil || len(selected.Consumers) != 1 {
		t.Fatalf("read fixture Attach: %+v %v", selected, err)
	}
	id := selected.Consumers[0].AttachID
	attachKey, factsKey, bindingKey := attachments.AttachKey(
		id,
	), attachments.AttachFactsKey(
		id,
	), attachments.AppliedBindingKey(
		id,
	)
	attach, err := attachments.DecodeAttachRecord(store.at(attachKey, store.revision).Value)
	if err != nil {
		t.Fatal(err)
	}
	attach.FactSets = []attachments.FactSetMetadata{
		{Facts: []attachments.FactDefinition{{Key: "mysql_PASSWORD", Secret: true}}},
	}
	facts, err := attachments.NewAttachEncryptedFacts(id, 1, "age-x25519", "sha256", []byte("sealed test credential"))
	if err != nil {
		t.Fatal(err)
	}
	binding, err := attachments.DecodeAppliedBinding(store.at(bindingKey, store.revision).Value)
	if err != nil {
		t.Fatal(err)
	}
	binding.Consumer, binding.Credential, binding.Facts = attach, attach, &facts
	raw, err := attachments.EncodeAttachRecord(attach)
	writeManagedRollbackAdmissionValue(t, store, attachKey, raw, err)
	raw, err = attachments.EncodeAttachEncryptedFacts(facts)
	writeManagedRollbackAdmissionValue(t, store, factsKey, raw, err)
	raw, err = attachments.EncodeAppliedBinding(binding)
	writeManagedRollbackAdmissionValue(t, store, bindingKey, raw, err)
	raw, err = workqueue.EncodeExecutor(
		workqueue.ExecutorRecord{Identity: identity, ProcessGeneration: [16]byte{1}, Ready: true, Capacity: 1,
			MaxConcurrentTasks: 1, MaxParallelOperationsPerTask: 1, Operations: []workexecution.Operation{workexecution.BackingChange}, BackingMySQLDirect: true},
	)
	writeManagedRollbackAdmissionValue(t, store, workqueue.ExecutorKey(identity), raw, err)

	selected, err = planner.PrepareInstanceRestoreConsumers(ctx, plan.BackingProject, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	plan.Mode = change.Direct
	plan.Consumers, err = InstanceConsumerReference(plan.Consumers.ID, selected.Consumers)
	if err != nil {
		t.Fatal(err)
	}
	loaded := snapshot{state: storedState{Plan: plan}}
	read := func() ([]keyvalue.Condition, error) {
		loaded.view.Work.ReadRevision = store.revision
		return ledger.readDirectMySQLPlacementGuards(ctx, loaded, networkID, identity.HostID, selected.Consumers)
	}
	guards, err := read()
	if err != nil {
		t.Fatalf("exact connected MySQL closure was refused: %v", err)
	}
	// A byte-identical write is still a new protected credential generation.
	store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: factsKey, Value: store.at(factsKey, store.revision).Value,
	}}})
	if result, err := store.Transact(ctx, guards, []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: "/test/mysql-connected", Value: []byte("attempt"),
	}}); err != nil || result.Succeeded {
		t.Fatalf("connected MySQL admission raced an Attach generation change: %+v %v", result, err)
	}
	if _, err := read(); err == nil {
		t.Fatal("fresh MySQL assignment used a different credential generation under the reviewed cohort")
	}
}

// Read both reverse indexes at the same simulated MVCC point as the executor.
type mysqlAdmissionStore struct{ *mvccStore }

func (store mysqlAdmissionStore) Range(
	_ context.Context,
	request keyvalue.RangeRequest,
) (*keyvalue.RangeResult, error) {
	result := &keyvalue.RangeResult{ReadRevision: request.Revision, ResponseRevision: store.revision}
	for key := range store.records {
		if strings.HasPrefix(key, request.Prefix) {
			if value := store.at(key, request.Revision); value != nil {
				result.Values = append(result.Values, *value)
				break
			}
		}
	}
	return result, nil
}
