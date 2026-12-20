package agentregistration

import (
	"bytes"
	"slices"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/remotehost"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hostbindings"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/recordcodec"
	"github.com/AlanD20/groundplane/internal/infra/etcd/remotehosts"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestRemoteCatalogExpansionRetainsProcessAndWorkUntilReconciliation(t *testing.T) {
	ctx := t.Context()
	store := newMemoryTaskStore()
	repository := &Repository{store: store}
	host := remotehost.Host{
		ID: ids.New(ids.KindHost), Name: "remote", Generation: 1,
		Agent: &remotehost.AgentCredential{
			AgentID: ids.New(ids.KindAgent),
			Certificate: remotehost.CertificateCredential{
				Digest: [32]byte{1}, ExpiresAt: time.Now().UTC().Add(time.Hour),
			},
		},
	}
	binding, err := hostbindings.PrepareCreation(hostbindings.Binding{HostID: host.ID, AgentID: host.Agent.AgentID})
	if err != nil {
		t.Fatal(err)
	}
	hostKey := remotehosts.Key(host.ID)
	encoded := encodeCatalogFixture(t, "remote-host", host)
	binding.Mutations = append(
		binding.Mutations,
		keyvalue.Mutation{Type: keyvalue.MutationPut, Key: hostKey, Value: encoded},
	)
	commitCatalogFixture(t, store, binding.Conditions, binding.Mutations)
	stored, err := store.Get(ctx, hostKey)
	if err != nil || stored.Entry == nil {
		t.Fatalf("seed enrolled Host: %v", err)
	}
	auth := remotehost.Authorization{
		Identity:     host.Identity(host.Agent.AgentID),
		HostRevision: stored.Entry.ModRevision,
	}
	limits := workexecution.AgentConcurrency{Tasks: 2, OperationsPerTask: 1}
	process := [16]byte{1}
	catalog := []workexecution.Operation{workexecution.Release, workexecution.ServiceLifecycle}
	identity, err := repository.RegisterRemoteWorkProcess(ctx, auth, process, limits, catalog)
	if err != nil {
		t.Fatal(err)
	}
	executor := readCatalogExecutor(t, store, identity)
	unavailable := []workexecution.Operation{workexecution.Release}
	ready, err := workqueue.PrepareAvailability(executor, identity, true, limits.Capacity(), unavailable)
	if err != nil {
		t.Fatal(err)
	}
	commitCatalogFixture(t, store, ready.Conditions, ready.Mutations)

	work := workqueue.ClaimOwner{TaskID: ids.New(ids.KindTask), WorkItemID: ids.New(ids.KindWorkItem)}
	slotKey := workqueue.SlotKey(identity, 0)
	claimKey := workqueue.ClaimKey(workexecution.Claim{HostID: host.ID, ScopeID: ids.New(ids.KindService)})
	slotBytes := encodeCatalogFixture(t, "execution_slot", workqueue.Slot{
		TaskID: work.TaskID, WorkItemID: work.WorkItemID, AttemptID: ids.New(ids.KindAttempt),
	})
	claimBytes := encodeCatalogFixture(t, "execution_claim", work)
	reserved := commitCatalogFixture(t, store, nil, []keyvalue.Mutation{
		{Type: keyvalue.MutationPut, Key: slotKey, Value: slotBytes},
		{Type: keyvalue.MutationPut, Key: claimKey, Value: claimBytes},
	})

	changed := []workexecution.Operation{
		workexecution.Release,
		workexecution.ServiceRemoval,
		workexecution.ServiceLifecycle,
	}
	reconnected, err := repository.RegisterRemoteWorkProcess(ctx, auth, process, limits, changed)
	if err != nil || reconnected != identity {
		t.Fatalf("catalog expansion replaced the authenticated process: %v", err)
	}
	executor = readCatalogExecutor(t, store, identity)
	if executor.Record.Ready || executor.Record.Allows(workexecution.ServiceRemoval) ||
		!slices.Equal(executor.Record.UnavailableOperations, unavailable) {
		t.Fatalf("same-process reconnect granted work before reconciliation: %+v", executor.Record)
	}
	for key, bytesBefore := range map[string][]byte{slotKey: slotBytes, claimKey: claimBytes} {
		value, err := store.Get(ctx, key)
		if err != nil || value.Entry == nil || value.Entry.ModRevision != reserved ||
			!bytes.Equal(value.Entry.Value, bytesBefore) {
			t.Fatalf("reconnecting changed a reserved execution resource: %s %v", key, err)
		}
	}
	ready, err = workqueue.PrepareAvailability(executor, identity, true, limits.Capacity(), unavailable)
	if err != nil {
		t.Fatal(err)
	}
	commitCatalogFixture(t, store, ready.Conditions, ready.Mutations)
	executor = readCatalogExecutor(t, store, identity)
	if !executor.Record.Allows(workexecution.ServiceRemoval) || !executor.Record.Allows(
		workexecution.ServiceLifecycle,
	) || executor.Record.Allows(workexecution.Release) {
		t.Fatalf("reconciliation did not expose the new operation with existing limits: %+v", executor.Record)
	}
	for _, invalid := range [][]workexecution.Operation{
		catalog,
		{workexecution.Release, workexecution.ServiceRemoval, workexecution.Environment, workexecution.Network},
	} {
		if _, err := repository.RegisterRemoteWorkProcess(ctx, auth, process, limits, invalid); err == nil {
			t.Fatal("same-process reconnect removed an existing operation")
		}
	}
	stale := auth
	stale.HostRevision--
	if _, err := repository.RegisterRemoteWorkProcess(ctx, stale, process, limits, changed); err == nil {
		t.Fatal("remote reconnect accepted stale enrollment authority")
	}
	if _, err := repository.RegisterRemoteWorkProcess(ctx, auth, [16]byte{2}, limits, changed); err != nil {
		t.Fatal(err)
	}
	if _, err := repository.RegisterRemoteWorkProcess(ctx, auth, process, limits, changed); err == nil {
		t.Fatal("an old process reclaimed the replaced Agent")
	}
}

func TestLocalSameProcessReconnectKeepsItsOriginalCatalog(t *testing.T) {
	repository := &Repository{store: newMemoryTaskStore()}
	local := localAgentTestRecord(localAgentTestToken(7), taskJournalTime())
	if _, err := repository.CreateSingleton(t.Context(), local); err != nil {
		t.Fatal(err)
	}
	limits := workexecution.AgentConcurrency{Tasks: 1, OperationsPerTask: 1}
	catalog := []workexecution.Operation{workexecution.Release}
	process := [16]byte{1}
	if _, err := repository.RegisterWorkProcess(t.Context(), local.ID, local.Generation, process, limits, catalog); err != nil {
		t.Fatal(err)
	}
	if _, err := repository.RegisterWorkProcess(t.Context(), local.ID, local.Generation, process, limits,
		append(catalog, workexecution.ServiceRemoval)); err == nil {
		t.Fatal("local reconnect unexpectedly changed its operation policy")
	}
}

func TestConnectedPostgresCapabilityNeedsEachCurrentProcessReady(t *testing.T) {
	ctx := t.Context()
	store := newMemoryTaskStore()
	repository := &Repository{store: store}
	local := localAgentTestRecord(localAgentTestToken(7), taskJournalTime())
	if _, err := repository.CreateSingleton(ctx, local); err != nil {
		t.Fatal(err)
	}
	limits := workexecution.AgentConcurrency{Tasks: 1, OperationsPerTask: 1}
	catalog := []workexecution.Operation{workexecution.BackingChange}
	register := func(process byte) workexecution.Identity {
		t.Helper()
		identity, err := repository.RegisterWorkProcess(
			ctx,
			local.ID,
			local.Generation,
			[16]byte{process},
			limits,
			catalog,
		)
		if err != nil {
			t.Fatal(err)
		}
		return identity
	}
	report := func(identity workexecution.Identity, connected, managed, rollback, runtimeChange bool, unavailable []workexecution.Operation) workqueue.ExecutorRecord {
		t.Helper()
		executor := readCatalogExecutor(t, store, identity)
		executor.Record.BackingPostgresConnected = connected
		executor.Record.BackingPostgresManaged = managed
		executor.Record.BackingPostgresManagedRollback = rollback
		executor.Record.BackingPostgresRuntimeChange = runtimeChange
		ready, err := workqueue.PrepareAvailability(executor, identity, true, limits.Capacity(), unavailable)
		if err != nil {
			t.Fatal(err)
		}
		commitCatalogFixture(t, store, ready.Conditions, ready.Mutations)
		return readCatalogExecutor(t, store, identity).Record
	}
	first := register(1)
	if available := report(first, false, true, true, true, nil); !available.Allows(workexecution.BackingChange) ||
		available.BackingPostgresConnected || available.BackingPostgresManaged || available.BackingPostgresManagedRollback || available.BackingPostgresRuntimeChange {
		t.Fatal("general Backing Change readiness implied connected PostgreSQL capability")
	}
	if ready := report(first, true, false, true, false, nil); !ready.BackingPostgresConnected ||
		ready.BackingPostgresManaged ||
		ready.BackingPostgresManagedRollback ||
		ready.BackingPostgresRuntimeChange {
		t.Fatal("connected PostgreSQL readiness implied Managed PostgreSQL capability")
	}
	if ready := report(first, true, true, false, false, nil); !ready.BackingPostgresConnected ||
		!ready.BackingPostgresManaged ||
		ready.AllowsManagedPostgresRollback() ||
		ready.AllowsPostgresRuntimeChange() {
		t.Fatal("Managed restore readiness implied support for the newer rollback protocol")
	}
	if ready := report(first, true, true, true, true, nil); !ready.AllowsManagedPostgresRollback() ||
		!ready.AllowsPostgresRuntimeChange() {
		t.Fatal("explicit rollback or runtime-change support was lost")
	}
	if resumed := register(1); resumed != first {
		t.Fatal("same-process reconnect changed execution identity")
	}
	if ready := readCatalogExecutor(t, store, first).Record; ready.Ready || ready.BackingPostgresConnected ||
		ready.BackingPostgresManaged ||
		ready.BackingPostgresManagedRollback ||
		ready.BackingPostgresRuntimeChange {
		t.Fatal("same-process reconnect retained capability before a fresh Ready")
	}
	if blocked := report(first, true, true, true, true, catalog); blocked.BackingPostgresConnected ||
		blocked.BackingPostgresManaged ||
		blocked.BackingPostgresManagedRollback ||
		blocked.BackingPostgresRuntimeChange {
		t.Fatal("an unavailable Backing Change executor retained connected PostgreSQL capability")
	}
	report(first, true, true, true, true, nil)
	replaced := register(2)
	if ready := readCatalogExecutor(t, store, replaced).Record; replaced.Generation <= first.Generation ||
		ready.Ready || ready.BackingPostgresConnected || ready.BackingPostgresManaged || ready.BackingPostgresManagedRollback || ready.BackingPostgresRuntimeChange {
		t.Fatal("replacement process inherited the prior connected PostgreSQL capability")
	}
	if ordinary := report(replaced, false, false, false, false, nil); !ordinary.Allows(workexecution.BackingChange) ||
		ordinary.BackingPostgresConnected || ordinary.BackingPostgresManaged || ordinary.BackingPostgresManagedRollback || ordinary.BackingPostgresRuntimeChange {
		t.Fatal("replacement with only generic readiness inherited connected PostgreSQL capability")
	}
}

func readCatalogExecutor(
	t *testing.T,
	store *memoryTaskStore,
	identity workexecution.Identity,
) workqueue.ExecutorSnapshot {
	t.Helper()
	value, err := store.Get(t.Context(), workqueue.ExecutorKey(identity))
	if err != nil || value.Entry == nil {
		t.Fatalf("read registered executor: %v", err)
	}
	record, err := workqueue.DecodeExecutor(value.Entry.Value)
	if err != nil {
		t.Fatal(err)
	}
	return workqueue.ExecutorSnapshot{Record: record, Revision: value.Entry.ModRevision}
}

func encodeCatalogFixture[T any](t *testing.T, kind string, value T) []byte {
	t.Helper()
	encoded, err := recordcodec.Encode(kind, value)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}

func commitCatalogFixture(t *testing.T, store *memoryTaskStore, conditions []keyvalue.Condition,
	mutations []keyvalue.Mutation,
) int64 {
	t.Helper()
	result, err := store.Transact(t.Context(), conditions, mutations)
	if err != nil || !result.Succeeded {
		t.Fatalf("fixture transaction did not commit: %v", err)
	}
	return result.Revision
}
