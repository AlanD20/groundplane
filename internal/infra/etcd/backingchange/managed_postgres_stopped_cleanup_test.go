package backingchange

import (
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/hierarchy"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
)

func TestManagedPostgresStoppedCleanupRejectsLatePlacementEffects(t *testing.T) {
	for _, action := range []struct {
		name string
		key  func(string) string
	}{
		{"transfer", managedPostgresCandidateTransferKey},
		{"placement", managedPostgresDormantCandidateAdmissionKey},
		{"verification", managedPostgresVerifiedCandidateKey},
	} {
		t.Run(action.name, func(t *testing.T) {
			ctx := t.Context()
			store, repository, ref, now := nativeCutoverFixture(t)
			grant, err := repository.PrepareGrant(ctx, ref, store.revision, 1, now)
			if err != nil {
				t.Fatal(err)
			}
			grantRevision := store.commit(t, grant.Change)
			replacement := ref.Executor
			replacement.Generation++
			executor, err := workqueue.EncodeExecutor(workqueue.ExecutorRecord{
				Identity: replacement, ProcessGeneration: [16]byte{2}, Ready: true,
				Capacity: 1, MaxConcurrentTasks: 1, MaxParallelOperationsPerTask: 1,
				Operations: []workexecution.Operation{workexecution.BackingChange},
			})
			if err != nil {
				t.Fatal(err)
			}
			revision := store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
				Type: keyvalue.MutationPut, Key: workqueue.ExecutorKey(replacement), Value: executor,
			}}})
			loaded, err := repository.load(ctx, ref, revision)
			if err != nil {
				t.Fatal(err)
			}
			// The production restore publication rewrites these epochs with
			// the lifecycle locks. The generic fixture seeds them earlier.
			for _, lock := range loaded.state.Locks {
				key := hierarchy.EnvironmentMutationEpochKey(lock.EnvironmentID)
				epoch := *store.at(key, loaded.state.LockRevision)
				epoch.ModRevision = loaded.state.LockRevision
				store.records[key] = append(store.records[key], epoch)
			}
			guards, unused, err := repository.readManagedPostgresStoppedVerificationAbsence(ctx, ref.WorkID, revision)
			if err != nil || !unused {
				t.Fatalf("unused Managed placement was rejected: %t %v", unused, err)
			}
			at := now.Add(time.Second)
			// Exercise the atomic grant boundary independently of the already
			// validated private checkpoint and sealed input readers.
			expected := storedPostgresInterruptedStoppedCleanupGrant{
				storedPostgresInterruptedCleanupGrant: storedPostgresInterruptedCleanupGrant{
					Attempt: ref, Replacement: replacement, Plan: loaded.state.Cutover.Plan,
					CandidateGrantRevision: grantRevision, RecordedAt: at,
				},
				ShutdownRevision: revision, ManagedEndpointInput: testInput("8"),
			}
			transfer, _, err := repository.readManagedPostgresStoppedTransfer(
				ctx,
				revision,
				expected,
				*loaded.state.Cutover.Pending,
				executionplan.PostgresRecoveryObservation{},
				executionplan.PostgresShutdownObservation{},
				loaded.view.Attempt.Attempt.Deadline,
			)
			if err != nil || transfer.ModRevision != 0 {
				t.Fatalf("unused Managed transfer did not reopen as absent: %+v %v", transfer, err)
			}
			guards = append(guards, transfer)
			placement, _, err := repository.readManagedPostgresStoppedPlacement(
				ctx,
				revision,
				expected,
				managedStoppedPlacementAuthority{},
				change.PostgresStorageIdentity{},
				time.Time{},
				time.Time{},
			)
			if err != nil || placement.ModRevision != 0 {
				t.Fatalf("unused Managed placement did not reopen as absent: %+v %v", placement, err)
			}
			guards = append(guards, placement)
			_, replay, prepared, err := repository.prepareStoppedCleanupGrant(ctx, loaded, expected, guards)
			if err != nil || replay != 0 || len(prepared.Mutations) != 1 {
				t.Fatalf("stopped Managed cleanup did not prepare a guarded admission: %+v %v", prepared, err)
			}
			store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
				Type: keyvalue.MutationPut, Key: action.key(ref.WorkID), Value: []byte("durable action"),
			}}})
			if result, err := store.Transact(ctx, prepared.Conditions, prepared.Mutations); err != nil ||
				result.Succeeded {
				t.Fatalf("late Managed action passed the cleanup admission CAS: %+v %v", result, err)
			}
			cleanup, err := repository.PrepareInterruptedPostgresStoppedCleanup(
				ctx,
				ref,
				store.revision,
				replacement,
				at,
			)
			if (err != nil) != (action.name != "verification") ||
				cleanup.CandidateGrantRevision != 0 || len(cleanup.Change.Mutations) != 0 {
				t.Fatalf("later evidence did not exclude stopped cleanup delivery: %+v %v", cleanup, err)
			}
			readback := executionplan.InterruptedPostgresStoppedReadback{
				ShutdownRevision:          revision,
				AdoptionDestinationAbsent: true,
			}
			if _, err := repository.PrepareInterruptedPostgresStoppedResult(ctx, ref, store.revision, replacement, readback, at); err == nil {
				t.Fatal("late Managed action allowed a stopped cleanup settlement")
			}
		})
	}
}

func TestManagedPostgresStoppedCleanupReopensExactAdmittedTransfer(t *testing.T) {
	ctx := t.Context()
	store, repository, ref, now := nativeCutoverFixture(t)
	initial, err := repository.PrepareGrant(ctx, ref, store.revision, 1, now)
	if err != nil {
		t.Fatal(err)
	}
	grantRevision := store.commit(t, initial.Change)
	// Use a typed stopped checkpoint at the validated reader boundary.
	recovery := executionplan.PostgresRecoveryObservation{PayloadDevice: 1, PayloadInode: 2, DataInode: 3}
	shutdown := executionplan.PostgresShutdownObservation{FinishedAt: now.Add(time.Second)}
	expected := storedPostgresInterruptedStoppedCleanupGrant{
		storedPostgresInterruptedCleanupGrant: storedPostgresInterruptedCleanupGrant{
			Attempt: ref, CandidateGrantRevision: grantRevision, RecordedAt: now.Add(3 * time.Second),
		},
		RecoveryRevision: grantRevision + 1, ShutdownRevision: grantRevision + 2, ManagedEndpointInput: testInput("8"),
	}
	store.commit(t, workqueue.Change{})
	store.commit(t, workqueue.Change{})
	exact := storedManagedPostgresCandidateTransfer{
		Attempt: ref, Effect: initial.Effect, AuthorityInput: expected.ManagedEndpointInput,
		GrantRevision: grantRevision, RecoveryRevision: expected.RecoveryRevision, ShutdownRevision: expected.ShutdownRevision,
		Storage:      change.PostgresStorageIdentity{Device: recovery.PayloadDevice, Inode: recovery.DataInode},
		PayloadInode: recovery.PayloadInode, AdmittedAt: now.Add(2 * time.Second),
	}
	key := managedPostgresCandidateTransferKey(ref.WorkID)
	read := func(record storedManagedPostgresCandidateTransfer) (keyvalue.Condition, int64, error) {
		t.Helper()
		wire, err := encode(managedPostgresCandidateTransferKind, record)
		if err != nil {
			t.Fatal(err)
		}
		revision := store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
			Type: keyvalue.MutationPut, Key: key, Value: wire,
		}}})
		markFixtureFirstVersion(store, key)
		condition, _, err := repository.readManagedPostgresStoppedTransfer(ctx, revision, expected, initial.Effect,
			recovery, shutdown, now.Add(time.Minute))
		return condition, revision, err
	}
	if guard, revision, err := read(exact); err != nil ||
		guard != (keyvalue.Condition{Key: key, ModRevision: revision}) {
		t.Fatalf("exact transfer did not reopen with a positive guard: %+v %v", guard, err)
	}
	for _, corrupt := range []func(*storedManagedPostgresCandidateTransfer){
		func(record *storedManagedPostgresCandidateTransfer) { record.Attempt.AttemptID = "" },
		func(record *storedManagedPostgresCandidateTransfer) { record.Storage.Inode++ },
		func(record *storedManagedPostgresCandidateTransfer) { record.PayloadInode++ },
		func(record *storedManagedPostgresCandidateTransfer) { record.AuthorityInput = testInput("9") },
		func(record *storedManagedPostgresCandidateTransfer) { record.ShutdownRevision-- },
		func(record *storedManagedPostgresCandidateTransfer) { record.AdmittedAt = now },
	} {
		record := exact
		corrupt(&record)
		if _, _, err := read(record); err == nil {
			t.Fatal("foreign transfer authorized Managed stopped cleanup")
		}
	}
}
