package agent

import (
	"runtime"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelpercontainer"
)

func TestBackingChangeReadinessRequiresReconciledStagingAndWorker(t *testing.T) {
	client := &Client{executionWorkers: &executionWorkers{}}
	stream := &quiescenceStream{}
	report := func(expectGeneral, expectConnected, expectStopped, expectManaged bool) {
		t.Helper()
		if err := client.sendReady(stream); err != nil {
			t.Fatal(err)
		}
		ready := stream.sent[len(stream.sent)-1].GetReady()
		if ready.GetBackingChangeReady() != expectGeneral ||
			ready.GetBackingPostgresConnectedReady() != expectConnected {
			t.Fatalf(
				"Backing readiness general=%t connected=%t, want general=%t connected=%t",
				ready.GetBackingChangeReady(),
				ready.GetBackingPostgresConnectedReady(),
				expectGeneral,
				expectConnected,
			)
		}
		if ready.GetBackingPostgresStoppedCleanupReady() != expectStopped ||
			ready.GetBackingPostgresRecoveredAdoptionReady() != expectStopped {
			t.Fatalf(
				"stopped and recovered adoption readiness must follow the configured local cleanup worker: %v",
				ready,
			)
		}
		expectOriginalRecovery := expectStopped && client.executionWorkers.backingChanges.volumeRoot != ""
		if ready.GetBackingPostgresOriginalRecoveryReady() != expectOriginalRecovery {
			t.Fatalf(
				"original recovery readiness = %t, want %t",
				ready.GetBackingPostgresOriginalRecoveryReady(),
				expectOriginalRecovery,
			)
		}
		expectDirectMySQL := expectConnected && runtime.GOOS == "linux" &&
			environmentpath.ValidateRoot(client.executionWorkers.backingChanges.volumeRoot) == nil
		if ready.GetBackingMysqlDirectReady() != expectDirectMySQL {
			t.Fatalf("Direct MySQL readiness = %t, want %t", ready.GetBackingMysqlDirectReady(), expectDirectMySQL)
		}
		if ready.GetBackingPostgresManagedReady() != expectManaged {
			t.Fatalf(
				"Managed PostgreSQL readiness = %t, want %t",
				ready.GetBackingPostgresManagedReady(),
				expectManaged,
			)
		}
		if ready.GetBackingPostgresManagedRollbackReady() != expectManaged {
			t.Fatalf(
				"Managed PostgreSQL rollback readiness = %t, want %t",
				ready.GetBackingPostgresManagedRollbackReady(),
				expectManaged,
			)
		}
		if ready.GetBackingPostgresManagedFenceRecoveryReady() != expectManaged {
			t.Fatalf(
				"Managed PostgreSQL fence recovery readiness = %t, want %t",
				ready.GetBackingPostgresManagedFenceRecoveryReady(),
				expectManaged,
			)
		}
		if ready.GetBackingPostgresManagedPrivateCleanupReady() != expectManaged {
			t.Fatalf(
				"Managed PostgreSQL private cleanup readiness = %t, want %t",
				ready.GetBackingPostgresManagedPrivateCleanupReady(),
				expectManaged,
			)
		}
	}
	report(false, false, false, false)
	client.staging = &backupStagingState{ready: true}
	report(false, false, false, false)
	client.executionWorkers.backingChanges = &backingChangeSession{}
	report(true, false, false, false)
	client.executionWorkers.backingChanges.compose = &composehelpercontainer.Executor{}
	report(true, false, false, false)
	client.executionWorkers.backingChanges.native = &nativeExchange{}
	report(true, true, false, false)
	client.executionWorkers.backingChanges.rollback = runner.New(nil)
	report(true, true, true, false)
	client.executionWorkers.backingChanges.volumeRoot = "/groundplane/volumes"
	report(true, true, true, false)
	client.executionWorkers.backingChanges.materializer = unusedManagedPostgresProvisionFiles{}
	report(true, true, true, true)
	client.executionWorkers.backingChanges.volumeRoot = "/"
	report(true, true, true, false)
	client.executionWorkers.backingChanges.volumeRoot = "/groundplane/volumes"
	client.staging.reinspect.Store(true)
	report(false, false, false, false)
}
