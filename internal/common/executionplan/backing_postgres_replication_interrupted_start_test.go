package executionplan

import (
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestInterruptedPostgresServingActivationRequiresCommittedBoot(t *testing.T) {
	attempt, _, _, _ := postgresReplicationBridgeWireFixture()
	transfer, storage, createGrant, created := postgresServingCreateWireFixture(t, attempt)
	createGrant.Replay = true
	standby := transfer.ShutdownGrant.Promotion.Intent.Standby
	proof, err := created.Reference(createGrant, storage, standby)
	if err != nil {
		t.Fatal(err)
	}
	grant := PostgresReplicationServingStartGrant{
		Effect: createGrant.Effect, Created: created, CreatedEvidence: proof, CreatedRevision: createGrant.Revision + 1,
		Revision: createGrant.Revision + 2, AdmittedAt: created.ObservedAt.Add(time.Second),
		ExpiresAt: created.ObservedAt.Add(9 * time.Second), Replay: true,
	}
	network, err := networkname.New(ids.New(ids.KindNetwork))
	if err != nil {
		t.Fatal(err)
	}
	started := PostgresReplicationServingStarted{
		GrantRevision: grant.Revision, CreatedEvidence: proof, StartedAt: grant.AdmittedAt.Add(time.Second),
		ObservedAt: grant.ExpiresAt.Add(-time.Second), Network: network,
		NetworkID: strings.Repeat("a", 64), EndpointID: strings.Repeat("b", 64),
		Address: netip.MustParseAddr("10.55.1.3"), Identity: transfer.Shutdown.Checkpoint,
	}
	started.Identity.FlushLSN = "F/100"
	startedEvidence, err := started.Reference(grant, transfer.Shutdown)
	if err != nil {
		t.Fatal(err)
	}
	start := &PostgresReplicationInterruptedStartScope{
		Created: created, CreatedRevision: grant.CreatedRevision, CreatedEvidence: proof, CreatedRecordedAt: created.ObservedAt,
		Grant: &grant, Started: &started, StartedRevision: grant.Revision + 1, StartedEvidence: startedEvidence,
	}
	create := &PostgresReplicationInterruptedCreateScope{
		Storage: storage, ArtifactID: created.Candidate.ArtifactID, Grant: &createGrant, Start: start,
	}
	shutdown := &PostgresReplicationInterruptedShutdownScope{Storage: &PostgresReplicationInterruptedStorageScope{
		Shutdown: transfer.Shutdown, Create: create,
	}}
	scope := PostgresReplicationBridgeRetirementScope{
		Forward: attempt,
		WriterFenceRecovery: &PostgresReplicationWriterFenceRecovery{
			Verified: standby, Intent: backingchange.PostgresReplicationWriterFenceIntent{Binding: backingchange.PostgresReplicationWriterFenceBinding{
				Serving: backingchange.PostgresReplicationEndpoint{
					NetworkID:  started.NetworkID,
					EndpointID: strings.Repeat("c", 64),
				},
			}},
			VerifyFinalData: &PostgresReplicationVerifyFinalDataRecoveryScope{
				BeforeEnable: &PostgresReplicationBeforeEnableScope{
					Promotion: &PostgresReplicationInterruptedPromotionScope{Shutdown: shutdown},
				},
			},
		},
	}
	scope.Forward.Deadline = grant.ExpiresAt
	if !validInterruptedStartScope(scope, create) {
		t.Fatal("activation scope rejected the exact committed Started receipt")
	}
	start.StartedEvidence = start.CreatedEvidence
	if validInterruptedStartScope(scope, create) {
		t.Fatal("activation scope accepted a different receipt proof")
	}
	start.StartedEvidence = startedEvidence
	readback := started
	readback.ObservedAt = grant.ExpiresAt.Add(time.Second)
	readback.Identity.FlushLSN = "F/101"
	activation := PostgresReplicationInterruptedStartReport{Activate: true, Observation: &readback}
	if !validInterruptedStartReport(scope, shutdown, activation) ||
		!validInterruptedStartReport(scope, shutdown, PostgresReplicationInterruptedStartReport{ReadInput: true}) {
		t.Fatal("activation scope did not permit runtime input and exact live readback")
	}
	for _, report := range []PostgresReplicationInterruptedStartReport{
		{Activate: true},
		{Activate: true, ReadInput: true, Observation: &readback},
		{Activate: true, Grant: &grant, Observation: &readback},
		{Activate: true, Admit: true, Observation: &readback},
		{Admit: true},
		{Grant: &grant, Observation: &readback},
	} {
		if validInterruptedStartReport(scope, shutdown, report) {
			t.Fatalf("activation scope accepted a different Start action: %+v", report)
		}
	}
	for _, change := range []func(*PostgresReplicationServingStarted){
		func(got *PostgresReplicationServingStarted) { got.StartedAt = got.StartedAt.Add(time.Second) },
		func(got *PostgresReplicationServingStarted) { got.NetworkID = strings.Repeat("d", 64) },
		func(got *PostgresReplicationServingStarted) { got.EndpointID = strings.Repeat("d", 64) },
		func(got *PostgresReplicationServingStarted) { got.Address = netip.MustParseAddr("10.55.1.4") },
		func(got *PostgresReplicationServingStarted) { got.Identity.Timeline++ },
		func(got *PostgresReplicationServingStarted) { got.Identity.FlushLSN = "F/FF" },
		func(got *PostgresReplicationServingStarted) { got.ObservedAt = started.ObservedAt.Add(-time.Second) },
		func(got *PostgresReplicationServingStarted) { got.ObservedAt = grant.ExpiresAt.Add(-time.Millisecond) },
	} {
		bad := readback
		change(&bad)
		if validInterruptedStartReport(
			scope,
			shutdown,
			PostgresReplicationInterruptedStartReport{Activate: true, Observation: &bad},
		) {
			t.Fatalf("activation accepted a changed live readback: %+v", bad)
		}
	}
	t.Run("Managed continuation must bind the active boot", func(t *testing.T) {
		scope.Plan.Mode = backingchange.Managed
		create.ManagedInput = workexecution.Input{ID: grant.Effect.Plan.ID, SHA256: strings.Repeat("a", 64)}
		lease := PostgresReplicationInterruptedManagedEndpointScope{
			ActivationRevision: start.StartedRevision + 1, ServingFloor: readback,
			GrantRevision: start.StartedRevision + 2, DispatchRevision: start.StartedRevision + 3,
			ContinuationRevision: start.StartedRevision + 4, AdmittedAt: readback.ObservedAt.Add(time.Second),
			ExpiresAt: readback.ObservedAt.Add(time.Minute),
		}
		start.ManagedEndpoint = &lease
		if !validInterruptedStartScope(scope, create) ||
			!validInterruptedStartReport(scope, shutdown, PostgresReplicationInterruptedStartReport{ReadInput: true}) ||
			validInterruptedStartReport(scope, shutdown, activation) {
			t.Fatal("Managed continuation did not isolate its authorized actions")
		}
		for _, change := range []func(*PostgresReplicationInterruptedManagedEndpointScope){
			func(got *PostgresReplicationInterruptedManagedEndpointScope) {
				got.ActivationRevision = start.StartedRevision
			},
			func(got *PostgresReplicationInterruptedManagedEndpointScope) {
				got.ContinuationRevision = got.DispatchRevision - 1
			},
			func(got *PostgresReplicationInterruptedManagedEndpointScope) { got.ExpiresAt = got.AdmittedAt },
			func(got *PostgresReplicationInterruptedManagedEndpointScope) {
				got.ServingFloor.EndpointID = strings.Repeat("d", 64)
			},
		} {
			foreign := lease
			change(&foreign)
			start.ManagedEndpoint = &foreign
			if validInterruptedStartScope(scope, create) {
				t.Fatal("Managed continuation accepted altered lease or endpoint custody")
			}
		}
		start.ManagedEndpoint = nil
	})
	start.Started = nil
	if validInterruptedStartReport(scope, shutdown, activation) || validInterruptedStartScope(scope, create) {
		t.Fatal("an incomplete Started receipt authorized activation")
	}
}
