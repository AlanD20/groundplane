package executionplan

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func verifyPostgresReplicationStandbyRecoveryWire(t *testing.T, scope PostgresReplicationBridgeRetirementScope) {
	t.Helper()
	protected := *scope.ProtectedSourceRecovery
	scope.ProtectedSourceRecovery = &protected
	evidence := func(digit string) workexecution.Input {
		return workexecution.Input{ID: scope.Forward.Input.ID, SHA256: strings.Repeat(digit, 64)}
	}
	seed := protected.SeedReceipt
	observedAt := protected.SourceReceipt.ObservedAt
	place := backingchange.PostgresReplicationStandbyPlacement{
		ImageReference: "postgres:16.13-alpine@sha256:" + strings.Repeat("a", 64),
		ImageID:        "sha256:" + strings.Repeat("b", 64), NetworkID: scope.Created.NetworkID,
		Address: scope.Review.Bridge.StandbyAddress, StageVolume: seed.Launch.StageVolume,
		StageStorage: seed.Launch.StageStorage, DataStorage: seed.Data, ManifestSHA256: seed.ManifestSHA256,
		AccessVolume:  "gp-pg-standby-access-" + strings.ToLower(scope.Forward.ID),
		AccessStorage: backingchange.PostgresStorageIdentity{Device: 1, Inode: 500},
		StandbyConfig: protected.Materials.StandbyConfig,
	}
	create := backingchange.PostgresReplicationStandbyCreateGrant{
		Revision: protected.SourceReceiptRevision + 1, AdmittedAt: observedAt,
		ExpiresAt: observedAt.Add(time.Second), Replay: true,
		Preflight: backingchange.PostgresReplicationStandbyCreatePreflight{
			Placement: place, MaterialRevision: protected.Install.MaterialRevision, MaterialEvidence: protected.Install.MaterialEvidence,
			SourceReceiptRevision: protected.SourceReceiptRevision, SourceReceiptEvidence: protected.SourceReceiptEvidence,
			NameVacant: true, AccessVolumeVacant: true, ObservedAt: observedAt,
		},
	}
	standby := &PostgresReplicationStandbyRecovery{Create: create, CreateEvidence: evidence("a")}
	protected.Standby = standby
	delivery, err := EncodePostgresReplicationBridgeRetirementDelivery(scope)
	if err != nil {
		t.Fatal(err)
	}
	absent := backingchange.PostgresReplicationStandbyRecoveryObservation{
		CreateRevision: create.Revision, State: backingchange.PostgresReplicationStandbyAbsent,
		AccessVolumePresent: true, ObservedAt: scope.Forward.Deadline,
	}
	if _, err := EncodePostgresReplicationStandbyRecoveryRequest(delivery.Scope, absent); err != nil {
		t.Fatalf("created access volume without a candidate was rejected: %v", err)
	}
	createdAt := observedAt.Add(100 * time.Millisecond)
	created := backingchange.PostgresReplicationStandbyCreatedObservation{
		Placement: place, GrantRevision: create.Revision, ContainerID: strings.Repeat("f", 64),
		CreatedAt: createdAt, ObservedAt: createdAt, CreatedOnly: true,
	}
	standby.Created, standby.CreatedRevision, standby.CreatedEvidence = created, create.Revision+1, evidence("b")
	standby.CreatedRecordedAt = createdAt
	standby.Preparation = backingchange.PostgresReplicationStandbyPreparation{
		Plan: scope.Forward.Input, Seed: scope.SeedRecovery.SeedReceiptEvidence, SeedReceiptRevision: scope.SeedRecovery.SeedReceiptRevision,
		ProtectedAccess: place.StandbyConfig, Source: scope.Review.Source, SourceIdentity: protected.SourceReceipt.Source,
		ContainerID: created.ContainerID, ImageReference: place.ImageReference, ImageID: place.ImageID,
		Network: scope.Review.Bridge.Network, NetworkID: place.NetworkID, SourceEndpointID: scope.AttachRecovery.Attached.SourceEndpointID,
		SourceAddress: scope.Review.Bridge.SourceAddress, StandbyAddress: place.Address, ObservedAt: createdAt,
	}
	launchedAt := createdAt.Add(100 * time.Millisecond)
	standby.Launch = backingchange.PostgresReplicationStandbyLaunch{
		ContainerID: created.ContainerID, ImageID: place.ImageID, NetworkID: place.NetworkID, Address: place.Address,
		ManifestSHA256: place.ManifestSHA256, SeedReceiptRevision: scope.SeedRecovery.SeedReceiptRevision,
		ProtectedAccessRevision: standby.CreatedRevision, ObservedAt: launchedAt,
	}
	standby.LaunchRevision, standby.LaunchEvidence = standby.CreatedRevision+1, evidence("c")
	standby.LaunchRecordedAt, standby.LaunchExpiresAt = launchedAt, launchedAt.Add(time.Second)
	delivery, err = EncodePostgresReplicationBridgeRetirementDelivery(scope)
	if err != nil {
		t.Fatal(err)
	}
	running := backingchange.PostgresReplicationStandbyRecoveryObservation{
		CreateRevision: create.Revision, CreatedRevision: standby.CreatedRevision, LaunchRevision: standby.LaunchRevision,
		State: backingchange.PostgresReplicationStandbyRunning, ContainerID: created.ContainerID, EndpointID: strings.Repeat("e", 64),
		CreatedAt: createdAt, StartedAt: launchedAt.Add(100 * time.Millisecond), ObservedAt: scope.Forward.Deadline,
		AccessVolumePresent: true,
	}
	report, err := EncodePostgresReplicationStandbyRecoveryRequest(delivery.Scope, running)
	if err != nil {
		t.Fatal(err)
	}
	stopRevision, stopEvidence := standby.LaunchRevision+1, evidence("d")
	reply, err := EncodePostgresReplicationBridgeRetirementReply(report, PostgresReplicationBridgeRetirementResult{
		StandbyObservation: &running, Revision: stopRevision, Evidence: stopEvidence,
	})
	if err != nil {
		t.Fatal(err)
	}
	got, err := OpenPostgresReplicationBridgeRetirementReply(reply, report, scope.Replacement)
	if err != nil || got.StandbyObservation == nil || !got.StandbyObservation.Equal(running) {
		t.Fatalf("running observation ACK changed the proof: %v", err)
	}
	foreign := running
	foreign.ContainerID = scope.Review.Source.Target.ContainerID
	if _, err := EncodePostgresReplicationStandbyRecoveryRequest(delivery.Scope, foreign); err == nil {
		t.Fatal("standby recovery accepted the original primary as standby")
	}
	verifyPostgresReplicationStandbyStopWire(t, scope, running, stopRevision, stopEvidence)
}

func verifyPostgresReplicationStandbyStopWire(t *testing.T, scope PostgresReplicationBridgeRetirementScope,
	running backingchange.PostgresReplicationStandbyRecoveryObservation, revision int64, evidence workexecution.Input,
) {
	t.Helper()
	scope.ProtectedSourceRecovery.Standby.Stop = &PostgresReplicationStandbyStop{
		Observation: running,
		Revision:    revision,
		Evidence:    evidence,
	}
	delivery, err := EncodePostgresReplicationBridgeRetirementDelivery(scope)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := EncodePostgresReplicationStandbyRecoveryRequest(delivery.Scope, running); err == nil {
		t.Fatal("standby stop delivery reopened observation")
	}
	lookup, err := EncodePostgresReplicationStandbyStopRequest(delivery.Scope, nil)
	if err != nil {
		t.Fatal(err)
	}
	grant := backingchange.PostgresReplicationStandbyStopGrant{
		Observation: running, ObservationRevision: revision, Actor: scope.Replacement, Revision: revision + 1,
		AdmittedAt: running.ObservedAt, ExpiresAt: running.ObservedAt.Add(time.Second),
	}
	proof := workexecution.Input{ID: scope.Forward.Input.ID, SHA256: strings.Repeat("2", 64)}
	if _, err := EncodePostgresReplicationBridgeRetirementReply(lookup, PostgresReplicationBridgeRetirementResult{
		StandbyStopGrant: &grant, Revision: grant.Revision, Evidence: proof,
	}); err != nil {
		t.Fatal(err)
	}
	exited, exitCode := running, 0
	exited.State, exited.EndpointID, exited.ExitCode = backingchange.PostgresReplicationStandbyExited, "", &exitCode
	exited.ObservedAt, exited.FinishedAt = grant.AdmittedAt.Add(time.Second), grant.AdmittedAt.Add(time.Second)
	stopped := backingchange.PostgresReplicationStandbyStopped{
		GrantRevision: grant.Revision,
		Actor:         scope.Replacement,
		Observation:   exited,
	}
	if _, err := EncodePostgresReplicationStandbyStopRequest(delivery.Scope, &stopped); err != nil {
		t.Fatal(err)
	}
	verifyPostgresReplicationStandbyRemovalWire(t, scope, stopped)
	verifyPostgresReplicationStandbyStopRetryWire(t, scope, grant, proof)
	stopped.Observation.StartedAt = stopped.Observation.StartedAt.Add(time.Nanosecond)
	if _, err := EncodePostgresReplicationStandbyStopRequest(delivery.Scope, &stopped); err == nil {
		t.Fatal("different boot accepted for standby stop")
	}
}
