package executionplan

import (
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"google.golang.org/protobuf/proto"
)

func TestPostgresReplicationStandbyPreparationPinsCreatedStorageAndSeed(t *testing.T) {
	attempt, scope, _, _ := postgresReplicationBridgeWireFixture()
	at := attempt.StartedAt.Add(time.Second)
	input := func(id, digit string) workexecution.Input {
		return workexecution.Input{ID: id, SHA256: strings.Repeat(digit, 64)}
	}
	request := PostgresReplicationStandbyPreparationRequest{VerifyCandidateRevision: scope.VerifyCandidateRevision,
		CreatedRevision: 49, CreatedEvidence: input(attempt.Input.ID, "e")}
	wire, err := EncodePostgresReplicationStandbyPreparationRequest(attempt, request)
	if err != nil {
		t.Fatal(err)
	}
	foreign := attempt.Executor
	foreign.Generation++
	if _, _, err := OpenPostgresReplicationStandbyPreparationRequest(wire, foreign); err == nil {
		t.Fatal("foreign generation reopened preparation")
	}
	stage, err := backingchange.PostgresReplicationSeedStageVolume(attempt.ID)
	if err != nil {
		t.Fatal(err)
	}
	seed := backingchange.PostgresReplicationSeedReceipt{LaunchRevision: 44,
		Launch: backingchange.PostgresReplicationSeedLaunch{
			SlotReceiptRevision: 43,
			SlotReceiptEvidence: input(attempt.Input.ID, "2"),
			CandidateInput:      input(ids.New(ids.KindPlan), "3"),
			CandidateVolume:     ids.New(ids.KindVolume),
			HelperContainerID:   strings.Repeat("a", 64),
			HelperConfigSHA256:  strings.Repeat("b", 64),
			StageVolume:         stage,
			StageStorage: backingchange.PostgresStorageIdentity{
				Device: 1,
				Inode:  80,
			},
			ObservedAt:  at,
			CreatedOnly: true,
		},
		Data: backingchange.PostgresStorageIdentity{Device: 1, Inode: 81}, ManifestSHA256: strings.Repeat("c", 64),
		StartedAt: at.Add(time.Second), ObservedAt: at.Add(2 * time.Second)}
	placement := backingchange.PostgresReplicationStandbyPlacement{
		ImageReference: "postgres:16.13-alpine@sha256:" + strings.Repeat("d", 64),
		ImageID: "sha256:" + strings.Repeat(
			"e",
			64,
		), NetworkID: strings.Repeat("f", 64), Address: netip.MustParseAddr("10.88.2.3"),
		StageVolume: stage, StageStorage: seed.Launch.StageStorage, DataStorage: seed.Data, ManifestSHA256: seed.ManifestSHA256,
		AccessVolume: "gp-pg-standby-access-" + strings.ToLower(
			attempt.ID,
		), AccessStorage: backingchange.PostgresStorageIdentity{Device: 1, Inode: 82},
		StandbyConfig: input(ids.New(ids.KindPlan), "4"),
	}
	created := backingchange.PostgresReplicationStandbyCreatedObservation{
		Placement:     placement,
		GrantRevision: 48,
		ContainerID:   strings.Repeat("5", 64),
		CreatedAt:     at.Add(3 * time.Second),
		ObservedAt:    at.Add(4 * time.Second),
		CreatedOnly:   true,
	}
	floor := postgres16protocol.ReplicationIdentity{SystemID: "886621221", Timeline: 1, FlushLSN: "0/1234"}
	prepared := backingchange.PostgresReplicationStandbyPreparation{
		Plan: attempt.Input, Seed: input(seed.Launch.CandidateInput.ID, "6"), SeedReceiptRevision: 45, ProtectedAccess: placement.StandbyConfig,
		SourceIdentity: floor, ContainerID: created.ContainerID, ImageReference: placement.ImageReference, ImageID: placement.ImageID,
		Network: ids.New(ids.KindNetwork), NetworkID: placement.NetworkID, SourceEndpointID: strings.Repeat("9", 64),
		SourceAddress: netip.MustParseAddr(
			"10.88.2.2",
		), StandbyAddress: placement.Address, ObservedAt: created.ObservedAt,
		Source: backingchange.PostgresReplicationRuntimePin{
			Target: backingchange.FenceTarget{Engine: backingchange.Postgres, ContainerID: strings.Repeat("7", 64),
				ImageID: "sha256:" + strings.Repeat(
					"8",
					64,
				), StartedAt: at.Add(-time.Hour), ProjectID: ids.New(ids.KindProject),
				EnvironmentID: ids.New(
					ids.KindEnvironment,
				), ServiceID: ids.New(ids.KindService), AppliedPlanID: ids.New(ids.KindPlan),
				RenderGeneration: 1, ComposeName: "postgres", DataVolumeID: ids.New(ids.KindVolume), DataVolumeKey: "pgdata"},
			Storage: backingchange.PostgresStorageIdentity{Device: 1, Inode: 2}, ConfigHash: strings.Repeat("a", 64),
		},
	}
	delivery := PostgresReplicationStandbyPreparationDelivery{
		Preparation: prepared,
		Created:     created,
		Seed:        seed,
		SourceFloor: floor,
		RecordedAt:  created.ObservedAt.Add(time.Second),
	}
	reply, err := EncodePostgresReplicationStandbyPreparationDelivery(wire, attempt.Executor, delivery)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := OpenPostgresReplicationStandbyPreparationDelivery(reply, wire, attempt.Executor); err != nil ||
		got != delivery {
		t.Fatalf("committed standby preparation did not round-trip: %v", err)
	}
	wrong := proto.CloneOf(wire)
	wrong.CreatedRevision++
	if _, err := OpenPostgresReplicationStandbyPreparationDelivery(reply, wrong, attempt.Executor); err == nil {
		t.Fatal("delivery satisfied another committed Created revision")
	}
	for _, mutate := range []func(*PostgresReplicationStandbyPreparationDelivery){
		func(value *PostgresReplicationStandbyPreparationDelivery) { value.Seed.Data.Inode++ },
		func(value *PostgresReplicationStandbyPreparationDelivery) {
			value.Created.Placement.AccessStorage = value.Preparation.Source.Storage
		},
		func(value *PostgresReplicationStandbyPreparationDelivery) {
			value.Preparation.ImageID = value.Preparation.Source.Target.ImageID
		},
		func(value *PostgresReplicationStandbyPreparationDelivery) { value.SourceFloor.Timeline++ },
	} {
		altered := delivery
		mutate(&altered)
		if _, err := EncodePostgresReplicationStandbyPreparationDelivery(wire, attempt.Executor, altered); err == nil {
			t.Fatal("mismatched durable evidence was accepted for preparation")
		}
	}
}
