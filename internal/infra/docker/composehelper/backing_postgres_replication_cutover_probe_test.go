package composehelper

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestPostgresNativeReplicationCutoffOpensOnlyVerifiedPrivateStandby(t *testing.T) {
	probe := replicationPrivateStandbyFixture(t)
	standby, verified := probe.Standby, probe.Verified
	if pair, err := probe.open(backingchange.FenceOriginal); err != nil ||
		pair.Candidate.Target.ContainerID != standby.ContainerID ||
		pair.Candidate.EndpointID != verified.Observation.EndpointID ||
		pair.SourceFloor != verified.SourceFloor ||
		pair.Network != "gp_net_"+standby.Network {
		t.Fatalf("private standby could not be reopened: %+v %v", pair, err)
	}
	probe.Standby.ContainerID = strings.Repeat("5", 64)
	if _, err := probe.open(backingchange.FenceOriginal); err == nil {
		t.Fatal("cutoff opened a replacement Docker container under the original receipt")
	}
	probe.Standby.ContainerID = standby.ContainerID
	probe.Standby.Seed.Data.Inode++
	if _, err := probe.open(backingchange.FenceOriginal); err == nil {
		t.Fatal("cutoff opened a different data directory under the original receipt")
	}
}

func replicationPrivateStandbyFixture(t *testing.T) PostgresReplicationCutoverProbe {
	t.Helper()
	standby := postgresStandbyCreateFixture(t)
	standby.ContainerID = strings.Repeat("4", 64)
	standby.ProtectedAccessRevision = 16
	at, source, floor := standby.Seed.ObservedAt, standby.Scope.Source, standby.SlotReceipt.Source
	createdAt := at.Add(time.Second)
	startedAt := at.Add(2 * time.Second)
	placement := backingchange.PostgresReplicationStandbyPlacement{
		ImageReference: standby.ImageReference, ImageID: standby.ImageID, NetworkID: standby.NetworkID, Address: standby.StandbyAddress,
		StageVolume: standby.Seed.Launch.StageVolume, StageStorage: standby.Seed.Launch.StageStorage, DataStorage: standby.Seed.Data,
		ManifestSHA256: standby.Seed.ManifestSHA256, AccessVolume: privatePostgresStandbyAccessVolume(standby),
		AccessStorage: backingchange.PostgresStorageIdentity{
			Device: 1,
			Inode:  7,
		}, StandbyConfig: standby.ProtectedAccess,
	}
	plan := standby.Scope.Plan
	reserve := standby.Scope.Attempt.Input
	observedRef := workexecution.Input{ID: reserve.ID, SHA256: strings.Repeat("7", 64)}
	verified := backingchange.PostgresReplicationVerifiedStandby{
		AttemptID: standby.Scope.Attempt.ID, VerifyCandidateRevision: 9, CandidateInput: plan.CandidateInput, CandidateVolume: plan.CandidateVolume,
		CreatedRevision: standby.ProtectedAccessRevision, CreatedEvidence: reserve, ObservationEvidence: observedRef,
		Slot: standby.SlotReceipt.Intent.Slot, SourceFloor: floor,
		Preparation: backingchange.PostgresReplicationStandbyPreparation{Plan: reserve, Seed: plan.CandidateInput,
			SeedReceiptRevision: standby.SeedReceiptRevision, ProtectedAccess: standby.ProtectedAccess,
			Source: backingchange.PostgresReplicationRuntimePin{Target: source.Target, ConfigHash: source.ConfigHash,
				Storage: backingchange.PostgresStorageIdentity(source.Data)},
			SourceIdentity: floor, ContainerID: standby.ContainerID, ImageReference: standby.ImageReference, ImageID: standby.ImageID,
			Network: standby.Network, NetworkID: standby.NetworkID, SourceEndpointID: standby.SourceEndpointID,
			SourceAddress: standby.SourceAddress, StandbyAddress: standby.StandbyAddress, ObservedAt: createdAt},
		Created: backingchange.PostgresReplicationStandbyCreatedObservation{Placement: placement, GrantRevision: 15,
			ContainerID: standby.ContainerID, CreatedAt: createdAt, ObservedAt: createdAt, CreatedOnly: true},
		Observation: backingchange.PostgresReplicationStandbyObservation{
			LaunchRevision: 17,
			NetworkID:      standby.NetworkID,
			EndpointID: strings.Repeat(
				"6",
				64,
			),
			Address:    standby.StandbyAddress,
			StartedAt:  startedAt,
			ObservedAt: startedAt,
			Replay: postgres16protocol.PhysicalReplay{
				Before:           floor,
				After:            floor,
				ReceiverTimeline: floor.Timeline,
				ServerVersion:    "16.13",
				InRecovery:       true,
				ReplayPauseState: "not paused",
				ReceiverStatus:   "streaming",
				ReceiverFlushLSN: floor.FlushLSN,
				ReplayLSN:        floor.FlushLSN,
			},
		},
	}
	generation, err := verified.Generation()
	if err != nil {
		t.Fatal(err)
	}
	original := standby.Scope.Cutover
	advanced, err := original.Acknowledge(
		plan,
		backingchange.Receipt{Effect: *original.Pending, Observed: generation, Proof: observedRef},
	)
	if err != nil {
		t.Fatal(err)
	}
	advanced, err = advanced.Begin(plan)
	if err != nil {
		t.Fatal(err)
	}
	return PostgresReplicationCutoverProbe{Cutover: advanced, Standby: standby, Verified: verified,
		ConfirmStandby: func(context.Context, PostgresReplicationStandbyInput, backingchange.PostgresReplicationStandbyPlacement) error {
			return nil
		},
		ConfirmFence: func(context.Context, PostgresReplicationRuntime, workexecution.Input) error { return nil }}
}
