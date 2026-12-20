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

func TestPostgresReplicationShutdownReceiptRequiresExactGrant(t *testing.T) {
	attempt, _, _, _ := postgresReplicationBridgeWireFixture()
	grant := postgresPrivateShutdownWireFixture(t, attempt)
	request := PostgresReplicationCutoverRequest{Action: LookupPostgresPrivateShutdownGrant,
		FenceRevision: 38, EnableRevision: grant.Promotion.Intent.EnableRevision, PromotionRevision: grant.PromotionRevision}
	wire, err := EncodePostgresReplicationCutoverRequest(attempt, request)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := EncodePostgresReplicationCutoverReply(wire, attempt.Executor,
		PostgresReplicationCutoverReply{Revision: grant.Revision, ShutdownGrant: &grant}); err == nil {
		t.Fatal("lookup yielded a fresh shutdown grant")
	}
	grant.Replay = true
	if _, err := EncodePostgresReplicationCutoverReply(wire, attempt.Executor,
		PostgresReplicationCutoverReply{Revision: grant.Revision, ShutdownGrant: &grant}); err != nil {
		t.Fatal(err)
	}
	promotion, err := grant.Promotion.Reference()
	if err != nil {
		t.Fatal(err)
	}
	observation := backingchange.PostgresReplicationPrivateShutdownObservation{
		GrantRevision: grant.Revision, PromotionEvidence: promotion, StartedAt: grant.Promotion.Intent.Standby.Observation.StartedAt,
		FinishedAt: grant.AdmittedAt.Add(time.Second), ObservedAt: grant.AdmittedAt.Add(2 * time.Second),
		ControlSHA256: [32]byte{1}, Checkpoint: grant.Promotion.Promoted,
	}
	proof, err := observation.Reference(grant)
	if err != nil {
		t.Fatal(err)
	}
	request.Action, request.ShutdownObservation = RecordPostgresPrivateShutdown, &observation
	wire, err = EncodePostgresReplicationCutoverRequest(attempt, request)
	if err != nil {
		t.Fatal(err)
	}
	reply := PostgresReplicationCutoverReply{
		Revision:      grant.Revision + 1,
		Evidence:      proof,
		ShutdownGrant: &grant,
		Shutdown:      &observation,
	}
	encoded, err := EncodePostgresReplicationCutoverReply(wire, attempt.Executor, reply)
	if err != nil {
		t.Fatal(err)
	}
	opened, err := OpenPostgresReplicationCutoverReply(encoded, wire, attempt.Executor)
	if err != nil || opened.Shutdown == nil || *opened.Shutdown != observation || *opened.ShutdownGrant != grant {
		t.Fatalf("receipt did not reopen its exact observation and grant: %+v %v", opened, err)
	}
	wrong := proto.CloneOf(wire)
	wrong.PromotionRevision++
	if _, err := OpenPostgresReplicationCutoverReply(encoded, wrong, attempt.Executor); err == nil {
		t.Fatal("receipt satisfied a different promotion revision")
	}
	grant.Promotion.Promoted.FlushLSN = "0/1235"
	if _, err := EncodePostgresReplicationCutoverReply(wire, attempt.Executor, reply); err == nil {
		t.Fatal("receipt accepted a substitute promotion carrying different WAL")
	}
}

func postgresPrivateShutdownWireFixture(
	t *testing.T,
	attempt workexecution.Attempt,
) backingchange.PostgresReplicationPrivateShutdownGrant {
	t.Helper()
	at := attempt.StartedAt.Add(time.Second)
	reference := func(id, digest string) workexecution.Input {
		return workexecution.Input{ID: id, SHA256: strings.Repeat(digest, 64)}
	}
	source := postgresFenceWireFixture(t, attempt).Original
	seed := reference(ids.New(ids.KindPlan), "2")
	protected := reference(ids.New(ids.KindPlan), "3")
	floor := postgres16protocol.ReplicationIdentity{SystemID: "886621221", Timeline: 1, FlushLSN: "0/1234"}
	stage, err := backingchange.PostgresReplicationSeedStageVolume(attempt.ID)
	if err != nil {
		t.Fatal(err)
	}
	placement := backingchange.PostgresReplicationStandbyPlacement{
		ImageReference: "postgres:16.13-alpine@sha256:" + strings.Repeat("3", 64),
		ImageID: "sha256:" + strings.Repeat(
			"4",
			64,
		), NetworkID: strings.Repeat("5", 64), Address: netip.MustParseAddr("10.88.2.3"),
		StageVolume: stage, StageStorage: backingchange.PostgresStorageIdentity{Device: 1, Inode: 80},
		DataStorage: backingchange.PostgresStorageIdentity{
			Device: 1,
			Inode:  81,
		}, ManifestSHA256: strings.Repeat("6", 64),
		AccessVolume: "gp-pg-standby-access-" + strings.ToLower(
			attempt.ID,
		), AccessStorage: backingchange.PostgresStorageIdentity{Device: 1, Inode: 82},
		StandbyConfig: protected,
	}
	container := strings.Repeat("7", 64)
	standby := backingchange.PostgresReplicationVerifiedStandby{
		AttemptID: attempt.ID, VerifyCandidateRevision: 29, CandidateInput: seed, CandidateVolume: ids.New(ids.KindVolume),
		CreatedRevision: 36, CreatedEvidence: reference(attempt.Input.ID, "8"), ObservationEvidence: reference(attempt.Input.ID, "9"),
		Slot: "gp_r_" + strings.Repeat("a", 48), SourceFloor: floor,
		Preparation: backingchange.PostgresReplicationStandbyPreparation{Plan: attempt.Input, Seed: seed,
			SeedReceiptRevision: 33, ProtectedAccess: protected, Source: source, SourceIdentity: floor,
			ContainerID: container, ImageReference: placement.ImageReference, ImageID: placement.ImageID, Network: ids.New(ids.KindNetwork),
			NetworkID: placement.NetworkID, SourceEndpointID: strings.Repeat("b", 64), SourceAddress: netip.MustParseAddr("10.88.2.2"),
			StandbyAddress: placement.Address, ObservedAt: at},
		Created: backingchange.PostgresReplicationStandbyCreatedObservation{
			Placement:     placement,
			GrantRevision: 35,
			ContainerID:   container,
			CreatedAt:     at,
			ObservedAt:    at,
			CreatedOnly:   true,
		},
		Observation: backingchange.PostgresReplicationStandbyObservation{
			LaunchRevision: 37,
			NetworkID:      placement.NetworkID,
			EndpointID: strings.Repeat(
				"c",
				64,
			),
			Address:    placement.Address,
			StartedAt:  at.Add(time.Second),
			ObservedAt: at.Add(time.Second),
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
	generation, err := standby.Generation()
	if err != nil {
		t.Fatal(err)
	}
	replay := reference(attempt.Input.ID, "d")
	promoted := postgres16protocol.ReplicationIdentity{SystemID: floor.SystemID, Timeline: 2, FlushLSN: floor.FlushLSN}
	return backingchange.PostgresReplicationPrivateShutdownGrant{
		Promotion: backingchange.PostgresReplicationPrivatePromotionObservation{
			GrantRevision: 52, Intent: backingchange.PostgresReplicationPrivatePromotionIntent{
				Effect: backingchange.Effect{
					Plan:     attempt.Input,
					Step:     backingchange.EnableCandidate,
					Sequence: 4,
					Target:   generation,
					After:    replay,
				},
				EnableRevision: 51, Standby: standby, CutoffRevision: 45, ReplayRevision: 49, ReplayEvidence: replay,
				CutoffEvidence: reference(
					attempt.Input.ID,
					"e",
				), IsolationEvidence: reference(attempt.Input.ID, "f"), Source: floor,
			},
			Promoted: promoted, ParentTimeline: floor.Timeline, ForkLSN: floor.FlushLSN,
			PrivateOnly: true, OriginalIsolated: true, ObservedAt: at.Add(3 * time.Second),
		},
		PromotionRevision: 53, Revision: 54, AdmittedAt: at.Add(4 * time.Second), ExpiresAt: at.Add(8 * time.Second),
	}
}
