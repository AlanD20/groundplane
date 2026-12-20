package executionplan

import (
	"crypto/sha256"
	"encoding/hex"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestPostgresReplicationCutoverBindsWALProofAndAcknowledgment(t *testing.T) {
	attempt, _, _, _ := postgresReplicationBridgeWireFixture()
	raw := []byte("durable proof")
	digest := sha256.Sum256(raw)
	wal := PostgresReplicationWALProof{
		Reference:     workexecution.Input{ID: attempt.Input.ID, SHA256: hex.EncodeToString(digest[:])},
		PriorRevision: 42,
		PriorEvidence: attempt.Input,
		Proof:         raw,
		ObservedAt:    attempt.StartedAt.Add(time.Second),
	}
	request := PostgresReplicationCutoverRequest{
		Action:              RecordPostgresStandbyReplay,
		FenceRevision:       38,
		ReplayGrantRevision: 43,
		WAL:                 &wal,
	}
	wire, err := EncodePostgresReplicationCutoverRequest(attempt, request)
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := proto.Marshal(wire)
	if err != nil {
		t.Fatal(err)
	}
	sent := new(agentpb.BackingChangePostgresReplicationCutoverRequest)
	if err := proto.Unmarshal(encoded, sent); err != nil {
		t.Fatal(err)
	}
	if _, got, err := OpenPostgresReplicationCutoverRequest(sent, attempt.Executor); err != nil ||
		!samePostgresWALProof(*got.WAL, wal) {
		t.Fatalf("standby replay did not cross the authenticated transport: %v", err)
	}
	tampered := proto.CloneOf(sent)
	tampered.GetReplay().Proof[0] ^= 0x01
	if _, _, err := OpenPostgresReplicationCutoverRequest(tampered, attempt.Executor); err == nil {
		t.Fatal("proof bytes changed without changing their sealed digest")
	}
	if _, err := EncodePostgresReplicationCutoverReply(sent, attempt.Executor,
		PostgresReplicationCutoverReply{Revision: 44, Evidence: wal.PriorEvidence}); err == nil {
		t.Fatal("cutoff evidence was accepted as an acknowledgment of standby replay")
	}
	reply, err := EncodePostgresReplicationCutoverReply(
		sent,
		attempt.Executor,
		PostgresReplicationCutoverReply{Revision: 44, Evidence: wal.Reference},
	)
	if err != nil {
		t.Fatal(err)
	}
	another := proto.CloneOf(sent)
	another.ReplayGrantRevision++
	if _, err := OpenPostgresReplicationCutoverReply(reply, another, attempt.Executor); err == nil {
		t.Fatal("acknowledgment was applied to another replay grant")
	}
	foreign := attempt.Executor
	foreign.Generation++
	if _, _, err := OpenPostgresReplicationCutoverRequest(sent, foreign); err == nil {
		t.Fatal("foreign Agent generation opened replay authority")
	}
}

func TestPostgresReplicationPromotionLookupCannotAcceptReplayAcknowledgment(t *testing.T) {
	attempt, _, _, _ := postgresReplicationBridgeWireFixture()
	request := PostgresReplicationCutoverRequest{Action: LookupPostgresPrivatePromotion, FenceRevision: 38}
	if _, err := EncodePostgresReplicationCutoverRequest(attempt, request); err == nil {
		t.Fatal("lookup worked without the EnableCandidate revision")
	}
	request.EnableRevision = 49
	wire, err := EncodePostgresReplicationCutoverRequest(attempt, request)
	if err != nil {
		t.Fatal(err)
	}
	reply := &agentpb.BackingChangePostgresReplicationCutoverReply{Accepted: wire, Revision: 51,
		Evidence: managedEndpointWireReference(attempt.Input),
		Result:   &agentpb.BackingChangePostgresReplicationCutoverReply_ReplayRecorded{ReplayRecorded: true}}
	if _, err := OpenPostgresReplicationCutoverReply(reply, wire, attempt.Executor); err == nil {
		t.Fatal("standby replay was mistaken for a private promotion proof")
	}
}

func TestPostgresReplicationCutoverGrantLookupCannotAuthorizeDisconnect(t *testing.T) {
	attempt, _, _, _ := postgresReplicationBridgeWireFixture()
	at := attempt.StartedAt.Add(time.Second)
	intent := postgresFenceWireFixture(t, attempt)
	grant := backingchange.PostgresReplicationWriterFenceGrant{
		Revision:   39,
		AdmittedAt: at,
		ExpiresAt:  at.Add(time.Second),
		Preflight: backingchange.PostgresReplicationWriterFencePreflight{
			Intent:                   intent,
			ExactlyReviewedEndpoints: true,
			ObservedAt:               at,
		},
	}
	wire, err := EncodePostgresReplicationCutoverRequest(
		attempt,
		PostgresReplicationCutoverRequest{Action: LookupPostgresDisconnect, FenceRevision: 38},
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := EncodePostgresReplicationCutoverReply(wire, attempt.Executor, PostgresReplicationCutoverReply{Revision: 39, Grant: &grant}); err == nil {
		t.Fatal("lookup yielded a fresh disconnect grant")
	}
	grant.Replay = true
	if _, err := EncodePostgresReplicationCutoverReply(wire, attempt.Executor, PostgresReplicationCutoverReply{Revision: 39, Grant: &grant}); err != nil {
		t.Fatalf("recorded disconnect could not be reopened: %v", err)
	}
}

func TestPostgresReplicationCutoverDrainTransportPinsEntireBackendCensus(t *testing.T) {
	attempt, _, _, _ := postgresReplicationBridgeWireFixture()
	at := attempt.StartedAt.Add(time.Second)
	fence := postgresFenceWireFixture(t, attempt)
	seen := backingchange.PostgresReplicationWriterFenceObservation{Intent: fence, GrantRevision: 39,
		ServingAbsent: true, PrivateOnly: true, RestartDisabled: true, ObservedAt: at}
	proof, err := seen.Reference()
	if err != nil {
		t.Fatal(err)
	}
	intent := backingchange.PostgresReplicationWriterDrainIntent{
		Fence:             fence,
		IsolationRevision: 40,
		IsolationEvidence: proof,
	}
	preflight := backingchange.PostgresReplicationWriterDrainPreflight{Intent: intent, NoLocalWriters: true,
		NoPreparedTransactions: true, NoLogicalWriters: true, ObservedAt: at}
	for i := range backingchange.MaximumPostgresReplicationDrainBackends {
		preflight.Backends = append(preflight.Backends, backingchange.PostgresReplicationWriterBackend{
			PID: int32(12340 + i), StartedAt: at.Add(-time.Hour).Add(time.Duration(i+1) * time.Microsecond)})
	}
	wire, err := EncodePostgresReplicationCutoverRequest(attempt, PostgresReplicationCutoverRequest{
		Action: AdmitPostgresDrain, FenceRevision: fence.FenceRevision, DrainPreflight: &preflight})
	if err != nil {
		t.Fatal(err)
	}
	if _, opened, err := OpenPostgresReplicationCutoverRequest(wire, attempt.Executor); err != nil ||
		!opened.DrainPreflight.Equal(preflight) {
		t.Fatalf("full writer census did not survive the wire: %v", err)
	}
	grant := backingchange.PostgresReplicationWriterDrainGrant{
		Preflight:  preflight,
		Revision:   41,
		AdmittedAt: at,
		ExpiresAt:  at.Add(time.Second),
	}
	if _, err := EncodePostgresReplicationCutoverReply(wire, attempt.Executor, PostgresReplicationCutoverReply{Revision: 41, DrainGrant: &grant}); err != nil {
		t.Fatal(err)
	}
	grant.Preflight.Backends[0].StartedAt = at.Add(-2 * time.Hour)
	if _, err := EncodePostgresReplicationCutoverReply(wire, attempt.Executor, PostgresReplicationCutoverReply{Revision: 41, DrainGrant: &grant}); err == nil {
		t.Fatal("same PID with a different backend start passed admission")
	}
}

func postgresFenceWireFixture(
	t *testing.T,
	attempt workexecution.Attempt,
) backingchange.PostgresReplicationWriterFenceIntent {
	t.Helper()
	id := func(value string) string { return strings.Repeat(value, 64) }
	original := backingchange.PostgresReplicationRuntimePin{
		Target: backingchange.FenceTarget{
			Engine:      backingchange.Postgres,
			ContainerID: id("a"),
			ImageID:     "sha256:" + id("b"),
			StartedAt: attempt.StartedAt.Add(
				-time.Hour,
			),
			ProjectID:        ids.New(ids.KindProject),
			EnvironmentID:    ids.New(ids.KindEnvironment),
			ServiceID:        ids.New(ids.KindService),
			ComposeName:      "postgres",
			AppliedPlanID:    ids.New(ids.KindPlan),
			RenderGeneration: 1,
			DataVolumeID:     ids.New(ids.KindVolume),
			DataVolumeKey:    "pgdata",
		},
		ConfigHash: id("c"), Storage: backingchange.PostgresStorageIdentity{Device: 1, Inode: 2},
	}
	generation, err := original.Reference(ids.New(ids.KindPlan))
	if err != nil {
		t.Fatal(err)
	}
	return backingchange.PostgresReplicationWriterFenceIntent{
		FenceRevision:    38,
		VerifiedRevision: 37,
		Original:         original,
		Effect: backingchange.Effect{
			Plan:     attempt.Input,
			Sequence: 2,
			Step:     backingchange.FenceOriginal,
			Target:   generation,
			After:    attempt.Input,
		},
		Standby: backingchange.RuntimeGeneration{Runtime: attempt.Input, VolumeID: ids.New(ids.KindVolume)},
		Binding: backingchange.PostgresReplicationWriterFenceBinding{
			Mode:      backingchange.Direct,
			Authority: attempt.Input,
			Serving: backingchange.PostgresReplicationEndpoint{
				Network:    ids.New(ids.KindNetwork),
				NetworkID:  id("d"),
				EndpointID: id("e"),
				Address:    netip.MustParseAddr("10.55.1.2"),
			},
		},
		Private: backingchange.PostgresReplicationEndpoint{
			Network:    ids.New(ids.KindNetwork),
			NetworkID:  id("f"),
			EndpointID: id("1"),
			Address:    netip.MustParseAddr("10.56.1.2"),
		},
	}
}
