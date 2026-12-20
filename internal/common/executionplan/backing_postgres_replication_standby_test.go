package executionplan

import (
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestPostgresReplicationStandbyBindsStartToExactPreparedRequest(t *testing.T) {
	attempt, scope, _, _ := postgresReplicationBridgeWireFixture()
	launch := backingchange.PostgresReplicationStandbyLaunch{
		ContainerID: strings.Repeat("a", 64), ImageID: "sha256:" + strings.Repeat("b", 64),
		NetworkID: strings.Repeat(
			"c",
			64,
		), Address: netip.MustParseAddr("172.29.2.3"), ManifestSHA256: strings.Repeat("d", 64),
		SeedReceiptRevision: 43, ProtectedAccessRevision: 45, ObservedAt: attempt.StartedAt.Add(time.Second),
	}
	request := PostgresReplicationStandbyRequest{
		VerifyCandidateRevision: scope.VerifyCandidateRevision,
		Launch:                  &launch,
	}
	wire, err := EncodePostgresReplicationStandbyRequest(attempt, request)
	if err != nil {
		t.Fatal(err)
	}
	foreign := attempt.Executor
	foreign.Generation++
	if _, _, err := OpenPostgresReplicationStandbyRequest(wire, foreign); err == nil {
		t.Fatal("foreign generation opened the standby request")
	}
	corrupt := proto.CloneOf(wire)
	corrupt.Mode = &agentpb.BackingChangePostgresReplicationStandbyRequest_Launch{
		Launch: append(corrupt.GetLaunch(), '\n'),
	}
	if _, _, err := OpenPostgresReplicationStandbyRequest(corrupt, attempt.Executor); err == nil {
		t.Fatal("noncanonical standby request opened")
	}
	admission := PostgresReplicationStandbyAdmission{
		Launch:     launch,
		Revision:   46,
		RecordedAt: launch.ObservedAt.Add(time.Second),
	}
	reply, err := EncodePostgresReplicationStandbyReply(wire, attempt.Executor, admission)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := OpenPostgresReplicationStandbyReply(reply, wire, attempt.Executor); err != nil || got != admission {
		t.Fatalf("standby Start authority did not round-trip: %v", err)
	}
	lookup, err := EncodePostgresReplicationStandbyRequest(
		attempt,
		PostgresReplicationStandbyRequest{VerifyCandidateRevision: scope.VerifyCandidateRevision},
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := OpenPostgresReplicationStandbyReply(reply, lookup, attempt.Executor); err == nil {
		t.Fatal("fresh Start authority satisfied another request")
	}
	if _, err := EncodePostgresReplicationStandbyReply(lookup, attempt.Executor, admission); err == nil {
		t.Fatal("lookup authorized a fresh Start")
	}
	admission.Replay = true
	replay, err := EncodePostgresReplicationStandbyReply(lookup, attempt.Executor, admission)
	if err != nil || !replay.GetReplay() {
		t.Fatalf("exact launch could not be looked up for observation: %v", err)
	}
	admission.Launch.ContainerID = strings.Repeat("e", 64)
	if _, err := EncodePostgresReplicationStandbyReply(wire, attempt.Executor, admission); err == nil {
		t.Fatal("foreign standby identity matched the submitted launch")
	}
}

func TestPostgresReplicationStandbyObservationReceiptPinsLaunchAndReplay(t *testing.T) {
	attempt, scope, _, _ := postgresReplicationBridgeWireFixture()
	started := attempt.StartedAt.Add(time.Second)
	lineage := postgres16protocol.ReplicationIdentity{SystemID: "7212345678901234567", Timeline: 3, FlushLSN: "0/1234"}
	observation := backingchange.PostgresReplicationStandbyObservation{
		LaunchRevision: 46, StartedAt: started, ObservedAt: started.Add(time.Second), NetworkID: strings.Repeat("a", 64),
		EndpointID: strings.Repeat("b", 64), Address: netip.MustParseAddr("172.29.2.3"),
		Replay: postgres16protocol.PhysicalReplay{
			Before:           lineage,
			After:            lineage,
			ServerVersion:    "16.13",
			InRecovery:       true,
			ReplayPauseState: "not paused",
			ReceiverStatus:   "streaming",
			ReceiverTimeline: lineage.Timeline,
			ReceiverFlushLSN: lineage.FlushLSN,
			ReplayLSN:        lineage.FlushLSN,
		},
	}
	request := PostgresReplicationStandbyObservationRequest{VerifyCandidateRevision: scope.VerifyCandidateRevision,
		LaunchRevision: observation.LaunchRevision, Observation: &observation}
	wire, err := EncodePostgresReplicationStandbyObservationRequest(attempt, request)
	if err != nil {
		t.Fatal(err)
	}
	receipt := PostgresReplicationStandbyObservationReceipt{
		Observation: observation,
		Revision:    47,
		RecordedAt:  observation.ObservedAt,
		Evidence:    workexecution.Input{ID: attempt.Input.ID, SHA256: strings.Repeat("c", 64)},
	}
	reply, err := EncodePostgresReplicationStandbyObservationReply(wire, attempt.Executor, receipt)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := OpenPostgresReplicationStandbyObservationReply(reply, wire, attempt.Executor); err != nil ||
		got != receipt {
		t.Fatalf("standby observation receipt did not round-trip: %v", err)
	}
	different := proto.CloneOf(wire)
	different.LaunchRevision++
	if _, err := OpenPostgresReplicationStandbyObservationReply(reply, different, attempt.Executor); err == nil {
		t.Fatal("receipt matched a different launch")
	}
	observation.Replay.InRecovery = false
	if _, err := EncodePostgresReplicationStandbyObservationRequest(attempt, request); err == nil {
		t.Fatal("promoted process was accepted as standby replay")
	}
}
