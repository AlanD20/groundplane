package executionplan

import (
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestPostgresReplicationStandbyCreateWirePinsVacancyAdmissionAndReceipt(t *testing.T) {
	attempt, scope, _, _ := postgresReplicationBridgeWireFixture()
	at := attempt.StartedAt.Add(time.Second)
	stage, err := backingchange.PostgresReplicationSeedStageVolume(attempt.ID)
	if err != nil {
		t.Fatal(err)
	}
	preflight := backingchange.PostgresReplicationStandbyCreatePreflight{
		MaterialRevision: 43, MaterialEvidence: workexecution.Input{ID: attempt.Input.ID, SHA256: strings.Repeat("a", 64)},
		SourceReceiptRevision: 45, SourceReceiptEvidence: workexecution.Input{ID: attempt.Input.ID, SHA256: strings.Repeat("b", 64)},
		NameVacant: true, AccessVolumeVacant: true, ObservedAt: at,
		Placement: backingchange.PostgresReplicationStandbyPlacement{
			ImageReference: "postgres:16.13-alpine@sha256:" + strings.Repeat("c", 64),
			ImageID: "sha256:" + strings.Repeat(
				"d",
				64,
			), NetworkID: strings.Repeat("e", 64), Address: netip.MustParseAddr("10.88.2.3"),
			StageVolume: stage, StageStorage: backingchange.PostgresStorageIdentity{Device: 1, Inode: 80},
			DataStorage: backingchange.PostgresStorageIdentity{
				Device: 1,
				Inode:  81,
			}, ManifestSHA256: strings.Repeat("f", 64),
			AccessVolume: "gp-pg-standby-access-" + strings.ToLower(
				attempt.ID,
			), AccessStorage: backingchange.PostgresStorageIdentity{Device: 1, Inode: 82},
			StandbyConfig: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("1", 64)},
		},
	}
	request := PostgresReplicationStandbyCreateRequest{VerifyCandidateRevision: scope.VerifyCandidateRevision,
		Action: PostgresReplicationStandbyCreateAdmit, Preflight: &preflight}
	wire, err := EncodePostgresReplicationStandbyCreateRequest(attempt, request)
	if err != nil {
		t.Fatal(err)
	}
	foreign := attempt.Executor
	foreign.Generation++
	if _, _, err := OpenPostgresReplicationStandbyCreateRequest(wire, foreign); err == nil {
		t.Fatal("foreign generation submitted standby Create")
	}
	preflight.NameVacant = false
	if _, err := EncodePostgresReplicationStandbyCreateRequest(attempt, request); err == nil {
		t.Fatal("Create request without positive vacancy reached the wire")
	}
	preflight.NameVacant = true
	grant := backingchange.PostgresReplicationStandbyCreateGrant{Preflight: preflight, Revision: 46, AdmittedAt: at,
		ExpiresAt: at.Add(backingchange.PostgresReplicationStandbyCreateWindow)}
	reply := PostgresReplicationStandbyCreateReply{
		Revision:   grant.Revision,
		RecordedAt: grant.AdmittedAt,
		Grant:      &grant,
	}
	admitted, err := EncodePostgresReplicationStandbyCreateReply(wire, attempt.Executor, reply)
	if err != nil {
		t.Fatal(err)
	}
	got, err := OpenPostgresReplicationStandbyCreateReply(admitted, wire, attempt.Executor)
	if err != nil || got.Grant == nil || *got.Grant != grant {
		t.Fatalf("the exact Create admission did not round-trip: %v", err)
	}
	lookup, err := EncodePostgresReplicationStandbyCreateRequest(attempt, PostgresReplicationStandbyCreateRequest{
		VerifyCandidateRevision: scope.VerifyCandidateRevision, Action: PostgresReplicationStandbyCreateAdmissionLookup,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := EncodePostgresReplicationStandbyCreateReply(lookup, attempt.Executor, reply); err == nil {
		t.Fatal("admission lookup authorized a fresh Create")
	}
	reply.Replay, grant.Replay = true, true
	if _, err := EncodePostgresReplicationStandbyCreateReply(lookup, attempt.Executor, reply); err != nil {
		t.Fatalf("read-only admission lookup did not preserve the grant: %v", err)
	}
	observed := backingchange.PostgresReplicationStandbyCreatedObservation{
		Placement:     preflight.Placement,
		GrantRevision: grant.Revision,
		ContainerID: strings.Repeat(
			"2",
			64,
		),
		CreatedAt:   at.Add(time.Second),
		ObservedAt:  at.Add(2 * time.Second),
		CreatedOnly: true,
	}
	report, err := EncodePostgresReplicationStandbyCreateRequest(attempt, PostgresReplicationStandbyCreateRequest{
		VerifyCandidateRevision: scope.VerifyCandidateRevision, Action: PostgresReplicationStandbyCreateReceipt, Observation: &observed,
	})
	if err != nil {
		t.Fatal(err)
	}
	receipt := PostgresReplicationStandbyCreateReply{
		Revision:    47,
		RecordedAt:  observed.ObservedAt,
		Observation: &observed,
		Evidence:    workexecution.Input{ID: attempt.Input.ID, SHA256: strings.Repeat("3", 64)},
	}
	if _, err := EncodePostgresReplicationStandbyCreateReply(report, attempt.Executor, receipt); err != nil {
		t.Fatal(err)
	}
	observed.Placement.AccessStorage.Inode++
	if _, err := EncodePostgresReplicationStandbyCreateReply(report, attempt.Executor, receipt); err == nil {
		t.Fatal("receipt acknowledged different protected storage")
	}
}
