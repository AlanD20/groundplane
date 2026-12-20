package executionplan

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestPostgresReplicationProtectedSetupWireBindsMaterialAndSingleDispatch(t *testing.T) {
	attempt, scope, _, _ := postgresReplicationBridgeWireFixture()
	at := attempt.StartedAt.Add(time.Second)
	reference := func(id, digit string) workexecution.Input {
		return workexecution.Input{ID: id, SHA256: strings.Repeat(digit, 64)}
	}
	materials := backingchange.PostgresReplicationProtectedMaterials{
		SourceConfig: reference(
			ids.New(ids.KindPlan),
			"a",
		), StandbyConfig: reference(ids.New(ids.KindPlan), "b"), ObservedAt: at,
		SourceFiles: backingchange.PostgresReplicationSourceFileManifest{
			PriorHBA:  strings.Repeat("1", 64),
			PriorAuto: strings.Repeat("2", 64),
			NextHBA:   strings.Repeat("3", 64),
			NextAuto:  strings.Repeat("4", 64),
			TLSFiles:  [3]string{strings.Repeat("5", 64), strings.Repeat("6", 64), strings.Repeat("7", 64)},
		},
		TLS: backingchange.PostgresReplicationTLSProof{
			RecipeSHA256: strings.Repeat("c", 64),
			CASHA256:     strings.Repeat("d", 64),
			SourceSHA256: strings.Repeat(
				"e",
				64,
			),
			StandbySHA256: strings.Repeat("f", 64),
			ExpiresAt:     attempt.Deadline.UTC().Truncate(time.Second),
		},
	}
	materialRequest := PostgresReplicationProtectedSetupRequest{VerifyCandidateRevision: scope.VerifyCandidateRevision,
		Action: PostgresReplicationProtectedSetupMaterialProof, Materials: &materials}
	bad := materials
	bad.SourceFiles.NextAuto = bad.SourceFiles.PriorAuto
	invalid := materialRequest
	invalid.Materials = &bad
	if _, err := EncodePostgresReplicationProtectedSetupRequest(attempt, invalid); err == nil {
		t.Fatal("an unchanged auto.conf digest was accepted as protected replacement material")
	}
	wire, err := EncodePostgresReplicationProtectedSetupRequest(attempt, materialRequest)
	if err != nil {
		t.Fatal(err)
	}
	unknown := proto.CloneOf(wire)
	raw := wire.GetMaterialProof()
	unknown.Action = &agentpb.BackingChangePostgresReplicationProtectedSetupRequest_MaterialProof{
		MaterialProof: append([]byte(`{"private_key":"unexpected",`), raw[1:]...),
	}
	if _, _, err := OpenPostgresReplicationProtectedSetupRequest(unknown, attempt.Executor); err == nil {
		t.Fatal("material payload admitted an unmodeled private-key field")
	}
	foreign := attempt.Executor
	foreign.Generation++
	if _, _, err := OpenPostgresReplicationProtectedSetupRequest(wire, foreign); err == nil {
		t.Fatal("material payload reopened for another Agent generation")
	}
	materialEvidence := reference(attempt.Input.ID, "3")
	recorded := at.Add(time.Second)
	materialReply, err := EncodePostgresReplicationProtectedSetupReply(
		wire,
		attempt.Executor,
		PostgresReplicationProtectedSetupReply{
			Revision: 43, RecordedAt: recorded, Evidence: materialEvidence, Materials: &materials,
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := OpenPostgresReplicationProtectedSetupReply(materialReply, wire, attempt.Executor); err != nil ||
		got.Materials == nil ||
		*got.Materials != materials {
		t.Fatalf("material did not reopen with the exact request: %v", err)
	}
	install := backingchange.PostgresReplicationProtectedSourceInstallRequest{
		MaterialRevision: 43,
		MaterialEvidence: materialEvidence,
	}
	installWire, err := EncodePostgresReplicationProtectedSetupRequest(
		attempt,
		PostgresReplicationProtectedSetupRequest{
			VerifyCandidateRevision: scope.VerifyCandidateRevision, Action: PostgresReplicationProtectedSetupInstall, Install: &install,
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	grant := backingchange.PostgresReplicationProtectedSourceInstallGrant{
		Revision:         44,
		MaterialRevision: install.MaterialRevision,
		MaterialEvidence: materialEvidence,
		SourceConfig:     materials.SourceConfig,
		AdmittedAt:       recorded,
		ExpiresAt:        recorded.Add(time.Second),
	}
	reply := PostgresReplicationProtectedSetupReply{
		Revision:   grant.Revision,
		RecordedAt: grant.AdmittedAt,
		Evidence:   materialEvidence,
		Install:    &grant,
	}
	admission, err := EncodePostgresReplicationProtectedSetupReply(installWire, attempt.Executor, reply)
	if err != nil {
		t.Fatal(err)
	}
	if opened, err := OpenPostgresReplicationProtectedSetupReply(admission, installWire, attempt.Executor); err != nil ||
		opened.Install == nil ||
		*opened.Install != grant {
		t.Fatalf("source install did not preserve the exact grant: %v", err)
	}
	lookup, err := EncodePostgresReplicationProtectedSetupRequest(attempt, PostgresReplicationProtectedSetupRequest{
		VerifyCandidateRevision: scope.VerifyCandidateRevision, Action: PostgresReplicationProtectedSetupInstallLookup,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := EncodePostgresReplicationProtectedSetupReply(lookup, attempt.Executor, reply); err == nil {
		t.Fatal("lookup granted a fresh protection mutation")
	}
	reply.Replay, grant.Replay = true, true
	if _, err := EncodePostgresReplicationProtectedSetupReply(lookup, attempt.Executor, reply); err != nil {
		t.Fatalf("lookup could not replay the exact grant: %v", err)
	}
	if _, err := OpenPostgresReplicationProtectedSetupReply(admission, lookup, attempt.Executor); err == nil {
		t.Fatal("a fresh reply satisfied an unrelated request")
	}
	observed := backingchange.PostgresReplicationProtectedSourceObservation{
		AdmissionRevision: grant.Revision,
		MaterialEvidence:  materialEvidence,
		SourceConfig:      materials.SourceConfig,
		Role:              "gp_r_" + strings.Repeat("c", 48),
		Source: postgres16protocol.ReplicationIdentity{
			SystemID: "886621221",
			Timeline: 1,
			FlushLSN: "0/1234",
		},
		InstalledAt:    recorded,
		ConfigLoadedAt: recorded,
		ObservedAt:     recorded.Add(time.Second),
	}
	report, err := EncodePostgresReplicationProtectedSetupRequest(attempt, PostgresReplicationProtectedSetupRequest{
		VerifyCandidateRevision: scope.VerifyCandidateRevision, Action: PostgresReplicationProtectedSetupReceipt, Observation: &observed,
	})
	if err != nil {
		t.Fatal(err)
	}
	receipt := PostgresReplicationProtectedSetupReply{
		Revision:    45,
		RecordedAt:  observed.ObservedAt,
		Evidence:    reference(attempt.Input.ID, "4"),
		Observation: &observed,
	}
	if _, err := EncodePostgresReplicationProtectedSetupReply(report, attempt.Executor, receipt); err != nil {
		t.Fatal(err)
	}
	observed.AdmissionRevision--
	if _, err := EncodePostgresReplicationProtectedSetupReply(report, attempt.Executor, receipt); err == nil {
		t.Fatal("receipt accepted an observation from a different admission")
	}
}
