package executionplan

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestPostgresReplicationReplacementRestartWireBindsOriginalRetirementAndVerifiedProcess(t *testing.T) {
	attempt, original := postgresOriginalRetirementWireFixture(t)
	original.Replay = true
	source := original.Basis.Fence.Intent.Original
	retired := PostgresReplicationOriginalRetired{
		GrantRevision: original.Revision,
		ContainerID:   source.Target.ContainerID,
		Storage:       source.Storage,
		StartedAt:     source.Target.StartedAt,
		FinishedAt:    original.AdmittedAt.Add(time.Second),
		ObservedAt: original.AdmittedAt.Add(
			2 * time.Second,
		),
		RestartPolicy: backingchange.RestartPolicy{Name: "no"},
		ExitedCleanly: true,
	}
	retiredProof, err := retired.Reference(original)
	if err != nil {
		t.Fatal(err)
	}
	grant := PostgresReplicationReplacementRestartGrant{Revision: 103, AdmittedAt: retired.ObservedAt.Add(time.Second),
		ExpiresAt: retired.ObservedAt.Add(10 * time.Second), OriginalGrant: original, OriginalRetired: retired,
		OriginalRetiredRevision: 102, OriginalRetiredProof: retiredProof, Policy: backingchange.RestartPolicy{Name: "unless-stopped"}}
	request := PostgresReplicationCutoverRequest{Action: AdmitPostgresReplacementRestart, ServingRevision: 100,
		RetirementRevision: 101, OriginalRetiredRevision: 102}
	admit, err := EncodePostgresReplicationCutoverRequest(attempt, request)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := PostgresReplicationCutoverRequestRoute(admit); err != nil {
		t.Fatal(err)
	}
	if _, err := EncodePostgresReplicationCutoverReply(admit, attempt.Executor,
		PostgresReplicationCutoverReply{Revision: 103, ReplacementRestartGrant: &grant}); err != nil {
		t.Fatalf("fresh exact restart grant could not round trip: %v", err)
	}
	bad := grant
	bad.OriginalRetiredProof.SHA256 = strings.Repeat("3", 64)
	if _, err := EncodePostgresReplicationCutoverReply(admit, attempt.Executor,
		PostgresReplicationCutoverReply{Revision: 103, ReplacementRestartGrant: &bad}); err == nil {
		t.Fatal("foreign retirement evidence created replacement restart authority")
	}
	request.Action = LookupPostgresReplacementRestartGrant
	lookupGrant, err := EncodePostgresReplicationCutoverRequest(attempt, request)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := EncodePostgresReplicationCutoverReply(lookupGrant, attempt.Executor,
		PostgresReplicationCutoverReply{ReplacementRestartAbsent: true}); err != nil {
		t.Fatalf("restart grant lookup did not convey explicit absence: %v", err)
	}
	if _, err := EncodePostgresReplicationCutoverReply(lookupGrant, attempt.Executor,
		PostgresReplicationCutoverReply{Revision: 103, ReplacementRestartGrant: &grant}); err == nil {
		t.Fatal("lookup carried fresh dispatch authority")
	}
	grant.Replay = true
	observed := PostgresReplicationReplacementRestarted{
		GrantRevision: 103,
		Serving:       original.Basis.Serving,
		Policy:        grant.Policy,
	}
	observed.Serving.ObservedAt = grant.AdmittedAt.Add(time.Second)
	proof, err := observed.Reference(grant)
	if err != nil {
		t.Fatal(err)
	}
	request.Action, request.ReplacementRestartRevision, request.ReplacementRestarted = RecordPostgresReplacementRestarted, 103, &observed
	wire, err := EncodePostgresReplicationCutoverRequest(attempt, request)
	if err != nil {
		t.Fatal(err)
	}
	for _, mix := range []func(*agentpb.BackingChangePostgresReplicationCutoverRequest){
		func(value *agentpb.BackingChangePostgresReplicationCutoverRequest) { value.SwitchRevision = 1 },
		func(value *agentpb.BackingChangePostgresReplicationCutoverRequest) {
			value.OriginalRetiredRevision = value.RetirementRevision
		},
		func(value *agentpb.BackingChangePostgresReplicationCutoverRequest) {
			value.ReplacementRestartRevision = value.OriginalRetiredRevision
		},
	} {
		mixed := proto.CloneOf(wire)
		mix(mixed)
		if _, err := PostgresReplicationCutoverRequestRoute(mixed); err == nil {
			t.Fatal("restart report routed under misplaced revisions")
		}
	}
	reply := PostgresReplicationCutoverReply{
		Revision:                104,
		ReplacementRestartGrant: &grant,
		ReplacementRestarted:    &observed,
		Evidence:                proof,
	}
	sealed, err := EncodePostgresReplicationCutoverReply(wire, attempt.Executor, reply)
	if err != nil {
		t.Fatal(err)
	}
	opened, err := OpenPostgresReplicationCutoverReply(sealed, wire, attempt.Executor)
	if err != nil || opened.ReplacementRestartGrant == nil || *opened.ReplacementRestartGrant != grant ||
		opened.ReplacementRestarted == nil || *opened.ReplacementRestarted != observed || opened.Evidence != proof {
		t.Fatalf("receipt did not reopen exact serving and restart-policy evidence: %v", err)
	}
	request.Action, request.ReplacementRestarted = LookupPostgresReplacementRestarted, nil
	lookup, err := EncodePostgresReplicationCutoverRequest(attempt, request)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := EncodePostgresReplicationCutoverReply(lookup, attempt.Executor, reply); err != nil {
		t.Fatalf("exact committed restart receipt could not be looked up: %v", err)
	}
	changed := observed
	changed.Serving.Candidate.StartedAt = changed.Serving.Candidate.StartedAt.Add(time.Millisecond)
	reply.ReplacementRestarted = &changed
	if _, err := EncodePostgresReplicationCutoverReply(lookup, attempt.Executor, reply); err == nil {
		t.Fatal("a replacement process start could be replayed as the approved runtime")
	}
}
