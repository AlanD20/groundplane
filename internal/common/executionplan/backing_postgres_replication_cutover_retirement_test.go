package executionplan

import (
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestPostgresReplicationOriginalRetirementWireBindsReadbackAndLease(t *testing.T) {
	attempt, grant := postgresOriginalRetirementWireFixture(t)
	fence := grant.Basis.Fence.Intent
	grantRequest := PostgresReplicationCutoverRequest{Action: AdmitPostgresOriginalRetirement, ServingRevision: 100}
	admit, err := EncodePostgresReplicationCutoverRequest(attempt, grantRequest)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := PostgresReplicationCutoverRequestRoute(admit); err != nil {
		t.Fatal(err)
	}
	if _, err := EncodePostgresReplicationCutoverReply(admit, attempt.Executor,
		PostgresReplicationCutoverReply{Revision: 101, OriginalRetirementGrant: &grant}); err != nil {
		t.Fatalf("fresh exact grant could not round trip: %v", err)
	}
	if _, err := EncodePostgresReplicationCutoverReply(admit, attempt.Executor, PostgresReplicationCutoverReply{OriginalRetirementAbsent: true}); err == nil {
		t.Fatal("admission accepted an explicit absent result")
	}
	grantRequest.Action = LookupPostgresOriginalRetirementGrant
	lookupGrant, err := EncodePostgresReplicationCutoverRequest(attempt, grantRequest)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := EncodePostgresReplicationCutoverReply(lookupGrant, attempt.Executor,
		PostgresReplicationCutoverReply{OriginalRetirementAbsent: true}); err != nil {
		t.Fatalf("explicit grant absence could not round trip: %v", err)
	}
	if _, err := EncodePostgresReplicationCutoverReply(lookupGrant, attempt.Executor,
		PostgresReplicationCutoverReply{Revision: 101, OriginalRetirementGrant: &grant}); err == nil {
		t.Fatal("lookup produced fresh dispatch authority")
	}
	grant.Replay = true
	original := fence.Original
	retired := PostgresReplicationOriginalRetired{
		GrantRevision: grant.Revision,
		ContainerID:   original.Target.ContainerID,
		Storage:       original.Storage,
		StartedAt:     original.Target.StartedAt,
		FinishedAt:    grant.AdmittedAt.Add(time.Second),
		ObservedAt: grant.AdmittedAt.Add(
			2 * time.Second,
		),
		RestartPolicy: backingchange.RestartPolicy{Name: "no"},
		ExitedCleanly: true,
	}
	checkPostgresOriginalRetiredWireRoundtrip(t, attempt, grant, retired)
}

func postgresOriginalRetirementWireFixture(
	t *testing.T,
) (workexecution.Attempt, PostgresReplicationOriginalRetirementGrant) {
	t.Helper()
	attempt, _, _, _ := postgresReplicationBridgeWireFixture()
	_, _, _, created := postgresServingCreateWireFixture(t, attempt)
	fence := postgresFenceWireFixture(t, attempt)
	fence.Standby.VolumeID = created.Candidate.DataVolumeID
	network, err := networkname.New(fence.Binding.Serving.Network)
	if err != nil {
		t.Fatal(err)
	}
	started := created.ObservedAt.Add(time.Second)
	serving := PostgresServingObservation{
		Candidate: StartedBackingPostgresCandidate{Prepared: created.Candidate, StartedAt: started,
			Network: network, NetworkID: fence.Binding.Serving.NetworkID, EndpointID: strings.Repeat("7", 64),
			Address: netip.MustParseAddr("10.55.1.3").String()},
		ServerVersion:       "16.13",
		PostmasterStartedAt: started,
		ObservedAt:          started.Add(time.Second),
	}
	grant := PostgresReplicationOriginalRetirementGrant{
		Basis: PostgresReplicationOriginalRetirementBasis{ServingRevision: 100, Serving: serving,
			ServingProof: workexecution.Input{ID: attempt.Input.ID, SHA256: strings.Repeat("2", 64)},
			Fence: backingchange.PostgresReplicationWriterFenceObservation{
				Intent:          fence,
				GrantRevision:   40,
				ServingAbsent:   true,
				PrivateOnly:     true,
				RestartDisabled: true,
				ObservedAt:      attempt.StartedAt.Add(time.Second),
			}},
		Revision: 101, AdmittedAt: serving.ObservedAt.Add(time.Second), ExpiresAt: serving.ObservedAt.Add(10 * time.Second)}
	if err := grant.Validate(); err != nil {
		t.Fatalf(
			"retirement fixture is invalid: grant %v, serving %v, fence %v",
			err,
			serving.Validate(),
			fence.ValidateShape(),
		)
	}
	return attempt, grant
}

func checkPostgresOriginalRetiredWireRoundtrip(
	t *testing.T,
	attempt workexecution.Attempt,
	grant PostgresReplicationOriginalRetirementGrant,
	retired PostgresReplicationOriginalRetired,
) {
	t.Helper()
	evidence, err := retired.Reference(grant)
	if err != nil {
		t.Fatal(err)
	}
	report := PostgresReplicationCutoverRequest{
		Action:             RecordPostgresOriginalRetired,
		ServingRevision:    100,
		RetirementRevision: 101,
		OriginalRetired:    &retired,
	}
	wire, err := EncodePostgresReplicationCutoverRequest(attempt, report)
	if err != nil {
		t.Fatal(err)
	}
	for _, mix := range []func(*agentpb.BackingChangePostgresReplicationCutoverRequest){
		func(value *agentpb.BackingChangePostgresReplicationCutoverRequest) {
			value.Action = &agentpb.BackingChangePostgresReplicationCutoverRequest_AdmitOriginalRetirement{}
			value.ServingRevision, value.RetirementRevision, value.FenceRevision = 0, 0, 1
		},
		func(value *agentpb.BackingChangePostgresReplicationCutoverRequest) { value.FenceRevision = 1 },
		func(value *agentpb.BackingChangePostgresReplicationCutoverRequest) { value.SwitchRevision = 1 },
		func(value *agentpb.BackingChangePostgresReplicationCutoverRequest) { value.StartedRevision = 1 },
		func(value *agentpb.BackingChangePostgresReplicationCutoverRequest) {
			value.RetirementRevision = value.ServingRevision
		},
	} {
		mixed := proto.CloneOf(wire)
		mix(mixed)
		if _, err := PostgresReplicationCutoverRequestRoute(mixed); err == nil {
			t.Fatal("retirement accepted a mixed action or wrong revision route")
		}
	}
	foreign := attempt.Executor
	foreign.Generation++
	if _, _, err := OpenPostgresReplicationCutoverRequest(wire, foreign); err == nil {
		t.Fatal("another Agent generation opened the retirement report")
	}
	reply := PostgresReplicationCutoverReply{
		Revision:                102,
		OriginalRetirementGrant: &grant,
		OriginalRetired:         &retired,
		Evidence:                evidence,
	}
	result, err := EncodePostgresReplicationCutoverReply(wire, attempt.Executor, reply)
	if err != nil {
		t.Fatal(err)
	}
	opened, err := OpenPostgresReplicationCutoverReply(result, wire, attempt.Executor)
	if err != nil || opened.OriginalRetired == nil || *opened.OriginalRetired != retired ||
		opened.OriginalRetirementGrant == nil || *opened.OriginalRetirementGrant != grant || opened.Evidence != evidence {
		t.Fatalf("receipt did not reopen exact observation and basis: %v", err)
	}
	report.Action, report.OriginalRetired = LookupPostgresOriginalRetired, nil
	lookup, err := EncodePostgresReplicationCutoverRequest(attempt, report)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := EncodePostgresReplicationCutoverReply(lookup, attempt.Executor, reply); err != nil {
		t.Fatalf("committed exact receipt could not be looked up: %v", err)
	}
	stale := retired
	stale.ObservedAt = stale.ObservedAt.Add(time.Millisecond)
	reply.OriginalRetired = &stale
	if _, err := EncodePostgresReplicationCutoverReply(lookup, attempt.Executor, reply); err == nil {
		t.Fatal("a changed readback retained its stale evidence hash")
	}
}
