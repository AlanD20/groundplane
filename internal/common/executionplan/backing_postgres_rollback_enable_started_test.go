package executionplan

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

func TestPostgresRollbackEnableGrantBindsVerifiedPairAndTimestamp(t *testing.T) {
	t.Parallel()
	attempt, _, _, original := postgresRollbackWireFixture(t)
	request := PostgresRollbackEnableRequest{VerifyRevision: original.FenceRevision + 1, Observation: original}
	wire, err := EncodePostgresRollbackEnableRequest(attempt, request)
	if err != nil {
		t.Fatal(err)
	}
	bound, decoded, err := DecodePostgresRollbackEnableRequest(wire, attempt.Executor)
	if err != nil || decoded != request || !workexecution.SameAssignment(bound, attempt) {
		t.Fatalf("enable request did not bind the exact observation and assignment: %+v %v", decoded, err)
	}
	foreign := attempt.Executor
	foreign.Generation++
	if _, _, err := DecodePostgresRollbackEnableRequest(wire, foreign); err == nil {
		t.Fatal("foreign executor accepted")
	}

	effect := backingchange.RollbackEffect{Plan: attempt.Input, Sequence: 3, Step: backingchange.EnableOriginal,
		Target: backingchange.RuntimeGeneration{
			Runtime:  workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("b", 64)},
			VolumeID: ids.New(ids.KindVolume),
		},
		After: workexecution.Input{ID: attempt.Input.ID, SHA256: strings.Repeat("c", 64)}}
	admittedAt := request.Observation.ObservedAt.Add(time.Second)
	revision := request.VerifyRevision + 1
	grant, err := EncodePostgresRollbackEnableGrant(wire, effect, revision, admittedAt, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := ValidatePostgresRollbackEnableGrantEcho(grant); err != nil {
		t.Fatal(err)
	}
	gotRevision, gotAt, replay, err := OpenPostgresRollbackEnableGrant(grant, wire, effect)
	if err != nil || gotRevision != revision || !gotAt.Equal(admittedAt) || !replay {
		t.Fatalf("grant lost first admission on replay: %d %v %v %v", gotRevision, gotAt, replay, err)
	}
	for _, mutate := range []func(*agentpb.BackingChangePostgresRollbackEnableGrant){
		func(value *agentpb.BackingChangePostgresRollbackEnableGrant) {
			value.GrantRevision = request.VerifyRevision
		},
		func(value *agentpb.BackingChangePostgresRollbackEnableGrant) {
			value.AdmittedAtUnixNano = attempt.Deadline.UnixNano()
		},
		func(value *agentpb.BackingChangePostgresRollbackEnableGrant) {
			value.Accepted.Observed.Original.DataInode++
		},
		func(value *agentpb.BackingChangePostgresRollbackEnableGrant) {
			value.Effect = append(value.Effect, ' ')
		},
	} {
		changed := proto.CloneOf(grant)
		mutate(changed)
		if _, _, _, err := OpenPostgresRollbackEnableGrant(changed, wire, effect); err == nil {
			t.Fatal("accepted a modified grant")
		}
	}
	grant.Effect = append(grant.Effect, ' ')
	if err := ValidatePostgresRollbackEnableGrantEcho(grant); err == nil {
		t.Fatal("router accepted a noncanonical grant echo")
	}
	effect.Step = backingchange.SwitchToOriginal
	if _, err := EncodePostgresRollbackEnableGrant(wire, effect, revision, admittedAt, false); err == nil {
		t.Fatal("another stage received enable authority")
	}
}

func TestPostgresRollbackStartedAckBindsNewRuntimeAndFencedCandidate(t *testing.T) {
	t.Parallel()
	attempt, preflight, fence, original := postgresRollbackWireFixture(t)
	report := PostgresRollbackStartedReport{
		GrantRevision: original.FenceRevision + 2, Candidate: fence.Candidate, ObservedAt: original.ObservedAt.Add(3 * time.Second),
		Original: PostgresRollbackStartedRuntime{
			ContainerID:    original.Original.ContainerID,
			LocalImageID:   original.OriginalImageID,
			ArtifactSHA256: original.OriginalArtifactSHA256,
			Storage:        original.Original.Storage,
			NetworkID:      preflight.Serving.NetworkID,
			EndpointID:     strings.Repeat("1", 64),
			Address:        "10.0.4.4",
			StartedAt:      original.ObservedAt.Add(2 * time.Second),
		},
	}
	wire, err := EncodePostgresRollbackStartedReport(attempt, report)
	if err != nil {
		t.Fatal(err)
	}
	decodedAttempt, decoded, err := DecodePostgresRollbackStartedReport(wire, attempt.Executor)
	if err != nil || decoded != report || !workexecution.SameAssignment(decodedAttempt, attempt) {
		t.Fatalf("started evidence changed on delivery: %+v %v", decoded, err)
	}
	proof := workexecution.Input{ID: attempt.Input.ID, SHA256: strings.Repeat("6", 64)}
	revision := report.GrantRevision + 1
	ack, err := EncodePostgresRollbackStartedAck(wire, revision, proof)
	if err != nil {
		t.Fatal(err)
	}
	if gotProof, gotRevision, err := OpenPostgresRollbackStartedAck(ack, wire); err != nil || gotProof != proof ||
		gotRevision != revision {
		t.Fatalf("receipt did not identify committed proof: %+v %d %v", gotProof, gotRevision, err)
	}
	for _, mutate := range []func(*agentpb.BackingChangePostgresRollbackStartedReport){
		func(value *agentpb.BackingChangePostgresRollbackStartedReport) { value.Candidate.ExitCode = nil },
		func(value *agentpb.BackingChangePostgresRollbackStartedReport) {
			value.Original.DataInode = value.Candidate.DataInode
		},
		func(value *agentpb.BackingChangePostgresRollbackStartedReport) {
			value.Original.StartedAtUnixNano = value.Candidate.FinishedAtUnixNano
		},
		func(value *agentpb.BackingChangePostgresRollbackStartedReport) {
			value.Original.Address = "::ffff:10.0.4.4"
		},
		func(value *agentpb.BackingChangePostgresRollbackStartedReport) {
			value.Original.ProtoReflect().SetUnknown(protowire.AppendVarint(protowire.AppendTag(nil, 25, protowire.VarintType), 1))
		},
	} {
		changed := proto.CloneOf(wire)
		mutate(changed)
		if _, _, err := DecodePostgresRollbackStartedReport(changed, attempt.Executor); err == nil {
			t.Fatal("accepted malformed started evidence")
		}
	}
	ack.Accepted.Original.EndpointId = strings.Repeat("2", 64)
	if _, _, err := OpenPostgresRollbackStartedAck(ack, wire); err == nil {
		t.Fatal("accepted a receipt for a different endpoint")
	}
	if _, err := EncodePostgresRollbackStartedAck(wire, report.GrantRevision, proof); err == nil {
		t.Fatal("receipt reused the grant revision")
	}
	proof.ID = ids.New(ids.KindPlan)
	if _, err := EncodePostgresRollbackStartedAck(wire, revision, proof); err == nil {
		t.Fatal("receipt accepted proof from a different rollback plan")
	}
}
