package executionplan

import (
	"math"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

func TestPostgresRollbackRestartWireKeepsExactPolicyAndReplay(t *testing.T) {
	t.Parallel()
	attempt, action := postgresRollbackRestartWireFixture(t)
	for _, policy := range []backingchange.RestartPolicy{
		{Name: "always"}, {Name: "unless-stopped"}, {Name: "on-failure"}, {Name: "on-failure", MaximumRetryCount: 7},
	} {
		action.Policy = policy
		wire, err := EncodePostgresRollbackRestartRequest(attempt, action)
		if err != nil {
			t.Fatal(err)
		}
		bound, requested, err := DecodePostgresRollbackRestartRequest(wire, attempt.Executor)
		if err != nil || requested != action || !workexecution.SameAssignment(bound, attempt) {
			t.Fatalf("restart policy or exact pair changed over wire: %#v %v", requested, err)
		}
		admittedAt := action.Original.StartedAt.Add(time.Second)
		revision := action.ServingRevision + 1
		for _, replay := range []bool{false, true} {
			grant, err := EncodePostgresRollbackRestartGrant(wire, revision, admittedAt, replay)
			if err != nil {
				t.Fatal(err)
			}
			opened, err := OpenPostgresRollbackRestartGrant(grant, wire)
			if err != nil || opened.ActionRevision != revision || !opened.AdmittedAt.Equal(admittedAt) ||
				opened.Replay != replay {
				t.Fatalf("restart grant lost immutable admission: %#v %v", opened, err)
			}
			grant.Admitted.Policy = "no"
			if _, err := OpenPostgresRollbackRestartGrant(grant, wire); err == nil {
				t.Fatal("restart grant for a changed policy acknowledged the original request")
			}
		}
		observedAt := admittedAt.Add(time.Second)
		report, err := EncodePostgresRollbackRestartReport(wire, revision, observedAt)
		if err != nil {
			t.Fatal(err)
		}
		bound, observed, err := DecodePostgresRollbackRestartReport(report, attempt.Executor)
		if err != nil || !workexecution.SameAssignment(bound, attempt) || !proto.Equal(wire, report.Observed) ||
			observed.Action != action || observed.ActionRevision != revision || !observed.ObservedAt.Equal(observedAt) {
			t.Fatalf("restart report lost its exact observed action: %#v %v", observed, err)
		}
		for range 2 {
			ack, err := EncodePostgresRollbackRestartAck(report, revision+1)
			if err != nil {
				t.Fatal(err)
			}
			got, err := OpenPostgresRollbackRestartAck(ack, report)
			if err != nil || got != revision+1 {
				t.Fatalf("restart receipt replay lost its original revision: %d %v", got, err)
			}
			ack.Accepted.Observed.Original.EndpointId = strings.Repeat("e", 64)
			if _, err := OpenPostgresRollbackRestartAck(ack, report); err == nil {
				t.Fatal("restart acknowledgement accepted a different observed endpoint")
			}
		}
	}
}

func TestPostgresRollbackRestartWireRejectsUnsafeAuthority(t *testing.T) {
	t.Parallel()
	attempt, action := postgresRollbackRestartWireFixture(t)
	wire, err := EncodePostgresRollbackRestartRequest(attempt, action)
	if err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []func(*agentpb.BackingChangePostgresRollbackRestartRequest){
		func(value *agentpb.BackingChangePostgresRollbackRestartRequest) { value.Policy = "" },
		func(value *agentpb.BackingChangePostgresRollbackRestartRequest) { value.Policy = "no" },
		func(value *agentpb.BackingChangePostgresRollbackRestartRequest) { value.Policy = "always" },
		func(value *agentpb.BackingChangePostgresRollbackRestartRequest) { value.Policy = "ON-FAILURE" },
		func(value *agentpb.BackingChangePostgresRollbackRestartRequest) {
			value.MaximumRetryCount = math.MaxUint64
		},
		func(value *agentpb.BackingChangePostgresRollbackRestartRequest) { value.ServingRevision = 0 },
		func(value *agentpb.BackingChangePostgresRollbackRestartRequest) { value.Original = nil },
		func(value *agentpb.BackingChangePostgresRollbackRestartRequest) { value.Candidate.ExitCode = nil },
		func(value *agentpb.BackingChangePostgresRollbackRestartRequest) {
			value.Original.ProtoReflect().SetUnknown(protowire.AppendVarint(protowire.AppendTag(nil, 99, protowire.VarintType), 1))
		},
	} {
		changed := proto.CloneOf(wire)
		invalid(changed)
		if _, _, err := DecodePostgresRollbackRestartRequest(changed, attempt.Executor); err == nil {
			t.Fatal("accepted malformed restart action")
		}
	}
	foreign := attempt.Executor
	foreign.Generation++
	if _, _, err := DecodePostgresRollbackRestartRequest(wire, foreign); err == nil {
		t.Fatal("accepted a restart request from a different Agent generation")
	}
	at := action.Original.StartedAt.Add(time.Second)
	if _, err := EncodePostgresRollbackRestartGrant(wire, action.ServingRevision, at, false); err == nil {
		t.Fatal("serving receipt revision became an action grant")
	}
	if _, err := EncodePostgresRollbackRestartGrant(wire, action.ServingRevision+1, attempt.Deadline, false); err == nil {
		t.Fatal("restart grant admitted outside its attempt deadline")
	}
	if _, err := EncodePostgresRollbackRestartReport(wire, action.ServingRevision+1, action.Original.StartedAt.Add(-time.Millisecond)); err == nil {
		t.Fatal("accepted restart observation predating the original start")
	}
	report, err := EncodePostgresRollbackRestartReport(wire, action.ServingRevision+1, at)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := EncodePostgresRollbackRestartAck(report, report.ActionRevision); err == nil {
		t.Fatal("action revision became receipt evidence")
	}
	report.Observed = nil
	if _, _, err := DecodePostgresRollbackRestartReport(report, attempt.Executor); err == nil {
		t.Fatal("restart receipt did not require the exact nested action")
	}
}

func postgresRollbackRestartWireFixture(t *testing.T) (workexecution.Attempt, PostgresRollbackRestartAction) {
	t.Helper()
	attempt, preflight, fence, original := postgresRollbackWireFixture(t)
	return attempt, PostgresRollbackRestartAction{
		ServingRevision: original.FenceRevision + 4, Candidate: fence.Candidate,
		Policy: backingchange.RestartPolicy{Name: "on-failure", MaximumRetryCount: 6},
		Original: PostgresRollbackStartedRuntime{
			ContainerID:    original.Original.ContainerID,
			LocalImageID:   original.OriginalImageID,
			ArtifactSHA256: original.OriginalArtifactSHA256,
			Storage:        original.Original.Storage,
			NetworkID:      preflight.Serving.NetworkID,
			EndpointID: strings.Repeat(
				"1",
				64,
			),
			Address:   "10.0.4.4",
			StartedAt: original.ObservedAt.Add(2 * time.Second),
		},
	}
}
