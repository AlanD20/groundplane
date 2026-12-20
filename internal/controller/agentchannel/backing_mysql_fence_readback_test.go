package agentchannel

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/common/workreceipt"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestMySQLFenceReadbackRequiresItsExactReplacement(t *testing.T) {
	_, _, fixture, _ := nativeDispatchFixture(t)
	wire := fixture.attempt
	original := workexecution.Identity{Executor: workexecution.Agent, HostID: wire.GetHostId(),
		AgentID: wire.GetAgentId(), Generation: wire.GetExecutorGeneration()}
	replacement := original
	replacement.Generation++
	attempt, err := workexecution.DecodeAgentAttempt(wire, original)
	if err != nil {
		t.Fatal(err)
	}
	started := attempt.AssignedAt.Add(time.Second)
	attempt.StartedAt = &started
	admitted := attempt.Deadline
	grant, err := executionplan.EncodeMySQLFenceCandidateRequest(attempt, backingchange.Effect{
		Plan: attempt.Input, Step: backingchange.FenceOriginal, Sequence: 2, After: attempt.Input,
	}, 20)
	if err != nil {
		t.Fatal(err)
	}
	report, err := executionplan.EncodeMySQLFenceReadbackReport(&agentpb.BackingChangeMySQLFenceReadbackScope{
		Original: grant, ForwardStartedAtUnixNano: started.UnixNano(), OriginalGrantedAtUnixNano: started.Add(time.Second).UnixNano(),
		ReplacementHostId: replacement.HostID, ReplacementAgentId: replacement.AgentID, ReplacementGeneration: replacement.Generation,
		LeaseRevision: 21, AdmittedAtUnixNano: admitted.UnixNano(), ExpiresAtUnixNano: admitted.Add(executionplan.MySQLReplacementReadbackTTL).UnixNano(),
	}, executionplan.MySQLFenceObservation{ObservedAt: admitted.Add(time.Second), Absence: &backingchange.MySQLFenceAbsence{
		ProjectID: ids.New(
			ids.KindProject,
		), EnvironmentID: ids.New(ids.KindEnvironment), ServiceID: ids.New(ids.KindService),
		ConsumerNetworkID: ids.New(ids.KindNetwork), ConsumerDockerID: strings.Repeat("a", 64),
		DormantCandidateID: strings.Repeat("b", 64), ObservedVolumeIDs: []string{ids.New(ids.KindVolume)},
	}})
	if err != nil {
		t.Fatal(err)
	}
	message := func(readback *agentpb.BackingChangeMySQLFenceReadbackReport) *agentpb.AgentMessage {
		return &agentpb.AgentMessage{Payload: &agentpb.AgentMessage_BackingChangeMysqlFenceReadbackReport{
			BackingChangeMysqlFenceReadbackReport: readback,
		}}
	}
	valid := message(report)
	forward, kind, checkpoint, err := workreceipt.DescribeCheckpoint(valid)
	if err != nil || !checkpoint || kind != "backing_change_mysql_fence_readback" || !proto.Equal(forward, wire) {
		t.Fatalf("the readback did not route as a checkpoint of the original Work: %v", err)
	}
	if err := validateCheckpointIdentity(valid, forward, replacement); err != nil {
		t.Fatalf("the replacement lost the exact original MySQL fence: %v", err)
	}
	if err := validateCheckpointIdentity(valid, forward, original); err == nil {
		t.Fatal("the old Agent inherited a replacement fence lease")
	}
	foreign := proto.CloneOf(report)
	foreign.Observed.Recovered.ReplacementHostId = ids.New(ids.KindHost)
	if err := validateCheckpointIdentity(message(foreign), wire, replacement); err == nil {
		t.Fatal("a foreign replacement host authenticated a retained fence")
	}
}
