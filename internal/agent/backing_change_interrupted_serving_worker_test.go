package agent

import (
	"crypto/sha256"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/networkname"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestInterruptedPostgresServingAckReleasesOnlyTheExactReplacementSlot(t *testing.T) {
	now := time.Now().UTC()
	old := workexecution.Identity{
		Executor:   workexecution.Agent,
		HostID:     ids.New(ids.KindHost),
		AgentID:    ids.New(ids.KindAgent),
		Generation: 1,
	}
	current := old
	current.Generation++
	startedAt := now.Add(-time.Minute)
	attempt := workexecution.Attempt{
		ID:         ids.New(ids.KindAttempt),
		TaskID:     ids.New(ids.KindTask),
		WorkItemID: ids.New(ids.KindWorkItem),
		Direction:  workexecution.Forward,
		Number:     1,
		Executor:   old,
		AssignedAt: startedAt,
		StartedAt:  &startedAt,
		Deadline:   now.Add(-time.Second),
		Input:      workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)},
	}
	wire, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		t.Fatal(err)
	}
	volume := ids.New(ids.KindVolume)
	network, err := networkname.New(ids.New(ids.KindNetwork))
	if err != nil {
		t.Fatal(err)
	}
	candidate := executionplan.StartedBackingPostgresCandidate{StartedAt: startedAt.Add(time.Second), Network: network,
		NetworkID: strings.Repeat("b", 64), EndpointID: strings.Repeat("c", 64), Address: "10.40.0.4",
		Prepared: executionplan.DormantBackingCandidate{Input: attempt.Input, ArtifactID: ids.New(ids.KindConfig),
			ContainerID: strings.Repeat("e", 64), LocalImageID: "sha256:" + strings.Repeat("f", 64),
			ConfigSHA256: sha256.Sum256([]byte("exact candidate config")), DataVolumeID: volume,
			DataDockerName: "gp_vol_" + strings.ToLower(volume), DataDevice: 1, DataInode: 2}}
	scope := &agentpb.BackingChangePostgresInterruptedServingScope{
		Forward:                  wire,
		ForwardStartedAtUnixNano: startedAt.UnixNano(),
		ReplacementHostId:        current.HostID,
		ReplacementAgentId:       current.AgentID,
		ReplacementGeneration:    current.Generation,
		DispatchRevision:         10,
		GrantRevision:            20,
		Candidate:                executionplan.EncodeStartedBackingPostgresCandidate(candidate),
	}
	job := &interruptedPostgresServingExecution{scope: scope, ack: make(chan struct{})}
	workers := &executionWorkers{identity: current, active: map[string]activeExecution{
		attempt.WorkItemID: {attempt: attempt, interruptedPostgresServing: job},
	}}
	observation := executionplan.PostgresServingObservation{
		Candidate:           candidate,
		PostmasterStartedAt: candidate.StartedAt,
		ServerVersion:       "16.12",
		ObservedAt:          now,
	}
	report, err := executionplan.EncodeInterruptedPostgresServingReport(scope, observation)
	if err != nil {
		t.Fatal(err)
	}
	if _, got, err := executionplan.OpenInterruptedPostgresServingReport(report, current); err != nil ||
		got != observation {
		t.Fatalf("read-only report changed its candidate: %+v, %v", got, err)
	}
	if _, _, err := executionplan.OpenInterruptedPostgresServingReport(report, old); err == nil {
		t.Fatal("original Agent generation authenticated as the replacement")
	}
	wrongReport := proto.CloneOf(report)
	wrongReport.Observed.Started.EndpointId = strings.Repeat("a", 64)
	if _, _, err := executionplan.OpenInterruptedPostgresServingReport(wrongReport, current); err == nil {
		t.Fatal("report substituted the candidate endpoint")
	}
	withProbe := proto.CloneOf(scope)
	withProbe.ProbeAuthorization = &agentpb.BackingChangePostgresServingReplacement{
		HostId:                current.HostID,
		AgentId:               current.AgentID,
		Generation:            current.Generation,
		AuthorizationRevision: 25,
		ExpiresAtUnixNano:     now.Add(time.Second).UnixNano(),
	}
	probeReport, err := executionplan.EncodeInterruptedPostgresServingReport(withProbe, observation)
	if err != nil {
		t.Fatal(err)
	}
	probeScope, _, err := executionplan.OpenInterruptedPostgresServingReport(probeReport, current)
	if err != nil || probeScope.ProbeAuthorization.AuthorizationRevision != 25 ||
		!probeScope.ProbeAuthorization.ExpiresAt.Equal(now.Add(time.Second)) {
		t.Fatalf("report lost the approved credential scope: %+v, %v", probeScope.ProbeAuthorization, err)
	}
	probeReport.Scope.ProbeAuthorization.Generation++
	if _, _, err := executionplan.OpenInterruptedPostgresServingReport(probeReport, current); err == nil {
		t.Fatal("report accepted a probe intended for another replacement generation")
	}
	withProbe.ProbeAuthorization.ExpiresAtUnixNano = now.UnixNano()
	if _, err := executionplan.EncodeInterruptedPostgresServingReport(withProbe, observation); err == nil {
		t.Fatal("report accepted an observation at or beyond the probe expiry")
	}
	proof := workexecution.Input{ID: attempt.Input.ID, SHA256: strings.Repeat("d", 64)}
	ack, err := executionplan.EncodeInterruptedPostgresServingAck(report, proof, 30)
	if err != nil {
		t.Fatal(err)
	}
	if err := workers.acceptInterruptedPostgresServingAck(ack); err == nil {
		t.Fatal("serving ACK arrived before its local report")
	}
	job.awaitingAck = true
	wrong := proto.CloneOf(ack)
	wrong.Scope.DispatchRevision--
	if err := workers.acceptInterruptedPostgresServingAck(wrong); err == nil {
		t.Fatal("foreign dispatch acknowledgement released the worker")
	}
	if err := workers.acceptInterruptedPostgresServingAck(ack); err != nil {
		t.Fatal(err)
	}
	select {
	case <-job.ack:
	default:
		t.Fatal("exact serving ACK did not release the worker")
	}
	if err := workers.consume(executionOutput{attempt: attempt}); err != nil {
		t.Fatal(err)
	}
	if _, present := workers.active[attempt.WorkItemID]; present {
		t.Fatal("read-only observer retained an execution slot after acknowledgement")
	}
	if err := workers.acceptInterruptedPostgresServingAck(ack); err != nil {
		t.Fatal(err)
	}
}
