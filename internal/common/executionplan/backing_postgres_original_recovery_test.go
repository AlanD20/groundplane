package executionplan

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestInterruptedPostgresOriginalRecoveryReportBindsConsumedStart(t *testing.T) {
	now := time.Now().UTC()
	old := workexecution.Identity{
		Executor:   workexecution.Agent,
		HostID:     ids.New(ids.KindHost),
		AgentID:    ids.New(ids.KindAgent),
		Generation: 1,
	}
	replacement := old
	replacement.Generation++
	started := now.Add(-time.Minute)
	attempt := workexecution.Attempt{
		ID:         ids.New(ids.KindAttempt),
		TaskID:     ids.New(ids.KindTask),
		WorkItemID: ids.New(ids.KindWorkItem),
		Direction:  workexecution.Forward,
		Number:     1,
		Executor:   old,
		Input:      workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)},
		AssignedAt: started.Add(-time.Second),
		StartedAt:  &started,
		Deadline:   now.Add(time.Minute),
	}
	identity, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		t.Fatal(err)
	}
	scope := &agentpb.BackingChangePostgresOriginalRecoveryScope{
		Forward:                    identity,
		ForwardStartedAtUnixNano:   started.UnixNano(),
		ReplacementHostId:          replacement.HostID,
		ReplacementAgentId:         replacement.AgentID,
		ReplacementGeneration:      replacement.Generation,
		FenceRevision:              20,
		FinalDataRevision:          21,
		EnableGrantRevision:        22,
		StartDispatchRevision:      23,
		DispatchAdmittedAtUnixNano: now.Add(-time.Second).UnixNano(),
	}
	candidateVolume := ids.New(ids.KindVolume)
	observed := InterruptedPostgresOriginalRecoveryObservation{
		Original: PostgresOriginalRecoveryFence{ContainerID: strings.Repeat("a", 64),
			StartedAt: started.Add(-time.Hour), FinishedAt: started.Add(time.Second),
			Data: backingchange.PostgresStorageIdentity{Device: 1, Inode: 2}},
		Candidate: DormantBackingCandidate{
			Input: attempt.Input, ArtifactID: ids.New(ids.KindConfig),
			ContainerID: strings.Repeat("b", 64), LocalImageID: "sha256:" + strings.Repeat("c", 64),
			ConfigSHA256: [32]byte{
				1,
			}, DataVolumeID: candidateVolume, DataDockerName: "gp_vol_" + strings.ToLower(candidateVolume),
			DataDevice: 1, DataInode: 3,
		},
		CandidateNeverStarted: true, CandidateEndpointAbsent: true, CandidateRestartPolicy: "unless-stopped", ObservedAt: now,
	}
	wire, err := EncodeInterruptedPostgresOriginalRecoveryReport(scope, observed)
	if err != nil {
		t.Fatal(err)
	}
	gotScope, got, err := OpenInterruptedPostgresOriginalRecoveryReport(wire, replacement)
	if err != nil || got != observed || !workexecution.SameAssignment(gotScope.Forward, attempt) {
		t.Fatalf(
			"recovery readback changed physical evidence or the original assignment: %+v %+v %v",
			gotScope,
			got,
			err,
		)
	}
	if _, _, err := OpenInterruptedPostgresOriginalRecoveryReport(wire, old); err == nil {
		t.Fatal("original Agent generation could report replacement readback")
	}
	for _, change := range []func(*agentpb.BackingChangePostgresOriginalRecoveryReport){
		func(report *agentpb.BackingChangePostgresOriginalRecoveryReport) {
			report.CandidateNeverStarted = false
		},
		func(report *agentpb.BackingChangePostgresOriginalRecoveryReport) {
			report.CandidateRestartPolicy = "always"
		},
		func(report *agentpb.BackingChangePostgresOriginalRecoveryReport) {
			report.Original.DataInode = report.Candidate.DataInode
		},
		func(report *agentpb.BackingChangePostgresOriginalRecoveryReport) {
			report.Scope.StartDispatchRevision = 22
		},
	} {
		mismatch := proto.CloneOf(wire)
		change(mismatch)
		if _, _, err := OpenInterruptedPostgresOriginalRecoveryReport(mismatch, replacement); err == nil {
			t.Fatal("invalid original recovery report decoded")
		}
	}
	ack, err := EncodeInterruptedPostgresOriginalRecoveryAck(wire, 24)
	if err != nil {
		t.Fatal(err)
	}
	if revision, err := OpenInterruptedPostgresOriginalRecoveryAck(ack, scope, replacement); err != nil ||
		revision != 24 {
		t.Fatalf("recovery acknowledgement changed the observation revision: %d %v", revision, err)
	}
	ack.Scope.StartDispatchRevision++
	if _, err := OpenInterruptedPostgresOriginalRecoveryAck(ack, scope, replacement); err == nil {
		t.Fatal("acknowledgement for another dispatch passed")
	}
	grant := InterruptedPostgresOriginalRetirementGrant{InspectionRevision: 24, RetirementRevision: 25,
		Dispatch: true, GrantedAt: now.Add(time.Second), ObservedAt: observed.ObservedAt, CandidateRestartPolicy: observed.CandidateRestartPolicy}
	retired := InterruptedPostgresOriginalRetired{
		Original: observed.Original,
		Candidate: DormantPostgresRetirementReadback{
			ForwardAttemptID: attempt.ID, VerifiedRevision: grant.InspectionRevision, CleanupRevision: grant.RetirementRevision,
			ContainerID: observed.Candidate.ContainerID, VolumeID: candidateVolume, DockerName: observed.Candidate.DataDockerName,
			Device: observed.Candidate.DataDevice, Inode: observed.Candidate.DataInode, ObservedAt: now.Add(2 * time.Second),
		},
	}
	report, err := EncodeInterruptedPostgresOriginalRetiredReport(scope, grant, retired)
	if err != nil {
		t.Fatal(err)
	}
	if _, got, err := OpenInterruptedPostgresOriginalRetiredReport(report, replacement); err != nil || got != retired {
		t.Fatalf("retirement report changed the candidate evidence: %+v %v", got, err)
	}
	retiredAck, err := EncodeInterruptedPostgresOriginalRetiredAck(report, 26)
	if err != nil {
		t.Fatal(err)
	}
	if revision, err := OpenInterruptedPostgresOriginalRetiredAck(retiredAck, scope, replacement, grant.RetirementRevision); err != nil ||
		revision != 26 {
		t.Fatalf("retirement receipt lost the exact grant: %d %v", revision, err)
	}
	report.Grant.Dispatch = true
	if _, _, err := OpenInterruptedPostgresOriginalRetiredReport(report, replacement); err == nil {
		t.Fatal("retirement receipt was accepted with a dispatch claim")
	}
	startRequestedAt := now.Add(3 * time.Second)
	restart, err := EncodeInterruptedPostgresOriginalRestartRequest(scope, InterruptedPostgresOriginalRestartRequest{
		RetiredRevision: 26, Original: observed.Original, OriginalArtifactSHA256: strings.Repeat("d", 64),
		ObservedAt: startRequestedAt,
	})
	if err != nil {
		t.Fatal(err)
	}
	start, err := EncodeInterruptedPostgresOriginalRestartGrant(
		restart,
		27,
		startRequestedAt,
		startRequestedAt.Add(10*time.Second),
		false,
	)
	if err != nil {
		t.Fatal(err)
	}
	gotStart, err := OpenInterruptedPostgresOriginalRestartGrant(start, restart, replacement)
	if err != nil || gotStart.StartRevision != 27 || gotStart.ReadbackOnly {
		t.Fatalf("fresh original restart lost its committed grant: %+v %v", gotStart, err)
	}
	mismatchedRestart := proto.CloneOf(restart)
	mismatchedRestart.RetiredRevision++
	if _, err := OpenInterruptedPostgresOriginalRestartGrant(start, mismatchedRestart, replacement); err == nil {
		t.Fatal("original restart was accepted for another candidate retirement")
	}
	start.ExpiresAtUnixNano = start.AdmittedAtUnixNano
	if _, err := OpenInterruptedPostgresOriginalRestartGrant(start, restart, replacement); err == nil {
		t.Fatal("original restart was accepted with no dispatch window")
	}
}
