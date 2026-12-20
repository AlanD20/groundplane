package agent

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestInterruptedPostgresOriginalRecoveryAckRequiresExactReportedDispatch(t *testing.T) {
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
		Deadline: now.Add(
			-time.Second,
		),
		Input: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)},
	}
	forward, err := workexecution.EncodeAgentAttempt(attempt)
	if err != nil {
		t.Fatal(err)
	}
	scope := &agentpb.BackingChangePostgresOriginalRecoveryScope{
		Forward:                    forward,
		ForwardStartedAtUnixNano:   startedAt.UnixNano(),
		ReplacementHostId:          current.HostID,
		ReplacementAgentId:         current.AgentID,
		ReplacementGeneration:      current.Generation,
		FenceRevision:              10,
		FinalDataRevision:          20,
		EnableGrantRevision:        30,
		StartDispatchRevision:      40,
		DispatchAdmittedAtUnixNano: startedAt.Add(time.Second).UnixNano(),
	}
	job := &interruptedPostgresOriginalRecoveryExecution{
		scope: scope, ack: make(chan struct{}), retiredAck: make(chan struct{}), runningAck: make(chan struct{}),
		restartGrant: make(chan executionplan.InterruptedPostgresOriginalRestartGrant, 1),
		boundScope: executionplan.InterruptedPostgresOriginalRecoveryScope{Forward: attempt, Replacement: current,
			FenceRevision: 10, FinalDataRevision: 20, EnableGrantRevision: 30, StartDispatchRevision: 40,
			DispatchAdmittedAt: startedAt.Add(time.Second)},
	}
	workers := &executionWorkers{identity: current, active: map[string]activeExecution{
		attempt.WorkItemID: {attempt: attempt, originalRecovery: job},
	}}
	ack := &agentpb.BackingChangePostgresOriginalRecoveryAck{Scope: proto.CloneOf(scope), InspectionRevision: 50}
	if err := workers.acceptInterruptedPostgresOriginalRecoveryAck(ack); err == nil {
		t.Fatal("accepted acknowledgement before the report")
	}
	job.awaitingAck = true
	job.observed = executionplan.InterruptedPostgresOriginalRecoveryObservation{
		CandidateRestartPolicy: "no",
		ObservedAt:             now,
	}
	retirement := executionplan.InterruptedPostgresOriginalRetirementGrant{
		InspectionRevision:     50,
		RetirementRevision:     60,
		Dispatch:               true,
		CandidateRestartPolicy: "no",
		ObservedAt:             now,
		GrantedAt:              now.Add(time.Second),
	}
	ack.Retirement = executionplan.EncodeInterruptedPostgresOriginalRetirementGrant(retirement)
	wrong := proto.CloneOf(ack)
	wrong.Scope.StartDispatchRevision++
	if err := workers.acceptInterruptedPostgresOriginalRecoveryAck(wrong); err == nil {
		t.Fatal("accepted acknowledgement for a different candidate start dispatch")
	}
	wrong = proto.CloneOf(ack)
	wrong.Retirement.CandidateRestartPolicy = "unless-stopped"
	if err := workers.acceptInterruptedPostgresOriginalRecoveryAck(wrong); err == nil {
		t.Fatal("accepted retirement permission that changed the reported restart policy")
	}
	if err := workers.acceptInterruptedPostgresOriginalRecoveryAck(ack); err != nil {
		t.Fatal(err)
	}
	select {
	case <-job.ack:
	default:
		t.Fatal("matching acknowledgement did not release the report waiter")
	}
	if job.retirement == nil || *job.retirement != retirement {
		t.Fatalf("matching acknowledgement did not preserve the retirement grant: %+v", job.retirement)
	}
	artifact := []byte("sealed applied configuration")
	digest := sha256.Sum256(artifact)
	artifactDigest := hex.EncodeToString(digest[:])
	job.original = executionplan.PostgresOriginalRecoveryFence{ContainerID: strings.Repeat("b", 64),
		StartedAt: startedAt.Add(-time.Hour), FinishedAt: startedAt,
		Data: backingchange.PostgresStorageIdentity{Device: 1, Inode: 2}}
	volume := ids.New(ids.KindVolume)
	job.candidate = executionplan.DormantBackingCandidate{ContainerID: strings.Repeat("c", 64),
		DataVolumeID: volume, DataDockerName: "gp_vol_" + strings.ToLower(volume), DataDevice: 1, DataInode: 3}
	job.bound = executionplan.BoundBackingChange{Attempt: attempt, VerifiedPostgresCandidate: &job.candidate,
		Prior: &backingchange.DirectPredecessor{AppliedArtifactSHA256: artifactDigest}}
	job.retiredCandidate = executionplan.DormantPostgresRetirementReadback{ForwardAttemptID: attempt.ID,
		VerifiedRevision: retirement.InspectionRevision, CleanupRevision: retirement.RetirementRevision,
		ContainerID: job.candidate.ContainerID, VolumeID: job.candidate.DataVolumeID,
		DockerName: job.candidate.DataDockerName, Device: job.candidate.DataDevice, Inode: job.candidate.DataInode, ObservedAt: now.Add(2 * time.Second)}
	retired, err := executionplan.EncodeInterruptedPostgresOriginalRetiredReport(scope, retirement,
		executionplan.InterruptedPostgresOriginalRetired{Original: job.original, Candidate: job.retiredCandidate})
	if err != nil {
		t.Fatal(err)
	}
	retiredAck := &agentpb.BackingChangePostgresOriginalRetiredAck{Scope: proto.CloneOf(scope),
		RetirementRevision: retirement.RetirementRevision, ReceiptRevision: 70,
		Restart: &agentpb.BackingChangePostgresOriginalRestartDelivery{
			OriginalAppliedArtifact: artifact, Retired: retired, RetiredRevision: 70,
		}}
	if err := workers.acceptInterruptedPostgresOriginalRetiredAck(retiredAck); err == nil {
		t.Fatal("accepted retirement receipt before reporting candidate absence")
	}
	job.awaitingRetiredAck = true
	wrongRetiredAck := proto.CloneOf(retiredAck)
	wrongRetiredAck.RetirementRevision++
	if err := workers.acceptInterruptedPostgresOriginalRetiredAck(wrongRetiredAck); err == nil {
		t.Fatal("accepted a receipt for a different retirement grant")
	}
	wrongRetiredAck = proto.CloneOf(retiredAck)
	wrongRetiredAck.Restart.OriginalAppliedArtifact[0] = 'a'
	if err := workers.acceptInterruptedPostgresOriginalRetiredAck(wrongRetiredAck); err == nil {
		t.Fatal("accepted a restart with different original applied configuration")
	}
	if err := workers.acceptInterruptedPostgresOriginalRetiredAck(retiredAck); err != nil {
		t.Fatal(err)
	}
	select {
	case <-job.retiredAck:
	default:
		t.Fatal("receipt did not release the retirement waiter")
	}
	clear(artifact)
	if job.restart == nil || string(job.restart.OriginalArtifact) != "sealed applied configuration" {
		t.Fatal("the worker did not acquire an independent copy of the exact applied configuration")
	}
	restartRequest, err := executionplan.EncodeInterruptedPostgresOriginalRestartRequest(scope,
		executionplan.InterruptedPostgresOriginalRestartRequest{RetiredRevision: 70, Original: job.original,
			OriginalArtifactSHA256: artifactDigest, ObservedAt: now.Add(3 * time.Second)})
	if err != nil {
		t.Fatal(err)
	}
	restartGrant, err := executionplan.EncodeInterruptedPostgresOriginalRestartGrant(restartRequest, 80,
		now.Add(4*time.Second), now.Add(time.Minute), false)
	if err != nil {
		t.Fatal(err)
	}
	if err := workers.acceptInterruptedPostgresOriginalRestartGrant(restartGrant); err == nil {
		t.Fatal("accepted an original start grant before the worker requested it")
	}
	job.restartRequest = restartRequest
	wrongGrant := proto.CloneOf(restartGrant)
	wrongGrant.Accepted.RetiredRevision++
	if err := workers.acceptInterruptedPostgresOriginalRestartGrant(wrongGrant); err == nil {
		t.Fatal("accepted a start grant echoing a different retired receipt")
	}
	if err := workers.acceptInterruptedPostgresOriginalRestartGrant(restartGrant); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-job.restartGrant:
		if got.StartRevision != 80 || got.ReadbackOnly {
			t.Fatalf("received a different restart grant: %+v", got)
		}
	default:
		t.Fatal("the worker did not receive the exact restart grant")
	}
	replay := proto.CloneOf(restartGrant)
	replay.ReadbackOnly = true
	if err := workers.acceptInterruptedPostgresOriginalRestartGrant(replay); err != nil {
		t.Fatal(err)
	}
	select {
	case <-job.restartGrant:
		t.Fatal("replayed grant attempted to dispatch twice")
	default:
	}
	runningObservedAt := now.Add(5 * time.Second)
	runningRecordedAt := now.Add(6 * time.Second)
	runningAck := &agentpb.BackingChangePostgresOriginalRunningAck{
		Scope:                     proto.CloneOf(scope),
		StartRevision:             80,
		RunningRevision:           90,
		RunningRecordedAtUnixNano: runningRecordedAt.UnixNano(),
	}
	if err := workers.acceptInterruptedPostgresOriginalRunningAck(runningAck); err == nil {
		t.Fatal("accepted running acknowledgement before reporting the original primary")
	}
	job.startRevision, job.awaitingRunningAck = 80, true
	job.runningObservedAt = runningObservedAt
	job.policy = newInterruptedPostgresOriginalPolicyExecution()
	policy := backingchange.RestartPolicy{Name: "on-failure", MaximumRetryCount: 3}
	job.bound.Prior.Target.RestartPolicy = policy
	wrongRunningAck := proto.CloneOf(runningAck)
	wrongRunningAck.StartRevision++
	if err := workers.acceptInterruptedPostgresOriginalRunningAck(wrongRunningAck); err == nil {
		t.Fatal("accepted a running receipt for a different dispatch")
	}
	wrongRunningAck = proto.CloneOf(runningAck)
	wrongRunningAck.RunningRecordedAtUnixNano = runningObservedAt.Add(-time.Nanosecond).UnixNano()
	if err := workers.acceptInterruptedPostgresOriginalRunningAck(wrongRunningAck); err == nil {
		t.Fatal("accepted a running receipt recorded before the original's serving observation")
	}
	if err := workers.acceptInterruptedPostgresOriginalRunningAck(runningAck); err != nil {
		t.Fatal(err)
	}
	select {
	case <-job.runningAck:
	default:
		t.Fatal("exact running receipt did not release the worker")
	}
	if !job.runningRecordedAt.Equal(runningRecordedAt) {
		t.Fatal("the restart policy did not receive the durable running timestamp")
	}
	policyRequest, err := executionplan.EncodeInterruptedPostgresOriginalPolicyRequest(
		scope,
		executionplan.InterruptedPostgresOriginalPolicyRequest{
			RunningRevision: 90, ObservedAt: now.Add(8 * time.Second),
			Original: executionplan.PostgresRollbackStartedRuntime{ContainerID: job.original.ContainerID,
				LocalImageID: "sha256:" + strings.Repeat("d", 64), ArtifactSHA256: artifactDigest,
				NetworkID: strings.Repeat("e", 64), EndpointID: strings.Repeat("f", 64), Address: "10.40.0.4",
				StartedAt: runningObservedAt, Storage: job.original.Data},
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	policyGrant, err := executionplan.EncodeInterruptedPostgresOriginalPolicyGrant(policyRequest, 100, policy,
		now.Add(9*time.Second), now.Add(time.Minute), false)
	if err != nil {
		t.Fatal(err)
	}
	if err := workers.acceptInterruptedPostgresOriginalPolicyGrant(policyGrant); err == nil {
		t.Fatal("accepted a restart-policy grant before the worker requested it")
	}
	job.policy.request = policyRequest
	wrongPolicy := proto.CloneOf(policyGrant)
	wrongPolicy.MaximumRetryCount++
	if err := workers.acceptInterruptedPostgresOriginalPolicyGrant(wrongPolicy); err == nil {
		t.Fatal("accepted a restart policy different from the sealed predecessor")
	}
	if err := workers.acceptInterruptedPostgresOriginalPolicyGrant(policyGrant); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-job.policy.grant:
		if got.ActionRevision != 100 || got.ReadbackOnly || got.Policy != policy {
			t.Fatalf("received a different restart-policy grant: %+v", got)
		}
	default:
		t.Fatal("the worker did not receive the restart-policy grant")
	}
	replayedPolicy := proto.CloneOf(policyGrant)
	replayedPolicy.ReadbackOnly = true
	if err := workers.acceptInterruptedPostgresOriginalPolicyGrant(replayedPolicy); err != nil {
		t.Fatal(err)
	}
	select {
	case <-job.policy.grant:
		t.Fatal("replayed restart-policy grant attempted to dispatch twice")
	default:
	}
	policyAck := &agentpb.BackingChangePostgresOriginalPolicyAck{
		Scope:           proto.CloneOf(scope),
		ActionRevision:  100,
		ReceiptRevision: 110,
	}
	if err := workers.acceptInterruptedPostgresOriginalPolicyAck(policyAck); err == nil {
		t.Fatal("accepted restart-policy receipt before the worker reported the policy")
	}
	job.policy.actionRevision = 100
	wrongPolicyAck := proto.CloneOf(policyAck)
	wrongPolicyAck.ActionRevision++
	if err := workers.acceptInterruptedPostgresOriginalPolicyAck(wrongPolicyAck); err == nil {
		t.Fatal("accepted a receipt for a different restart-policy grant")
	}
	if err := workers.acceptInterruptedPostgresOriginalPolicyAck(policyAck); err != nil {
		t.Fatal(err)
	}
	select {
	case <-job.policy.ack:
	default:
		t.Fatal("exact restart-policy receipt did not release the worker")
	}
	if err := workers.consume(executionOutput{attempt: attempt}); err != nil {
		t.Fatal(err)
	}
	if len(workers.active) != 0 {
		t.Fatal("the read-only observer retained an execution slot")
	}
	if err := workers.acceptInterruptedPostgresOriginalRecoveryAck(ack); err != nil {
		t.Fatal(err)
	}
}
