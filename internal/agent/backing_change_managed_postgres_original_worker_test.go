package agent

import (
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

func TestManagedPostgresOriginalRecoveryAckMatchesOnlyPendingRequest(t *testing.T) {
	forward, replacement, wire := managedPostgresOriginalWorkerFixture(t)
	request, err := executionplan.EncodeManagedPostgresOriginalRequest(
		wire,
		executionplan.ManagedPostgresOriginalStartGrant,
		executionplan.ManagedOriginalStartPreflight{RetiredRevision: 20},
	)
	if err != nil {
		t.Fatal(err)
	}
	wrong, err := executionplan.EncodeManagedPostgresOriginalRequest(
		wire,
		executionplan.ManagedPostgresOriginalStartGrant,
		executionplan.ManagedOriginalStartPreflight{RetiredRevision: 21},
	)
	if err != nil {
		t.Fatal(err)
	}
	grant := executionplan.ManagedOriginalStartGrant{AdmittedBy: replacement}
	bad, err := executionplan.EncodeManagedPostgresOriginalAck(wrong, 30, grant, nil)
	if err != nil {
		t.Fatal(err)
	}
	good, err := executionplan.EncodeManagedPostgresOriginalAck(request, 30, grant, nil)
	if err != nil {
		t.Fatal(err)
	}
	pending := &managedPostgresOriginalPending{request: request, ready: make(chan struct{})}
	workers := &executionWorkers{identity: replacement, active: map[string]activeExecution{
		forward.WorkItemID: {
			attempt:                 forward,
			managedPostgresOriginal: &managedPostgresOriginalExecution{scope: wire, pending: pending},
		},
	}}
	if err := workers.acceptManagedPostgresOriginalAck(bad); err == nil || pending.ack != nil {
		t.Fatal("mismatched action body released the pending worker")
	}
	select {
	case <-pending.ready:
		t.Fatal("mismatched acknowledgement signaled the worker")
	default:
	}
	if err := workers.acceptManagedPostgresOriginalAck(good); err != nil || !proto.Equal(pending.ack, good) ||
		pending.ack == good {
		t.Fatalf("exact acknowledgement was not copied into worker ownership: %v", err)
	}
	select {
	case <-pending.ready:
	default:
		t.Fatal("exact acknowledgement did not release the matching request")
	}
	if err := workers.acceptManagedPostgresOriginalAck(good); err != nil {
		t.Fatalf("exact duplicate acknowledgement was refused: %v", err)
	}
}

func TestManagedPostgresOriginalRecoveryKeepsHistoricalStartActorSeparate(t *testing.T) {
	forward, replacement, _ := managedPostgresOriginalWorkerFixture(t)
	startActor := workexecution.Identity{
		Executor:   workexecution.Agent,
		HostID:     replacement.HostID,
		AgentID:    ids.New(ids.KindAgent),
		Generation: 2,
	}
	candidate := executionplan.DormantBackingCandidate{
		ContainerID: strings.Repeat("d", 64),
		DataDevice:  1,
		DataInode:   3,
	}
	fence := executionplan.PostgresRollbackFencedRuntime{ContainerID: strings.Repeat("a", 64),
		StartedAt: forward.AssignedAt.Add(-time.Hour), FinishedAt: forward.AssignedAt.Add(time.Second),
		Storage: backingchange.PostgresStorageIdentity{Device: 1, Inode: 2}}
	scope := executionplan.ManagedPostgresOriginalScope{Forward: forward, Replacement: replacement,
		VerifiedRevision: 5, CandidateGrantRevision: 3, FenceRevision: 7, PhaseRevision: 10, Fence: fence}
	delivery := executionplan.ManagedPostgresOriginalDelivery{Scope: scope,
		Bound: executionplan.BoundBackingChange{VerifiedPostgresCandidate: &candidate}}
	resume := executionplan.ManagedOriginalRecoveryResume{
		RetiredRevision: 20,
		Retired: executionplan.ManagedOriginalRetired{
			CleanupRevision: 18,
			Observation: executionplan.ManagedOriginalRetirementObservation{Candidate: candidate, Fence: fence,
				CandidateAbsent: true, VolumeAbsent: true, DirectoryAbsent: true, ObservedAt: fence.FinishedAt.Add(time.Second)},
			Private: executionplan.InterruptedPostgresCandidateReadback{ForwardAttemptID: forward.ID,
				CandidateGrantRevision: scope.CandidateGrantRevision, CleanupGrantRevision: 18, ObservedAt: fence.FinishedAt.Add(2 * time.Second)},
		},
	}
	input, err := managedPostgresOriginalInput(delivery, resume, startActor)
	if err != nil || input.Actor != replacement || input.Retirement.Replacement != startActor {
		t.Fatalf("original Start signer and current host observer were not preserved: %+v %v", input, err)
	}
	startActor.Generation = replacement.Generation
	if _, err := managedPostgresOriginalInput(delivery, resume, startActor); err == nil {
		t.Fatal("another identity claimed the current executor generation")
	}
	startActor.Generation = 2
	startActor.HostID = ids.New(ids.KindHost)
	if _, err := managedPostgresOriginalInput(delivery, resume, startActor); err == nil {
		t.Fatal("another host claimed retained Start authority")
	}
}

func managedPostgresOriginalWorkerFixture(
	t *testing.T,
) (workexecution.Attempt, workexecution.Identity, *agentpb.BackingChangeManagedPostgresOriginalScope) {
	t.Helper()
	old := workexecution.Identity{
		Executor:   workexecution.Agent,
		HostID:     ids.New(ids.KindHost),
		AgentID:    ids.New(ids.KindAgent),
		Generation: 1,
	}
	replacement := workexecution.Identity{
		Executor:   workexecution.Agent,
		HostID:     old.HostID,
		AgentID:    ids.New(ids.KindAgent),
		Generation: 3,
	}
	startedAt := time.Now().UTC().Add(-time.Minute)
	forward := workexecution.Attempt{
		ID:         ids.New(ids.KindAttempt),
		TaskID:     ids.New(ids.KindTask),
		WorkItemID: ids.New(ids.KindWorkItem),
		Direction:  workexecution.Forward,
		Number:     1,
		Executor:   old,
		AssignedAt: startedAt,
		StartedAt:  &startedAt,
		Deadline:   startedAt.Add(30 * time.Second),
		Input:      workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)},
	}
	encoded, err := workexecution.EncodeAgentAttempt(forward)
	if err != nil {
		t.Fatal(err)
	}
	var exit int32
	return forward, replacement, &agentpb.BackingChangeManagedPostgresOriginalScope{
		Forward:                  encoded,
		ForwardStartedAtUnixNano: startedAt.UnixNano(),
		ReplacementHostId:        replacement.HostID,
		ReplacementAgentId:       replacement.AgentID,
		ReplacementGeneration:    replacement.Generation,
		VerifiedRevision:         5,
		CandidateGrantRevision:   3,
		FenceRevision:            7,
		PhaseRevision:            10,
		Fence: &agentpb.BackingChangePostgresFencedRuntime{
			ContainerId:       strings.Repeat("a", 64),
			StartedAtUnixNano: startedAt.Add(-time.Hour).UnixNano(),
			FinishedAtUnixNano: startedAt.Add(time.Second).
				UnixNano(),
			RestartDisabled: true,
			ExitCode:        &exit,
			DataDevice:      1,
			DataInode:       2,
		},
	}
}
