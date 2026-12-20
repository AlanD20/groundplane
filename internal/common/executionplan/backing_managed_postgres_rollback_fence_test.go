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

func TestManagedPostgresRollbackFenceGrantBindsCommittedPreflightAndExactEffect(t *testing.T) {
	t.Parallel()
	attempt, snapshot := managedPostgresRollbackAssignmentFixture(t)
	progress, err := snapshot.Progress.Begin(snapshot.Plan)
	if err != nil {
		t.Fatal(err)
	}
	effect := *progress.Pending
	const preflightRevision int64 = 20
	request, err := EncodeManagedPostgresRollbackFenceGrantRequest(attempt, preflightRevision)
	if err != nil {
		t.Fatal(err)
	}
	claimed, preflight, err := OpenManagedPostgresRollbackFenceGrantRequest(request, attempt.Executor)
	if err != nil || preflight != preflightRevision || !workexecution.SameAssignment(claimed, attempt) ||
		!claimed.StartedAt.Equal(*attempt.StartedAt) {
		t.Fatalf("expected exact running attempt and preflight revision: %v", err)
	}
	admittedAt := attempt.StartedAt.Add(time.Second)
	for _, replay := range []bool{false, true} {
		wire, err := EncodeManagedPostgresRollbackFenceGrant(request, effect, preflightRevision+1, admittedAt, replay)
		if err != nil {
			t.Fatal(err)
		}
		grant, err := OpenManagedPostgresRollbackFenceGrant(wire, request, effect)
		if err != nil ||
			grant != (ManagedPostgresRollbackFenceAdmission{Effect: effect, Revision: preflightRevision + 1, AdmittedAt: admittedAt, Replay: replay}) {
			t.Fatalf("expected exact immutable grant: %v", err)
		}
		for name, mutate := range map[string]func(*agentpb.BackingChangeManagedPostgresRollbackFenceGrant){
			"stale preflight": func(changed *agentpb.BackingChangeManagedPostgresRollbackFenceGrant) {
				changed.Accepted.PreflightRevision--
			},
			"uncommitted revision": func(changed *agentpb.BackingChangeManagedPostgresRollbackFenceGrant) {
				changed.GrantRevision = preflightRevision
			},
			"before work start": func(changed *agentpb.BackingChangeManagedPostgresRollbackFenceGrant) {
				changed.AdmittedAtUnixNano = attempt.StartedAt.Add(-time.Nanosecond).UnixNano()
			},
			"at deadline": func(changed *agentpb.BackingChangeManagedPostgresRollbackFenceGrant) {
				changed.AdmittedAtUnixNano = attempt.Deadline.UnixNano()
			},
			"other approval": func(changed *agentpb.BackingChangeManagedPostgresRollbackFenceGrant) {
				changed.Accepted.Attempt.Input.Sha256[0]++
			},
			"other plan proof": func(changed *agentpb.BackingChangeManagedPostgresRollbackFenceGrant) { changed.Effect.Plan.Sha256[0]++ },
			"other runtime": func(changed *agentpb.BackingChangeManagedPostgresRollbackFenceGrant) {
				changed.Effect.TargetRuntime.Sha256[0]++
			},
			"other volume": func(changed *agentpb.BackingChangeManagedPostgresRollbackFenceGrant) {
				changed.Effect.TargetVolumeId = ids.New(ids.KindVolume)
			},
		} {
			t.Run(name, func(t *testing.T) {
				changed := proto.CloneOf(wire)
				mutate(changed)
				if _, err := OpenManagedPostgresRollbackFenceGrant(changed, request, effect); err == nil {
					t.Fatal("accepted a substituted grant")
				}
			})
		}
	}
	lateEffect := effect
	lateEffect.Step = backingchange.EnableOriginal
	if _, err := EncodeManagedPostgresRollbackFenceGrant(request, lateEffect, preflightRevision+1, admittedAt, false); err == nil {
		t.Fatal("encoded an original Start as current-primary fence authority")
	}
	foreign := attempt.Executor
	foreign.Generation++
	if _, _, err := OpenManagedPostgresRollbackFenceGrantRequest(request, foreign); err == nil {
		t.Fatal("accepted another Agent generation")
	}
}

func TestManagedPostgresRollbackFenceActionsEchoFullAuthority(t *testing.T) {
	t.Parallel()
	attempt, snapshot := managedPostgresRollbackAssignmentFixture(t)
	progress, err := snapshot.Progress.Begin(snapshot.Plan)
	if err != nil {
		t.Fatal(err)
	}
	disable := agentpb.BackingChangePostgresFenceAction_BACKING_CHANGE_POSTGRES_FENCE_ACTION_DISABLE_RESTART
	shutdown := agentpb.BackingChangePostgresFenceAction_BACKING_CHANGE_POSTGRES_FENCE_ACTION_REQUEST_SHUTDOWN
	for _, action := range []agentpb.BackingChangePostgresFenceAction{disable, shutdown} {
		expected := ManagedPostgresRollbackFenceAction{GrantRevision: 21, Effect: *progress.Pending, Action: action}
		request, err := EncodeManagedPostgresRollbackFenceAction(attempt, expected)
		if err != nil {
			t.Fatal(err)
		}
		claimed, actual, err := OpenManagedPostgresRollbackFenceAction(request, attempt.Executor)
		if err != nil || !workexecution.SameAssignment(claimed, attempt) ||
			!claimed.StartedAt.Equal(*attempt.StartedAt) || actual != expected {
			t.Fatalf("expected exact running action scope: %v", err)
		}
		ack, err := EncodeManagedPostgresRollbackFenceActionAck(request, 22, true)
		if err != nil {
			t.Fatal(err)
		}
		if revision, replay, err := OpenManagedPostgresRollbackFenceActionAck(ack, request); err != nil ||
			revision != 22 ||
			!replay {
			t.Fatalf("consumed action did not preserve original revision and replay: %v", err)
		}
		wrong := proto.CloneOf(request)
		wrong.Effect.TargetRuntime.Sha256[0]++
		if _, _, err := OpenManagedPostgresRollbackFenceActionAck(ack, wrong); err == nil {
			t.Fatal("accepted an ACK for a different exact host action")
		}
		wrong = proto.CloneOf(request)
		wrong.Action = agentpb.BackingChangePostgresFenceAction(29)
		if _, _, err := OpenManagedPostgresRollbackFenceAction(wrong, attempt.Executor); err == nil {
			t.Fatal("accepted unknown action")
		}
		wrong = proto.CloneOf(request)
		wrong.AttemptStartedAtUnixNano = 0
		if _, _, err := OpenManagedPostgresRollbackFenceAction(wrong, attempt.Executor); err == nil {
			t.Fatal("accepted a request without its exact native Start")
		}
		wrong = proto.CloneOf(request)
		wrong.Effect.TargetRuntime.Sha256 = []byte(strings.Repeat("x", 31))
		if _, _, err := OpenManagedPostgresRollbackFenceAction(wrong, attempt.Executor); err == nil {
			t.Fatal("accepted a malformed target digest")
		}
	}
}
