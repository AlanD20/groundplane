package executionplan

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"google.golang.org/protobuf/proto"
)

func TestManagedPostgresRollbackShutdownTakeoverBindsLateStopToFreshAdmission(t *testing.T) {
	t.Parallel()
	attempt, selected, artifact := managedPostgresRollbackAssignmentFixtureWithArtifact(t)
	cp0, grant, observed := managedPostgresRollbackFencedFixture(t, attempt, selected)
	grant.Replay = true
	actor := attempt.Executor
	actor.Generation++
	issued := attempt.Deadline.Add(time.Second)
	scope := ManagedPostgresRollbackShutdownTakeoverScope{
		PreflightRevision:  cp0.PreflightRevision,
		GrantRevision:      grant.Revision,
		DisabledRevision:   grant.Revision + 1,
		DisabledAdmittedAt: grant.AdmittedAt.Add(time.Second),
		Recovery: ManagedPostgresRollbackServingRecovery{
			Actor:      actor,
			Revision:   39,
			AdmittedAt: issued,
			ExpiresAt:  issued.Add(time.Minute),
		},
	}
	delivery, err := EncodeManagedPostgresRollbackShutdownTakeoverDelivery(attempt, cp0, grant, scope)
	if err != nil {
		t.Fatal(err)
	}
	defer ClearManagedPostgresRollbackShutdownTakeoverDelivery(delivery)
	old, opened, admission, openedScope, err := OpenManagedPostgresRollbackShutdownTakeoverDelivery(delivery, actor)
	if err != nil || !workexecution.SameAssignment(old, attempt) || opened.PreflightRevision != cp0.PreflightRevision ||
		admission != grant || openedScope != scope {
		t.Fatalf("takeover lost exact old attempt or restart exclusion: %v", err)
	}
	bad := proto.CloneOf(delivery)
	bad.Scope.DisabledRevision = bad.Scope.GrantRevision
	if _, _, _, _, err := OpenManagedPostgresRollbackShutdownTakeoverDelivery(bad, actor); err == nil {
		t.Fatal("shutdown takeover accepted a grant without consumed restart exclusion")
	}
	request, err := EncodeManagedPostgresRollbackShutdownTakeoverRequest(old, opened, admission, scope)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := OpenManagedPostgresRollbackShutdownTakeoverRequest(request, attempt.Executor); err == nil {
		t.Fatal("original Agent reopened replacement shutdown scope")
	}
	shutdownRevision, shutdownAt := scope.Recovery.Revision+1, issued.Add(time.Second)
	observed.Candidate.FinishedAt, observed.ObservedAt = shutdownAt.Add(time.Second), shutdownAt.Add(2*time.Second)
	observed.PreflightRevision, observed.DisabledRevision, observed.ShutdownRevision = scope.PreflightRevision, scope.DisabledRevision, shutdownRevision
	observed.ShutdownAdmittedAt, observed.Takeover = shutdownAt, scope
	observed.Recovery = ManagedPostgresRollbackServingRecovery{
		Actor:      actor,
		Revision:   shutdownRevision + 1,
		AdmittedAt: shutdownAt,
		ExpiresAt:  observed.ObservedAt.Add(time.Minute),
	}
	closed := managedPostgresRollbackFencedRecoveryObservationScope(observed)
	next, err := EncodeManagedPostgresRollbackFencedRecoveryDelivery(old, opened, admission, closed)
	if err != nil {
		t.Fatal(err)
	}
	defer ClearManagedPostgresRollbackFencedRecoveryDelivery(next)
	for _, fresh := range []bool{false, true} {
		ack, err := EncodeManagedPostgresRollbackShutdownTakeoverAck(request, shutdownRevision, fresh, next)
		if err != nil {
			t.Fatal(err)
		}
		revision, authorized, err := OpenManagedPostgresRollbackShutdownTakeoverAck(ack, request)
		if err != nil || revision != shutdownRevision || authorized != fresh {
			t.Fatalf("takeover changed committed shutdown permission: %v", err)
		}
		wrong := proto.CloneOf(ack)
		wrong.FencedRecovery.Scope.Takeover.DisabledAdmittedAtUnixNano--
		if _, _, err := OpenManagedPostgresRollbackShutdownTakeoverAck(wrong, request); err == nil {
			t.Fatal("ack accepted substituted restart-exclusion history")
		}
		ClearManagedPostgresRollbackShutdownTakeoverAck(ack)
	}
	report, err := EncodeManagedPostgresRollbackFencedRecoveryReport(old, observed)
	if err != nil {
		t.Fatal(err)
	}
	_, roundTrip, err := OpenManagedPostgresRollbackFencedRecoveryReport(report, actor)
	if err != nil || roundTrip != observed {
		t.Fatalf("late stopped-pair readback lost exact takeover history: %v", err)
	}
	if err := ValidateManagedPostgresRollbackFencedRecoveryObservation(old, opened, admission, roundTrip); err != nil {
		t.Fatal(err)
	}
	expired := observed
	expired.Candidate.FinishedAt, expired.ObservedAt = scope.Recovery.ExpiresAt, scope.Recovery.ExpiresAt
	if ValidateManagedPostgresRollbackFencedRecoveryObservation(old, opened, admission, expired) == nil {
		t.Fatal("readback credited a stop after takeover authorization ended")
	}
	withoutHistory := observed
	withoutHistory.Takeover = ManagedPostgresRollbackShutdownTakeoverScope{}
	if ValidateManagedPostgresRollbackFencedRecoveryObservation(old, opened, admission, withoutHistory) == nil {
		t.Fatal("readback credited a late stop lacking consumed takeover proof")
	}
	cp1 := cp0
	cp1.FenceRevision, cp1.Fenced = observed.Recovery.Revision+1, &observed
	cp1.FenceProof = workexecution.Input{ID: attempt.Input.ID, SHA256: strings.Repeat("a", 64)}
	cp1.CheckpointRevision, cp1.ReadRevision = cp1.FenceRevision, cp1.FenceRevision
	verifyLease := ManagedPostgresRollbackServingRecovery{Actor: actor, Revision: cp1.FenceRevision + 1,
		AdmittedAt: observed.ObservedAt.Add(time.Second), ExpiresAt: observed.ObservedAt.Add(time.Minute)}
	if _, err := EncodeManagedPostgresRollbackOriginalRecoveryDelivery(old, cp1, verifyLease, artifact); err != nil {
		t.Fatalf("late fenced pair did not reopen for separately authorized original verification: %v", err)
	}
}
