package executionplan

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"google.golang.org/protobuf/proto"
)

func TestManagedPostgresRollbackOriginalArtifactAndReceiptKeepFenceLineage(t *testing.T) {
	t.Parallel()
	attempt, selected, artifact := managedPostgresRollbackAssignmentFixtureWithArtifact(t)
	saved, _, fenced := managedPostgresRollbackFencedFixture(t, attempt, selected)
	saved.FenceRevision, saved.CheckpointRevision, saved.Fenced = 28, 28, &fenced
	saved.FenceProof = workexecution.Input{ID: attempt.Input.ID, SHA256: strings.Repeat("e", 64)}
	request, err := EncodeManagedPostgresRollbackOriginalArtifactRequest(attempt, saved.FenceRevision, saved.FenceProof)
	if err != nil {
		t.Fatal(err)
	}
	claimed, revision, proof, err := OpenManagedPostgresRollbackOriginalArtifactRequest(request, attempt.Executor)
	if err != nil || revision != saved.FenceRevision || proof != saved.FenceProof ||
		!workexecution.SameAssignment(claimed, attempt) || !claimed.StartedAt.Equal(*attempt.StartedAt) {
		t.Fatalf("request changed its exact committed fence or running Work: %v", err)
	}
	delivery, err := EncodeManagedPostgresRollbackOriginalArtifactDelivery(request, saved, artifact)
	if err != nil {
		t.Fatal(err)
	}
	borrowed, err := OpenManagedPostgresRollbackOriginalArtifactDelivery(delivery, request, saved)
	if err != nil || !bytes.Equal(borrowed, artifact) {
		t.Fatalf("did not return the exact physical predecessor bytes: %v", err)
	}
	wrong := proto.CloneOf(delivery)
	wrong.Artifact[len(wrong.Artifact)-1] ^= 1
	if _, err := OpenManagedPostgresRollbackOriginalArtifactDelivery(wrong, request, saved); err == nil {
		t.Fatal("delivered a substituted original Compose artifact")
	}
	wrong = proto.CloneOf(delivery)
	wrong.Accepted.FenceRevision--
	if _, err := OpenManagedPostgresRollbackOriginalArtifactDelivery(wrong, request, saved); err == nil {
		t.Fatal("delivered original Compose under a different fence")
	}
	ClearManagedPostgresRollbackOriginalArtifactDelivery(delivery)
	if len(delivery.Artifact) != 0 || !bytes.Equal(borrowed, make([]byte, len(borrowed))) ||
		bytes.Equal(artifact, borrowed) {
		t.Fatal("clearing delivery failed to erase its owned Compose bytes")
	}

	observed := ManagedPostgresRollbackOriginalObservation{
		FenceRevision:          saved.FenceRevision,
		FenceProof:             saved.FenceProof,
		OriginalImageID:        saved.Original.Primary.ImageID,
		OriginalArtifactSHA256: saved.Original.PrimaryArtifactSHA256,
		Route:                  fenced.Route,
		ObservedAt:             fenced.ObservedAt.Add(time.Second),
	}
	if err := ValidateManagedPostgresRollbackOriginalObservation(attempt, saved, observed); err != nil {
		t.Fatal(err)
	}
	replaced := observed
	replaced.Route.SavedGeneration++
	if ValidateManagedPostgresRollbackOriginalObservation(attempt, saved, replaced) == nil {
		t.Fatal("verified original when the saved listener config had changed")
	}
	replaced = observed
	replaced.OriginalArtifactSHA256 = strings.Repeat("f", 64)
	if ValidateManagedPostgresRollbackOriginalObservation(attempt, saved, replaced) == nil {
		t.Fatal("verified original using a later Compose artifact")
	}
	replaced = observed
	replaced.ObservedAt = fenced.ObservedAt.Add(-time.Nanosecond)
	if ValidateManagedPostgresRollbackOriginalObservation(attempt, saved, replaced) == nil {
		t.Fatal("verified original using an observation predating the fence readback")
	}
	wire, err := EncodeManagedPostgresRollbackOriginalReport(attempt, observed)
	if err != nil {
		t.Fatal(err)
	}
	foreign := attempt.Executor
	foreign.Generation++
	if _, _, err := OpenManagedPostgresRollbackOriginalReport(wire, foreign); err == nil {
		t.Fatal("accepted another Agent generation for original verification")
	}
	claimed, actual, err := OpenManagedPostgresRollbackOriginalReport(wire, attempt.Executor)
	if err != nil || actual != observed || !claimed.StartedAt.Equal(*attempt.StartedAt) {
		t.Fatalf("report lost verification evidence or actual attempt start: %v", err)
	}
	verifiedProof := workexecution.Input{ID: attempt.Input.ID, SHA256: strings.Repeat("d", 64)}
	ack, err := EncodeManagedPostgresRollbackOriginalAck(wire, 30, verifiedProof)
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := OpenManagedPostgresRollbackOriginalAck(ack, wire)
	if err != nil || receipt != (ManagedPostgresRollbackOriginalReceipt{Revision: 30, Proof: verifiedProof}) {
		t.Fatalf("acknowledgment lost its own immutable verification evidence: %v", err)
	}
	if _, err := EncodeManagedPostgresRollbackOriginalAck(wire, 30, saved.FenceProof); err == nil {
		t.Fatal("fence proof could masquerade as original verification")
	}
	saved.OriginalVerificationRevision, saved.OriginalVerificationProof, saved.OriginalVerified = 30, verifiedProof, &observed
	saved.CheckpointRevision = 30
	assignment, err := EncodeManagedPostgresRollbackAssignment(attempt, saved)
	if err != nil {
		t.Fatal(err)
	}
	_, resumed, err := OpenManagedPostgresRollbackAssignment(assignment, attempt.Executor)
	if err != nil || resumed.FenceRevision != 28 || resumed.FenceProof != saved.FenceProof ||
		resumed.OriginalVerificationRevision != 30 || resumed.OriginalVerificationProof != verifiedProof ||
		resumed.OriginalVerified == nil || *resumed.OriginalVerified != observed || resumed.Progress.Pending != nil {
		t.Fatalf("reconnect changed the verification chain: %v", err)
	}
	saved.CheckpointRevision--
	if _, err := EncodeManagedPostgresRollbackAssignment(attempt, saved); err == nil {
		t.Fatal("accepted original verification that was not committed with checkpoint 2")
	}
}
