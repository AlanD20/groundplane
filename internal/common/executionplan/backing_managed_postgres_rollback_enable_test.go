package executionplan

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"google.golang.org/protobuf/proto"
)

func TestManagedPostgresRollbackEnableAndStartedKeepOriginalLineage(t *testing.T) {
	t.Parallel()
	attempt, selected, artifact := managedPostgresRollbackAssignmentFixtureWithArtifact(t)
	saved, _, fence := managedPostgresRollbackFencedFixture(t, attempt, selected)
	saved.FenceRevision, saved.FenceProof, saved.Fenced = 28, workexecution.Input{
		ID:     attempt.Input.ID,
		SHA256: strings.Repeat("e", 64),
	}, &fence
	verified := ManagedPostgresRollbackOriginalObservation{
		FenceRevision:          saved.FenceRevision,
		FenceProof:             saved.FenceProof,
		OriginalImageID:        saved.Original.Primary.ImageID,
		OriginalArtifactSHA256: saved.Original.PrimaryArtifactSHA256,
		Route:                  fence.Route,
		ObservedAt:             fence.ObservedAt.Add(time.Second),
	}
	if _, err := ManagedPostgresRollbackEnableEffect(saved); err == nil {
		t.Fatal("derived authority before the original verification was committed")
	}
	saved.OriginalVerificationRevision, saved.CheckpointRevision = 30, 30
	saved.OriginalVerificationProof, saved.OriginalVerified = workexecution.Input{
		ID:     attempt.Input.ID,
		SHA256: strings.Repeat("d", 64),
	}, &verified
	effect, err := ManagedPostgresRollbackEnableEffect(saved)
	if err != nil || effect.Step != backingchange.EnableOriginal || effect.Sequence != 3 ||
		effect.After != saved.OriginalVerificationProof || effect.Target != saved.Plan.Request.Retained {
		t.Fatalf("EnableOriginal did not follow both committed rollback receipts: %v", err)
	}
	request, err := EncodeManagedPostgresRollbackEnableRequest(
		attempt,
		saved.OriginalVerificationRevision,
		saved.OriginalVerificationProof,
	)
	if err != nil {
		t.Fatal(err)
	}
	claimed, revision, proof, err := OpenManagedPostgresRollbackEnableRequest(request, attempt.Executor)
	if err != nil || revision != saved.OriginalVerificationRevision || proof != saved.OriginalVerificationProof ||
		!workexecution.SameAssignment(claimed, attempt) || !claimed.StartedAt.Equal(*attempt.StartedAt) {
		t.Fatalf("request changed the original verification or running Work: %v", err)
	}

	available := ManagedPostgresRollbackEnableAdmission{
		Effect:           effect,
		Revision:         32,
		AdmittedAt:       verified.ObservedAt.Add(time.Second),
		Replay:           true,
		OriginalArtifact: artifact,
	}
	grant, err := EncodeManagedPostgresRollbackEnableGrant(request, saved, available)
	if err != nil {
		t.Fatal(err)
	}
	admitted, err := OpenManagedPostgresRollbackEnableGrant(grant, request, saved)
	if err != nil || admitted.Effect != effect || admitted.Revision != available.Revision ||
		admitted.AdmittedAt != available.AdmittedAt ||
		!admitted.Replay ||
		!bytes.Equal(admitted.OriginalArtifact, artifact) {
		t.Fatalf("grant lost its exact readback-only meaning or predecessor bytes: %v", err)
	}
	bad := proto.CloneOf(grant)
	bad.Effect.After.Sha256[0]++
	if _, err := OpenManagedPostgresRollbackEnableGrant(bad, request, saved); err == nil {
		t.Fatal("accepted a Start effect with a different previous proof")
	}
	bad = proto.CloneOf(grant)
	bad.OriginalArtifact[0] ^= 1
	if _, err := OpenManagedPostgresRollbackEnableGrant(bad, request, saved); err == nil {
		t.Fatal("accepted a different original Compose artifact")
	}
	bad = proto.CloneOf(grant)
	bad.AdmittedAtUnixNano = verified.ObservedAt.Add(-time.Nanosecond).UnixNano()
	if _, err := OpenManagedPostgresRollbackEnableGrant(bad, request, saved); err == nil {
		t.Fatal("accepted a Start grant that predated original verification")
	}

	started := ManagedPostgresRollbackStartedObservation{
		GrantRevision:        admitted.Revision,
		VerificationRevision: saved.OriginalVerificationRevision,
		VerificationProof:    saved.OriginalVerificationProof,
		OriginalContainerID:  saved.Original.Primary.ContainerID,
		OriginalStartedAt:    admitted.AdmittedAt.Add(time.Second),
		OriginalEndpointID:   strings.Repeat("f", 64),
		OriginalStorage:      saved.Original.PrimaryStorage,
		Candidate:            fence.Candidate,
		Route:                verified.Route,
		ObservedAt:           admitted.AdmittedAt.Add(2 * time.Second),
	}
	if err := ValidateManagedPostgresRollbackStartedObservation(attempt, saved, admitted, started); err != nil {
		t.Fatal(err)
	}
	wrong := started
	wrong.OriginalStartedAt = admitted.AdmittedAt.Add(-time.Nanosecond)
	if ValidateManagedPostgresRollbackStartedObservation(attempt, saved, admitted, wrong) == nil {
		t.Fatal("accepted a process before the original Start admission")
	}
	wrong = started
	wrong.OriginalEndpointID = saved.Original.PrimaryEndpointID
	if ValidateManagedPostgresRollbackStartedObservation(attempt, saved, admitted, wrong) == nil {
		t.Fatal("accepted the earlier private endpoint instead of the new one")
	}
	wrong = started
	wrong.Candidate.FinishedAt = wrong.Candidate.FinishedAt.Add(time.Nanosecond)
	if ValidateManagedPostgresRollbackStartedObservation(attempt, saved, admitted, wrong) == nil {
		t.Fatal("accepted a candidate stopped after the committed fence")
	}
	report, err := EncodeManagedPostgresRollbackStartedReport(attempt, started)
	if err != nil {
		t.Fatal(err)
	}
	claimed, decoded, err := OpenManagedPostgresRollbackStartedReport(report, attempt.Executor)
	if err != nil || decoded != started || !claimed.StartedAt.Equal(*attempt.StartedAt) {
		t.Fatalf("started report lost exact process or running Work: %v", err)
	}
	startedProof := workexecution.Input{ID: attempt.Input.ID, SHA256: strings.Repeat("c", 64)}
	ack, err := EncodeManagedPostgresRollbackStartedAck(report, 33, startedProof)
	if err != nil {
		t.Fatal(err)
	}
	if receipt, err := OpenManagedPostgresRollbackStartedAck(ack, report); err != nil ||
		receipt != (ManagedPostgresRollbackStartedReceipt{Revision: 33, Proof: startedProof}) {
		t.Fatalf("start acknowledgement lost immutable readback proof: %v", err)
	}
	altered := proto.CloneOf(report)
	altered.OriginalDataInode++
	if _, err := OpenManagedPostgresRollbackStartedAck(ack, altered); err == nil {
		t.Fatal("start acknowledgement accepted different storage")
	}
	ClearManagedPostgresRollbackEnableGrant(grant)
	if grant.OriginalArtifact != nil || !bytes.Equal(admitted.OriginalArtifact, make([]byte, len(artifact))) ||
		bytes.Equal(artifact, admitted.OriginalArtifact) {
		t.Fatal("clearing grant did not erase exactly its owned bytes")
	}

	saved.ReadRevision, saved.CheckpointRevision, saved.StartedRevision = 33, 33, 33
	saved.Started, saved.StartedProof = &started, startedProof
	assignment, err := EncodeManagedPostgresRollbackAssignment(attempt, saved)
	if err != nil {
		t.Fatal(err)
	}
	_, resumed, err := OpenManagedPostgresRollbackAssignment(assignment, attempt.Executor)
	if err != nil || resumed.Started == nil || *resumed.Started != started || resumed.StartedRevision != 33 ||
		resumed.StartedProof != startedProof || resumed.FenceProof != saved.FenceProof ||
		resumed.OriginalVerificationProof != saved.OriginalVerificationProof || resumed.Progress.Pending != nil {
		t.Fatalf("checkpoint 3 did not preserve the exact Start proof chain: %v", err)
	}
	saved.StartedProof = saved.FenceProof
	if _, err := EncodeManagedPostgresRollbackAssignment(attempt, saved); err == nil {
		t.Fatal("reconnect reused a previous checkpoint proof for Start")
	}
}
