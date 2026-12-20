package executionplan

import (
	"bytes"
	"encoding/hex"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"google.golang.org/protobuf/proto"
)

func TestManagedPostgresRollbackSwitchRequiresExactActivationAndReverseReadback(t *testing.T) {
	t.Parallel()
	attempt, selected, artifact := managedPostgresRollbackAssignmentFixtureWithArtifact(t)
	saved, _, fenced := managedPostgresRollbackFencedFixture(t, attempt, selected)
	saved.FenceRevision, saved.FenceProof, saved.Fenced = 28, workexecution.Input{
		ID:     attempt.Input.ID,
		SHA256: strings.Repeat("e", 64),
	}, &fenced
	saved.OriginalVerificationRevision = 30
	saved.OriginalVerificationProof = workexecution.Input{ID: attempt.Input.ID, SHA256: strings.Repeat("d", 64)}
	saved.OriginalVerified = &ManagedPostgresRollbackOriginalObservation{
		FenceRevision:          saved.FenceRevision,
		FenceProof:             saved.FenceProof,
		OriginalImageID:        saved.Original.Primary.ImageID,
		OriginalArtifactSHA256: saved.Original.PrimaryArtifactSHA256,
		Route:                  fenced.Route,
		ObservedAt:             fenced.ObservedAt.Add(time.Second),
	}
	if _, err := ManagedPostgresRollbackSwitchEffect(saved); err == nil {
		t.Fatal("derived a reverse switch before the original Start receipt")
	}
	startedAt := saved.OriginalVerified.ObservedAt.Add(2 * time.Second)
	saved.Started = &ManagedPostgresRollbackStartedObservation{
		GrantRevision:        31,
		VerificationRevision: saved.OriginalVerificationRevision,
		VerificationProof:    saved.OriginalVerificationProof,
		OriginalContainerID:  saved.Original.Primary.ContainerID,
		OriginalStartedAt:    startedAt,
		OriginalEndpointID:   strings.Repeat("f", 64),
		OriginalStorage:      saved.Original.PrimaryStorage,
		Candidate:            fenced.Candidate,
		Route:                fenced.Route,
		ObservedAt:           startedAt.Add(time.Second),
	}
	saved.ReadRevision, saved.CheckpointRevision, saved.StartedRevision = 33, 33, 33
	saved.StartedProof = workexecution.Input{ID: attempt.Input.ID, SHA256: strings.Repeat("c", 64)}
	effect, err := ManagedPostgresRollbackSwitchEffect(saved)
	reverse := saved.Authority.Reverse
	if err != nil || effect.Step != backingchange.SwitchToOriginal || effect.Sequence != 4 ||
		effect.After != saved.StartedProof || effect.Target != saved.Plan.Request.Retained ||
		effect.ExpectedEndpointEpoch != reverse.Before.Generation || effect.EndpointEpoch != reverse.After.Generation {
		t.Fatalf("did not derive exact fourth effect and reviewed epochs: %v", err)
	}
	request, err := EncodeManagedPostgresRollbackSwitchRequest(attempt, saved.StartedRevision, saved.StartedProof)
	if err != nil {
		t.Fatal(err)
	}
	initial := ManagedPostgresRollbackSwitchAdmission{Effect: effect, Revision: 34,
		AdmittedAt: saved.Started.ObservedAt.Add(time.Second), OriginalArtifact: artifact}
	grant, err := EncodeManagedPostgresRollbackSwitchGrant(request, saved, initial)
	if err != nil {
		t.Fatal(err)
	}
	admission, err := OpenManagedPostgresRollbackSwitchGrant(grant, request, saved)
	if err != nil || admission.Revision != initial.Revision || admission.DispatchRevision != 0 ||
		admission.Replay || admission.Effect != effect || !bytes.Equal(admission.OriginalArtifact, artifact) {
		t.Fatalf("reservation lost exact artifact/effect or gained premature dispatch: %v", err)
	}
	wrong := proto.CloneOf(grant)
	wrong.DispatchRevision = 35
	if _, err := OpenManagedPostgresRollbackSwitchGrant(wrong, request, saved); err == nil {
		t.Fatal("a fresh reservation claimed already-consumed activation")
	}
	wrong.Replay = true
	if replay, err := OpenManagedPostgresRollbackSwitchGrant(wrong, request, saved); err != nil || !replay.Replay ||
		replay.DispatchRevision != 35 {
		t.Fatalf("reservation replay lost exact activation lineage: %v", err)
	}
	wrong.Effect.ExpectedEndpointEpoch++
	if _, err := OpenManagedPostgresRollbackSwitchGrant(wrong, request, saved); err == nil {
		t.Fatal("accepted a different old endpoint epoch")
	}
	dispatch, err := EncodeManagedPostgresRollbackSwitchDispatchRequest(request, initial.Revision)
	if err != nil {
		t.Fatal(err)
	}
	activated, err := EncodeManagedPostgresRollbackSwitchDispatchAck(dispatch, 35, false)
	if err != nil {
		t.Fatal(err)
	}
	revision, replay, err := OpenManagedPostgresRollbackSwitchDispatchAck(activated, dispatch)
	if err != nil || revision != 35 || replay {
		t.Fatalf("fresh activation lost its exact original admission: %v", err)
	}
	other := proto.CloneOf(dispatch)
	other.SwitchRequest.StartedProof.Sha256[0]++
	if _, _, err := OpenManagedPostgresRollbackSwitchDispatchAck(activated, other); err == nil {
		t.Fatal("activation ACK matched a different original Start")
	}
	sealed, err := reverse.Seal()
	if err != nil {
		t.Fatal(err)
	}
	checksum := sealed.AfterDigest()
	switched := ManagedPostgresRollbackSwitchObservation{GrantRevision: admission.Revision, DispatchRevision: revision,
		StartedRevision: saved.StartedRevision, StartedProof: saved.StartedProof, OriginalContainerID: saved.Started.OriginalContainerID,
		OriginalStartedAt: saved.Started.OriginalStartedAt, OriginalEndpointID: saved.Started.OriginalEndpointID,
		Route: backingendpoint.ManagedObservation{
			ActiveGeneration:  reverse.After.Generation,
			RestartGeneration: reverse.After.Generation,
			SavedGeneration:   reverse.After.Generation,
		}, ConfigSHA256: hex.EncodeToString(checksum[:]), ObservedAt: admission.AdmittedAt.Add(time.Second)}
	if ValidateManagedPostgresRollbackSwitchObservation(attempt, saved, admission, switched) == nil {
		t.Fatal("a reservation without activation could report a completed switch")
	}
	admission.DispatchRevision = revision
	if err := ValidateManagedPostgresRollbackSwitchObservation(attempt, saved, admission, switched); err != nil {
		t.Fatal(err)
	}
	changed := switched
	changed.ConfigSHA256 = saved.Current.ConfigSHA256
	if ValidateManagedPostgresRollbackSwitchObservation(attempt, saved, admission, changed) == nil {
		t.Fatal("accepted the pre-switch manifest as the reverse route")
	}
	changed = switched
	changed.OriginalEndpointID = saved.Original.PrimaryEndpointID
	if ValidateManagedPostgresRollbackSwitchObservation(attempt, saved, admission, changed) == nil {
		t.Fatal("accepted the original endpoint from before Start")
	}
	sent, err := EncodeManagedPostgresRollbackSwitchReport(attempt, switched)
	if err != nil {
		t.Fatal(err)
	}
	claimed, readback, err := OpenManagedPostgresRollbackSwitchReport(sent, attempt.Executor)
	if err != nil || !claimed.StartedAt.Equal(*attempt.StartedAt) || readback != switched {
		t.Fatalf("switch report lost native Start or exact activation: %v", err)
	}
	switchProof := workexecution.Input{ID: attempt.Input.ID, SHA256: strings.Repeat("b", 64)}
	if _, err := EncodeManagedPostgresRollbackSwitchAck(sent, revision, switchProof); err == nil {
		t.Fatal("activation revision could masquerade as committed switch receipt")
	}
	ack, err := EncodeManagedPostgresRollbackSwitchAck(sent, 37, switchProof)
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := OpenManagedPostgresRollbackSwitchAck(ack, sent)
	if err != nil || receipt != (ManagedPostgresRollbackSwitchReceipt{Revision: 37, Proof: switchProof}) {
		t.Fatalf("switch receipt proof changed over the wire: %v", err)
	}
	ClearManagedPostgresRollbackSwitchGrant(grant)
	if grant.OriginalArtifact != nil || !bytes.Equal(admission.OriginalArtifact, make([]byte, len(artifact))) {
		t.Fatal("did not clear owned original artifact bytes")
	}
	saved.ReadRevision, saved.CheckpointRevision, saved.SwitchRevision = 37, 37, 37
	saved.Switched, saved.SwitchProof = &switched, switchProof
	delivery, err := EncodeManagedPostgresRollbackAssignment(attempt, saved)
	if err != nil {
		t.Fatal(err)
	}
	_, resumed, err := OpenManagedPostgresRollbackAssignment(delivery, attempt.Executor)
	if err != nil || resumed.Switched == nil || *resumed.Switched != switched || resumed.SwitchProof != switchProof ||
		resumed.CheckpointRevision != 37 || resumed.StartedProof != saved.StartedProof || resumed.Progress.Pending != nil {
		t.Fatalf("checkpoint 4 lost the reverse switch receipt or gained new authority: %v", err)
	}
	saved.SwitchRevision--
	if _, err := EncodeManagedPostgresRollbackAssignment(attempt, saved); err == nil {
		t.Fatal("switch evidence did not match the checkpoint revision")
	}
}
