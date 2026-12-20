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

func TestManagedPostgresRollbackServingPreservesAuthorizedPostmasterAndRestoredPolicy(t *testing.T) {
	t.Parallel()
	attempt, saved, artifact := managedPostgresRollbackServingFixture(t)
	effect, err := ManagedPostgresRollbackServingEffect(saved)
	if err != nil || effect.Step != backingchange.VerifyOriginalServing || effect.Sequence != 5 ||
		effect.After != saved.SwitchProof || effect.Target != saved.Plan.Request.Retained ||
		effect.EndpointEpoch != saved.Switched.Route.ActiveGeneration {
		t.Fatalf("serving effect lost exact switch lineage: %v", err)
	}
	request, err := EncodeManagedPostgresRollbackServingRequest(attempt, saved.SwitchRevision, saved.SwitchProof)
	if err != nil {
		t.Fatal(err)
	}
	admittedAt := saved.Switched.ObservedAt.Add(time.Second)
	admission := ManagedPostgresRollbackServingAdmission{
		Effect:           effect,
		Revision:         39,
		AdmittedAt:       admittedAt,
		OriginalArtifact: artifact,
	}
	grant, err := EncodeManagedPostgresRollbackServingGrant(request, saved, admission)
	if err != nil {
		t.Fatal(err)
	}
	opened, err := OpenManagedPostgresRollbackServingGrant(grant, request, saved)
	if err != nil || opened.Effect != effect || opened.DispatchRevision != 0 || opened.Before != nil ||
		!bytes.Equal(opened.OriginalArtifact, artifact) {
		t.Fatalf("a fresh reservation carried premature policy authority or lost old artifact: %v", err)
	}
	switched := saved.Switched
	before := ManagedPostgresRollbackServingReadback{OriginalContainerID: switched.OriginalContainerID,
		OriginalStartedAt: switched.OriginalStartedAt, OriginalEndpointID: switched.OriginalEndpointID, ServerVersion: "16.13",
		PostmasterStartedAt: switched.OriginalStartedAt.Truncate(
			time.Microsecond,
		), StableAlias: backingendpoint.New(saved.Original.ServiceID),
		Route: switched.Route, ConfigSHA256: switched.ConfigSHA256, Policy: backingchange.RestartPolicy{Name: "no"},
		ObservedAt: admittedAt.Add(time.Second)}
	if err := ValidateManagedPostgresRollbackServingBefore(attempt, saved, admission, before); err != nil {
		t.Fatal(err)
	}
	other := before
	other.Policy.Name = "always"
	if ValidateManagedPostgresRollbackServingBefore(attempt, saved, admission, other) == nil {
		t.Fatal("accepted a different live restart policy before dispatch")
	}
	dispatch, err := EncodeManagedPostgresRollbackServingDispatchRequest(request, admission.Revision, before)
	if err != nil {
		t.Fatal(err)
	}
	ack, err := EncodeManagedPostgresRollbackServingDispatchAck(dispatch, 40, false)
	if err != nil {
		t.Fatal(err)
	}
	revision, replay, err := OpenManagedPostgresRollbackServingDispatchAck(ack, dispatch)
	if err != nil || revision != 40 || replay {
		t.Fatalf("unexpected restart policy dispatch admission: %v", err)
	}
	wrong := proto.CloneOf(dispatch)
	wrong.Before.PostmasterStartedAtUnixNano++
	if _, _, err := OpenManagedPostgresRollbackServingDispatchAck(ack, wrong); err == nil {
		t.Fatal("policy admission matched a different postmaster")
	}
	after := before
	after.Policy, after.ObservedAt = saved.Original.Primary.RestartPolicy, before.ObservedAt.Add(time.Second)
	observed := ManagedPostgresRollbackServingObservation{GrantRevision: admission.Revision, DispatchRevision: revision,
		SwitchRevision: saved.SwitchRevision, SwitchProof: saved.SwitchProof, Readback: after}
	if ValidateManagedPostgresRollbackServingObservation(attempt, saved, admission, before, observed) == nil {
		t.Fatal("a reservation without activation reported a policy receipt")
	}
	admission.DispatchRevision, admission.Replay = revision, true
	if _, err := EncodeManagedPostgresRollbackServingGrant(request, saved, admission); err == nil {
		t.Fatal("a replay lost its immutable dispatch observation")
	}
	admission.Before = &before
	savedGrant, err := EncodeManagedPostgresRollbackServingGrant(request, saved, admission)
	if err != nil {
		t.Fatal(err)
	}
	admitted, err := OpenManagedPostgresRollbackServingGrant(savedGrant, request, saved)
	if err != nil || admitted.Before == nil || *admitted.Before != before || admitted.DispatchRevision != revision ||
		!admitted.Replay {
		t.Fatalf("replayed dispatch lost exact before-stage proof: %v", err)
	}
	if err := ValidateManagedPostgresRollbackServingObservation(attempt, saved, admitted, before, observed); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*ManagedPostgresRollbackServingObservation){
		"disabled policy": func(value *ManagedPostgresRollbackServingObservation) { value.Readback.Policy.Name = "no" },
		"new postmaster": func(value *ManagedPostgresRollbackServingObservation) {
			value.Readback.PostmasterStartedAt = value.Readback.PostmasterStartedAt.Add(time.Millisecond)
		},
		"new endpoint": func(value *ManagedPostgresRollbackServingObservation) {
			value.Readback.OriginalEndpointID = saved.Original.PrimaryEndpointID
		},
		"wrong digest": func(value *ManagedPostgresRollbackServingObservation) {
			value.Readback.ConfigSHA256 = saved.Current.ConfigSHA256
		},
	} {
		t.Run(name, func(t *testing.T) {
			altered := observed
			change(&altered)
			if ValidateManagedPostgresRollbackServingObservation(attempt, saved, admitted, before, altered) == nil {
				t.Fatal("accepted changed serving authority or unapplied policy")
			}
		})
	}
	report, err := EncodeManagedPostgresRollbackServingReport(attempt, observed)
	if err != nil {
		t.Fatal(err)
	}
	claimed, decoded, err := OpenManagedPostgresRollbackServingReport(report, attempt.Executor)
	if err != nil || !claimed.StartedAt.Equal(*attempt.StartedAt) || decoded != observed {
		t.Fatalf("serving report lost exact restored postmaster and policy: %v", err)
	}
	servingProof := workexecution.Input{ID: attempt.Input.ID, SHA256: strings.Repeat("a", 64)}
	servingAck, err := EncodeManagedPostgresRollbackServingAck(report, 42, servingProof)
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := OpenManagedPostgresRollbackServingAck(servingAck, report)
	if err != nil || receipt != (ManagedPostgresRollbackServingReceipt{Revision: 42, Proof: servingProof}) {
		t.Fatalf("serving receipt did not preserve exact proof: %v", err)
	}
	ClearManagedPostgresRollbackServingGrant(savedGrant)
	if savedGrant.OriginalArtifact != nil || !bytes.Equal(admitted.OriginalArtifact, make([]byte, len(artifact))) {
		t.Fatal("did not clear owned original artifact bytes")
	}
	saved.ReadRevision, saved.CheckpointRevision, saved.ServingRevision = 42, 42, 42
	saved.Serving, saved.ServingProof = &observed, servingProof
	delivery, err := EncodeManagedPostgresRollbackAssignment(attempt, saved)
	if err != nil {
		t.Fatal(err)
	}
	_, resumed, err := OpenManagedPostgresRollbackAssignment(delivery, attempt.Executor)
	if err != nil || resumed.Serving == nil || *resumed.Serving != observed || resumed.ServingRevision != 42 ||
		resumed.ServingProof != servingProof || resumed.Progress.Pending != nil {
		t.Fatalf("checkpoint 5 lost immutable proof or gained new effect authority: %v", err)
	}
	saved.ServingProof = saved.SwitchProof
	if _, err := EncodeManagedPostgresRollbackAssignment(attempt, saved); err == nil {
		t.Fatal("a switch proof could masquerade as original serving verification")
	}
}

func managedPostgresRollbackServingFixture(
	t *testing.T,
) (workexecution.Attempt, ManagedPostgresRollbackAssignment, []byte) {
	t.Helper()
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
	start := saved.OriginalVerified.ObservedAt.Add(time.Second)
	saved.Started = &ManagedPostgresRollbackStartedObservation{
		GrantRevision:        31,
		VerificationRevision: 30,
		VerificationProof:    saved.OriginalVerificationProof,
		OriginalContainerID:  saved.Original.Primary.ContainerID,
		OriginalStartedAt:    start,
		OriginalEndpointID:   strings.Repeat("f", 64),
		OriginalStorage:      saved.Original.PrimaryStorage,
		Candidate:            fenced.Candidate,
		Route:                fenced.Route,
		ObservedAt:           start.Add(time.Second),
	}
	saved.StartedRevision, saved.StartedProof = 33, workexecution.Input{
		ID:     attempt.Input.ID,
		SHA256: strings.Repeat("c", 64),
	}
	sealed, err := saved.Authority.Reverse.Seal()
	if err != nil {
		t.Fatal(err)
	}
	digest, route := sealed.AfterDigest(), saved.Authority.Reverse.After.Generation
	saved.Switched = &ManagedPostgresRollbackSwitchObservation{
		GrantRevision:       34,
		DispatchRevision:    35,
		StartedRevision:     33,
		StartedProof:        saved.StartedProof,
		OriginalContainerID: saved.Started.OriginalContainerID,
		OriginalStartedAt:   start,
		OriginalEndpointID:  saved.Started.OriginalEndpointID,
		Route: backingendpoint.ManagedObservation{
			ActiveGeneration:  route,
			RestartGeneration: route,
			SavedGeneration:   route,
		},
		ConfigSHA256: hex.EncodeToString(digest[:]),
		ObservedAt:   saved.Started.ObservedAt.Add(time.Second),
	}
	saved.ReadRevision, saved.CheckpointRevision, saved.SwitchRevision = 37, 37, 37
	saved.SwitchProof = workexecution.Input{ID: attempt.Input.ID, SHA256: strings.Repeat("b", 64)}
	return attempt, saved, artifact
}
