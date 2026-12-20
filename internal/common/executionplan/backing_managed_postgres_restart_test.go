package executionplan

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"google.golang.org/protobuf/proto"
)

func TestManagedPostgresRestartBindsActorCandidateGrantAndReport(t *testing.T) {
	scope, bound := managedPostgresRestartCodecFixture(t)
	wire, err := encodeManagedPostgresRestartScope(scope)
	if err != nil {
		t.Fatal(err)
	}
	if !scope.matchesAssignment(bound) {
		t.Fatal("the complete cutover did not match the policy scope")
	}
	short := bound
	short.Cutover.Receipts = short.Cutover.Receipts[:5]
	if scope.matchesAssignment(short) {
		t.Fatal("a pending serving proof authorized the restart change")
	}
	foreign := scope.Actor
	foreign.HostID = ids.New(ids.KindHost)
	if _, _, err := OpenManagedPostgresRestartActionRequest(nil, foreign); err == nil {
		t.Fatal("accepted a missing action")
	}
	lookup, err := EncodeManagedPostgresRestartActionRequest(wire, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := OpenManagedPostgresRestartActionRequest(lookup, foreign); err == nil {
		t.Fatal("a different host could reopen the scope")
	}
	original, err := EncodeManagedPostgresRestartRequest(scope.Forward, scope.Forward.Executor)
	if err != nil {
		t.Fatal(err)
	}
	if forward, err := OpenManagedPostgresRestartRequest(original, scope.Forward.Executor); err != nil ||
		!workexecution.SameAssignment(forward, scope.Forward) {
		t.Fatalf("the registered original process could not request its policy delivery: %v", err)
	}
	absent, err := EncodeManagedPostgresRestartGrant(lookup, ManagedPostgresRestartGrant{Absent: true})
	if err != nil {
		t.Fatal(err)
	}
	if received, err := OpenManagedPostgresRestartGrant(absent, lookup); err != nil || !received.Absent {
		t.Fatalf("lookup did not preserve absence: %v", err)
	}
	basis := scope.Basis
	before := ManagedPostgresRestartObservation{Serving: basis.Serving, EndpointEpoch: basis.EndpointEpoch,
		ConfigSHA256: basis.ConfigSHA256, Policy: backingchange.RestartPolicy{Name: "no"}}
	action, err := EncodeManagedPostgresRestartActionRequest(wire, &before)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := OpenManagedPostgresRestartGrant(absent, action); err == nil {
		t.Fatal("accepted a lookup grant as response to a mutation admission")
	}
	admittedAt := basis.Serving.ObservedAt.Add(time.Second)
	grant := ManagedPostgresRestartGrant{
		Revision:   basis.ServingRevision + 1,
		AdmittedAt: admittedAt,
		ExpiresAt:  admittedAt.Add(time.Minute),
	}
	grantWire, err := EncodeManagedPostgresRestartGrant(action, grant)
	if err != nil {
		t.Fatal(err)
	}
	if received, err := OpenManagedPostgresRestartGrant(grantWire, action); err != nil || received != grant {
		t.Fatalf("exact committed grant changed in transport: %v, %v", received, err)
	}
	overlong := proto.CloneOf(grantWire)
	overlong.ExpiresAtUnixNano = admittedAt.Add(2*time.Minute + time.Nanosecond).UnixNano()
	if _, err := OpenManagedPostgresRestartGrant(overlong, action); err == nil {
		t.Fatal("accepted a lease longer than the authenticated dispatch window")
	}
	observed := before
	observed.Serving.ObservedAt = grant.AdmittedAt.Add(time.Second)
	observed.Policy = basis.Policy
	report := ManagedPostgresRestartReport{Basis: basis, ActionRevision: grant.Revision, Observed: observed}
	reportWire, err := EncodeManagedPostgresRestartReport(wire, report)
	if err != nil {
		t.Fatal(err)
	}
	if opened, got, err := OpenManagedPostgresRestartReport(reportWire, scope.Actor); err != nil || got != report ||
		!workexecution.SameAssignment(opened.Forward, scope.Forward) {
		t.Fatalf("exact policy report changed in transport: %v", err)
	}
	ack, err := EncodeManagedPostgresRestartAck(reportWire, report.ActionRevision+1)
	if err != nil {
		t.Fatal(err)
	}
	other := proto.CloneOf(reportWire)
	other.Observed.Candidate.Prepared.DataInode++
	if _, _, err := OpenManagedPostgresRestartReport(other, scope.Actor); err == nil {
		t.Fatal("accepted a substituted candidate volume")
	}
	if _, err := OpenManagedPostgresRestartAck(ack, other); err == nil {
		t.Fatal("accepted an acknowledgement echo for a different report")
	}
}

func TestManagedPostgresRestartCommittedReceiptMustBeDistinctAndLater(t *testing.T) {
	scope, _ := managedPostgresRestartCodecFixture(t)
	scope.ReceiptRevision = scope.Basis.ServingRevision + 2
	scope.ReceiptProof = workexecution.Input{ID: scope.Forward.Input.ID, SHA256: strings.Repeat("6", 64)}
	if !scope.valid(scope.Actor) {
		t.Fatal("rejected a valid committed receipt summary")
	}
	scope.ReceiptRevision = scope.Basis.ServingRevision
	if scope.valid(scope.Actor) {
		t.Fatal("an earlier serving revision could masquerade as the committed policy receipt")
	}
	scope.ReceiptRevision = scope.Basis.ServingRevision + 2
	scope.ReceiptProof = scope.Basis.ServingProof
	if scope.valid(scope.Actor) {
		t.Fatal("the serving proof could masquerade as the committed policy receipt")
	}
}

func managedPostgresRestartCodecFixture(t *testing.T) (ManagedPostgresRestartScope, BoundBackingChange) {
	t.Helper()
	prior, _, bound, switched := interruptedManagedEndpointFixture(t)
	switchProof := workexecution.Input{ID: prior.Forward.Input.ID, SHA256: strings.Repeat("4", 64)}
	servingProof := workexecution.Input{ID: prior.Forward.Input.ID, SHA256: strings.Repeat("5", 64)}
	serving := PostgresServingObservation{Candidate: prior.Candidate,
		ServerVersion: "16.11", PostmasterStartedAt: prior.Candidate.StartedAt,
		ObservedAt: switched.ObservedAt.Add(time.Second)}
	basis := ManagedPostgresRestartBasis{ServingRevision: switched.DispatchRevision + 2, ServingProof: servingProof,
		SwitchProof: switchProof, EndpointInput: switched.Authority, Serving: serving,
		EndpointEpoch: switched.Observation.ActiveGeneration, ConfigSHA256: switched.ConfigSHA256,
		Policy: backingchange.RestartPolicy{Name: "unless-stopped"}}
	bound.Cutover.Receipts = append(
		bound.Cutover.Receipts,
		backingchange.Receipt{
			Effect:                *bound.Cutover.Pending,
			Observed:              switched.Candidate,
			Proof:                 switchProof,
			ObservedEndpointEpoch: basis.EndpointEpoch,
		},
		backingchange.Receipt{
			Effect:                backingchange.Effect{Step: backingchange.VerifyServing, After: switchProof},
			Observed:              switched.Candidate,
			Proof:                 servingProof,
			ObservedEndpointEpoch: basis.EndpointEpoch,
		},
	)
	bound.Cutover.Pending, bound.PendingGrantRevision = nil, 0
	bound.VerifiedPostgresCandidate = &prior.Candidate.Prepared
	scope := ManagedPostgresRestartScope{Forward: prior.Forward, Actor: prior.Replacement, Switch: switched,
		SwitchRevision: switched.DispatchRevision + 1, Basis: basis}
	return scope, bound
}
