package executionplan

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"google.golang.org/protobuf/proto"
)

func TestManagedPostgresRollbackServingRecoveryReopensOnlyConsumedPolicy(t *testing.T) {
	t.Parallel()
	attempt, saved, artifact := managedPostgresRollbackServingFixture(t)
	switched := saved.Switched
	effect, err := ManagedPostgresRollbackServingEffect(saved)
	if err != nil {
		t.Fatal(err)
	}
	policyBefore := ManagedPostgresRollbackServingReadback{
		OriginalContainerID: switched.OriginalContainerID, OriginalStartedAt: switched.OriginalStartedAt,
		OriginalEndpointID: switched.OriginalEndpointID, ServerVersion: "16.13", PostmasterStartedAt: switched.OriginalStartedAt,
		StableAlias: backingendpoint.New(
			saved.Original.ServiceID,
		), Route: switched.Route, ConfigSHA256: switched.ConfigSHA256,
		Policy: backingchange.RestartPolicy{Name: "no"}, ObservedAt: switched.ObservedAt.Add(2 * time.Second),
	}
	admission := ManagedPostgresRollbackServingAdmission{Effect: effect, Revision: 39, DispatchRevision: 40,
		Before: &policyBefore, AdmittedAt: switched.ObservedAt.Add(time.Second), Replay: true, OriginalArtifact: artifact}
	replacement := attempt.Executor
	replacement.AgentID, replacement.Generation = ids.New(ids.KindAgent), replacement.Generation+1
	issued := attempt.Deadline.Add(time.Second)
	recovery := ManagedPostgresRollbackServingRecovery{
		Actor:      replacement,
		Revision:   41,
		AdmittedAt: issued,
		ExpiresAt:  issued.Add(time.Minute),
	}
	wire, err := EncodeManagedPostgresRollbackServingRecoveryDelivery(attempt, saved, admission, recovery)
	if err != nil {
		t.Fatal(err)
	}
	old, opened, grant, lease, err := OpenManagedPostgresRollbackServingRecoveryDelivery(wire, replacement)
	if err != nil || !workexecution.SameAssignment(old, attempt) || !old.StartedAt.Equal(*attempt.StartedAt) ||
		!old.Deadline.Equal(attempt.Deadline) || opened.SwitchProof != saved.SwitchProof || grant.Effect != effect ||
		!grant.Replay || grant.Before == nil || *grant.Before != policyBefore || !bytes.Equal(grant.OriginalArtifact, artifact) || lease != recovery {
		t.Fatalf("recovery lost immutable old attempt, dispatch, or checked process: %v", err)
	}
	if _, _, _, _, err := OpenManagedPostgresRollbackServingRecoveryDelivery(wire, attempt.Executor); err == nil {
		t.Fatal("original Agent reopened replacement authority")
	}
	foreign := replacement
	foreign.HostID = ids.New(ids.KindHost)
	changed := proto.CloneOf(wire)
	changed.Scope.ActorHostId = foreign.HostID
	if _, _, _, _, err := OpenManagedPostgresRollbackServingRecoveryDelivery(changed, foreign); err == nil {
		t.Fatal("unrelated Host reopened original runtime readback")
	}
	changed = proto.CloneOf(wire)
	changed.Grant.Replay = false
	changed.Grant.Before = nil
	changed.Grant.DispatchRevision = 0
	if _, _, _, _, err := OpenManagedPostgresRollbackServingRecoveryDelivery(changed, replacement); err == nil {
		t.Fatal("recovery reopened unconsumed restart-policy authority")
	}
	altered := proto.CloneOf(wire)
	altered.Scope.DispatchRevision++
	if _, _, _, _, err := OpenManagedPostgresRollbackServingRecoveryDelivery(altered, replacement); err == nil {
		t.Fatal("a substituted dispatch reopened the retained policy evidence")
	}
	readback := policyBefore
	readback.Policy, readback.ObservedAt = saved.Original.Primary.RestartPolicy, issued.Add(time.Second)
	observed := ManagedPostgresRollbackServingObservation{
		Recovery:         recovery,
		GrantRevision:    grant.Revision,
		DispatchRevision: grant.DispatchRevision,
		SwitchRevision:   saved.SwitchRevision,
		SwitchProof:      saved.SwitchProof,
		Readback:         readback,
	}
	if err := ValidateManagedPostgresRollbackServingRecoveryObservation(old, opened, grant, observed); err != nil {
		t.Fatal(err)
	}
	if _, err := EncodeManagedPostgresRollbackServingReport(old, observed); err == nil {
		t.Fatal("normal report accepted replacement authority")
	}
	if ValidateManagedPostgresRollbackServingObservation(old, opened, grant, policyBefore, observed) == nil {
		t.Fatal("normal serving validation accepted replacement authority")
	}
	for _, invalid := range []ManagedPostgresRollbackServingReadback{
		policyBefore,
		func() ManagedPostgresRollbackServingReadback {
			value := readback
			value.ObservedAt = recovery.ExpiresAt
			return value
		}(),
		func() ManagedPostgresRollbackServingReadback {
			value := readback
			value.PostmasterStartedAt = value.PostmasterStartedAt.Add(time.Millisecond)
			return value
		}(),
	} {
		bad := observed
		bad.Readback = invalid
		if err := ValidateManagedPostgresRollbackServingRecoveryObservation(old, opened, grant, bad); err == nil {
			t.Fatal("recovery credited a different process, disabled policy, or expired readback")
		}
	}
	if !ValidManagedPostgresRollbackServingRecordTime(old, observed, recovery.ExpiresAt) ||
		ValidManagedPostgresRollbackServingRecordTime(old, observed, recovery.ExpiresAt.Add(time.Nanosecond)) {
		t.Fatal("terminal receipt did not enforce the separately bounded recovery window")
	}
	normal := observed
	normal.Recovery = ManagedPostgresRollbackServingRecovery{}
	if ValidManagedPostgresRollbackServingRecordTime(old, normal, readback.ObservedAt) {
		t.Fatal("expired original deadline accepted an ordinary serving proof")
	}
	report, err := EncodeManagedPostgresRollbackServingRecoveryReport(old, observed)
	if err != nil {
		t.Fatal(err)
	}
	_, roundTrip, err := OpenManagedPostgresRollbackServingRecoveryReport(report, replacement)
	if err != nil || roundTrip != observed {
		t.Fatalf("recovery readback did not round-trip: %v", err)
	}
	proof := workexecution.Input{ID: attempt.Input.ID, SHA256: strings.Repeat("a", 64)}
	ack, err := EncodeManagedPostgresRollbackServingRecoveryAck(report, 43, proof)
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := OpenManagedPostgresRollbackServingRecoveryAck(ack, report)
	if err != nil || receipt.Revision != 43 || receipt.Proof != proof {
		t.Fatalf("recovery did not acknowledge original checkpoint 5: %v", err)
	}
	wrong := proto.CloneOf(report)
	wrong.Scope.RecoveryRevision++
	if _, err := OpenManagedPostgresRollbackServingRecoveryAck(ack, wrong); err == nil {
		t.Fatal("receipt acknowledged a different replacement lease")
	}
	saved.ReadRevision, saved.CheckpointRevision, saved.ServingRevision = receipt.Revision, receipt.Revision, receipt.Revision
	saved.Serving, saved.ServingProof = &observed, proof
	if _, err := EncodeManagedPostgresRollbackAssignment(old, saved); err != nil {
		t.Fatal(err)
	}
	ClearManagedPostgresRollbackServingRecoveryDelivery(wire)
	if !bytes.Equal(grant.OriginalArtifact, make([]byte, len(artifact))) {
		t.Fatal("recovery left borrowed sealed artifact bytes uncleared")
	}
}
