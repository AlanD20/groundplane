package executionplan

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestInterruptedManagedPostgresFenceExchangesOnlyExactShutdownReadback(t *testing.T) {
	t.Parallel()
	next, _, _, _ := interruptedManagedEndpointFixture(t)
	_, preflight, _, _ := postgresRollbackWireFixture(t)
	forward, err := workexecution.EncodeAgentAttempt(next.Forward)
	if err != nil {
		t.Fatal(err)
	}
	original := preflight.Original
	original.StartedAt = next.Forward.StartedAt.Add(-time.Hour)
	original.FinishedAt = *next.Forward.StartedAt
	scope := &agentpb.BackingChangeManagedPostgresFenceInterruptedScope{
		Forward: forward, ForwardStartedAtUnixNano: next.Forward.StartedAt.UnixNano(),
		ReplacementHostId: next.Replacement.HostID, ReplacementAgentId: next.Replacement.AgentID,
		ReplacementGeneration: next.Replacement.Generation, GrantRevision: 10, ShutdownRevision: 12,
		ShutdownAtUnixNano:        original.FinishedAt.UnixNano(),
		ShutdownExpiresAtUnixNano: next.Forward.Deadline.UnixNano(),
	}
	observation := InterruptedManagedPostgresFenceObservation{Original: original, ConfigSHA256: strings.Repeat("a", 64),
		ObservedAt: next.Forward.Deadline.Add(time.Second),
		Route:      backingendpoint.ManagedObservation{ActiveGeneration: 4, SavedGeneration: 4, RestartGeneration: 4}}
	wire, err := EncodeInterruptedManagedPostgresFenceReport(scope, observation)
	if err != nil {
		t.Fatal(err)
	}
	got, seen, err := OpenInterruptedManagedPostgresFenceReport(wire, next.Replacement)
	if err != nil || seen != observation || !workexecution.SameAssignment(next.Forward, got.Forward) ||
		got.ShutdownRevision != scope.ShutdownRevision || !got.ShutdownAt.Equal(original.FinishedAt) {
		t.Fatalf("readback changed on the wire: %+v, %+v, %v", got, seen, err)
	}
	if _, _, err := OpenInterruptedManagedPostgresFenceReport(wire, next.Forward.Executor); err == nil {
		t.Fatal("original Agent could use replacement authority")
	}
	for _, trial := range []struct {
		name   string
		change func(*agentpb.BackingChangeManagedPostgresFenceInterruptedReport)
	}{
		{"late shutdown", func(value *agentpb.BackingChangeManagedPostgresFenceInterruptedReport) {
			value.Original.FinishedAtUnixNano = next.Forward.Deadline.UnixNano()
		}},
		{"unclean exit", func(value *agentpb.BackingChangeManagedPostgresFenceInterruptedReport) { *value.Original.ExitCode = 1 }},
		{"mixed Envoy route", func(value *agentpb.BackingChangeManagedPostgresFenceInterruptedReport) { value.SavedGeneration++ }},
	} {
		t.Run(trial.name, func(t *testing.T) {
			changed := proto.CloneOf(wire)
			trial.change(changed)
			if _, _, err := OpenInterruptedManagedPostgresFenceReport(changed, next.Replacement); err == nil {
				t.Fatal("accepted invalid fenced observation")
			}
		})
	}
	target := backingchange.RuntimeGeneration{Runtime: next.Forward.Input, VolumeID: ids.New(ids.KindVolume)}
	receipt := backingchange.Receipt{Effect: backingchange.Effect{Plan: next.Forward.Input, Sequence: 2,
		Step: backingchange.FenceOriginal, Target: target, After: workexecution.Input{ID: next.Forward.Input.ID, SHA256: strings.Repeat("b", 64)}},
		Observed: target, Proof: workexecution.Input{ID: next.Forward.Input.ID, SHA256: strings.Repeat("c", 64)}}
	ack, err := EncodeInterruptedManagedPostgresFenceAck(wire, receipt, 13, nil)
	if err != nil {
		t.Fatal(err)
	}
	changed := proto.CloneOf(wire)
	changed.ObservedAtUnixNano++
	if _, _, err := OpenInterruptedManagedPostgresFenceAck(ack, changed, next.Replacement); err == nil {
		t.Fatal("acknowledged a different readback")
	}
}

func TestInterruptedManagedPostgresFencePreservesReplacementWindowAtOriginalRecovery(t *testing.T) {
	t.Parallel()
	next, _, _, _ := interruptedManagedEndpointFixture(t)
	_, preflight, _, _ := postgresRollbackWireFixture(t)
	shutdownAt := next.Forward.Deadline.Add(time.Second)
	expiresAt := shutdownAt.Add(ManagedPostgresFenceShutdownWindow)
	original := preflight.Original
	original.StartedAt = next.Forward.StartedAt.Add(-time.Hour)
	original.FinishedAt = shutdownAt.Add(time.Second)
	scope := ManagedPostgresOriginalScope{Forward: next.Forward, Replacement: next.Replacement,
		CandidateGrantRevision: 7, VerifiedRevision: 9, FenceRevision: 13, PhaseRevision: 13,
		Fence: original, FenceShutdownAt: shutdownAt, FenceExpiresAt: expiresAt}
	wire, err := encodeManagedPostgresOriginalScope(scope)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := openManagedPostgresOriginalScope(wire, next.Replacement); err != nil ||
		!got.FenceShutdownAt.Equal(shutdownAt) || !got.FenceExpiresAt.Equal(expiresAt) {
		t.Fatalf("replacement fence authority did not round-trip: %+v, %v", got, err)
	}
	wire.FenceExpiresAtUnixNano = 0
	if _, err := openManagedPostgresOriginalScope(wire, next.Replacement); err == nil {
		t.Fatal("late fence was accepted without its original admission window")
	}
}
