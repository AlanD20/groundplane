package executionplan

import (
	"encoding/hex"
	"net/netip"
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

// BACK-16 covers preserving exact runtime ownership. A replacement must report
// only the already-dispatched successor, including after the forward deadline.
func TestInterruptedManagedEndpointReopensOnlyExactConvergedReadback(t *testing.T) {
	scope, wire, bound, report := interruptedManagedEndpointFixture(t)
	if err := ValidateInterruptedManagedEndpointReport(scope, bound, report); err != nil {
		t.Fatal(err)
	}
	sent, err := EncodeInterruptedManagedEndpointReport(wire, report)
	if err != nil {
		t.Fatal(err)
	}
	opened, observed, err := OpenInterruptedManagedEndpointReport(sent, scope.Replacement)
	if err != nil || observed != report || !workexecution.SameAssignment(opened.Forward, scope.Forward) ||
		!opened.Forward.StartedAt.Equal(*scope.Forward.StartedAt) || opened.Candidate != scope.Candidate {
		t.Fatalf("late readback changed the original attempt or accepted report: %v", err)
	}
	receipt := backingchange.Receipt{Effect: *bound.Cutover.Pending, Observed: report.Candidate,
		ObservedEndpointEpoch: report.Observation.ActiveGeneration,
		Proof:                 workexecution.Input{ID: scope.Forward.Input.ID, SHA256: strings.Repeat("d", 64)}}
	ack, err := EncodeInterruptedManagedEndpointAck(sent, receipt, scope.DispatchRevision+1)
	if err != nil {
		t.Fatal(err)
	}
	if committed, revision, err := OpenInterruptedManagedEndpointAck(ack, sent, scope.Replacement); err != nil ||
		committed != receipt || revision != scope.DispatchRevision+1 {
		t.Fatalf("ACK changed the committed SwitchEndpoint receipt: %v", err)
	}
	foreign := scope.Replacement
	foreign.Generation++
	if _, _, err := OpenInterruptedManagedEndpointReport(sent, foreign); err == nil {
		t.Fatal("readback accepted the wrong authenticated Agent generation")
	}
	for _, mutate := range []func(*agentpb.BackingChangeManagedEndpointInterruptedReport){
		func(value *agentpb.BackingChangeManagedEndpointInterruptedReport) {
			value.Scope.DispatchRevision = value.Scope.GrantRevision
		},
		func(value *agentpb.BackingChangeManagedEndpointInterruptedReport) {
			value.Scope.ReplacementHostId = ids.New(ids.KindHost)
		},
		func(value *agentpb.BackingChangeManagedEndpointInterruptedReport) {
			value.Report = append(value.Report, ' ')
		},
		func(value *agentpb.BackingChangeManagedEndpointInterruptedReport) {
			value.Scope.ProtoReflect().SetUnknown([]byte{0xa0, 0x01, 0x01})
		},
	} {
		changed := proto.CloneOf(sent)
		mutate(changed)
		if _, _, err := OpenInterruptedManagedEndpointReport(changed, scope.Replacement); err == nil {
			t.Fatal("readback accepted a replaced dispatch, foreign host, or malformed encoding")
		}
	}
	ack.ReceiptRevision = scope.DispatchRevision
	if _, _, err := OpenInterruptedManagedEndpointAck(ack, sent, scope.Replacement); err == nil {
		t.Fatal("ACK treated the dispatch revision as a committed receipt")
	}
	ack.ReceiptRevision++
	ack.Accepted.Scope.AdmittedAtUnixNano++
	if _, _, err := OpenInterruptedManagedEndpointAck(ack, sent, scope.Replacement); err == nil {
		t.Fatal("ACK accepted a different readback scope")
	}
}

func TestInterruptedManagedEndpointContinuationUsesExactDispatchAndExpiry(t *testing.T) {
	scope, wire, bound, report := interruptedManagedEndpointFixture(t)
	id := scope.Replacement
	expires := report.ObservedAt.Add(time.Second)
	late := proto.CloneOf(wire)
	late.AdmittedAtUnixNano = scope.Forward.Deadline.Add(time.Second).UnixNano()
	if _, err := EncodeInterruptedManagedEndpointReport(late, report); err == nil {
		t.Fatal("readback-only scope accepted a late dispatch")
	}
	late.ContinuationRevision, late.ContinuationExpiresAtUnixNano = scope.DispatchRevision, expires.UnixNano()
	sent, err := EncodeInterruptedManagedEndpointReport(late, report)
	if err != nil {
		t.Fatal(err)
	}
	opened, observed, err := OpenInterruptedManagedEndpointReport(sent, id)
	if err != nil || opened.ContinuationRevision != scope.DispatchRevision ||
		!opened.ContinuationExpiresAt.Equal(expires) ||
		ValidateInterruptedManagedEndpointReport(opened, bound, observed) != nil {
		t.Fatalf("late first dispatch could not report using its atomically committed continuation: %v", err)
	}
	for name, mutate := range map[string]func(*agentpb.BackingChangeManagedEndpointInterruptedScope){
		"continuation older than dispatch": func(changed *agentpb.BackingChangeManagedEndpointInterruptedScope) {
			changed.ContinuationRevision--
		},
		"missing expiry": func(changed *agentpb.BackingChangeManagedEndpointInterruptedScope) {
			changed.ContinuationExpiresAtUnixNano = 0
		},
		"missing revision": func(changed *agentpb.BackingChangeManagedEndpointInterruptedScope) { changed.ContinuationRevision = 0 },
		"expired at admission": func(changed *agentpb.BackingChangeManagedEndpointInterruptedScope) {
			changed.ContinuationExpiresAtUnixNano = changed.AdmittedAtUnixNano
		},
		"candidate started after forward deadline": func(changed *agentpb.BackingChangeManagedEndpointInterruptedScope) {
			changed.Candidate.StartedAtUnixNano = scope.Forward.Deadline.Add(time.Millisecond).UnixNano()
		},
	} {
		t.Run(name, func(t *testing.T) {
			changed := proto.CloneOf(sent)
			mutate(changed.Scope)
			if _, _, err := OpenInterruptedManagedEndpointReport(changed, id); err == nil {
				t.Fatal("readback accepted an inconsistent continuation")
			}
		})
	}
	readback := proto.CloneOf(late)
	readback.ContinuationRevision++
	readback.ReplacementGeneration++
	replayed, err := EncodeInterruptedManagedEndpointReport(readback, report)
	if err != nil {
		t.Fatalf("later replacement could not reopen the exact existing late dispatch: %v", err)
	}
	receipt := backingchange.Receipt{Effect: *bound.Cutover.Pending, Observed: report.Candidate,
		ObservedEndpointEpoch: report.Observation.ActiveGeneration,
		Proof:                 workexecution.Input{ID: scope.Forward.Input.ID, SHA256: strings.Repeat("d", 64)}}
	if _, err := EncodeInterruptedManagedEndpointAck(replayed, receipt, readback.ContinuationRevision); err == nil {
		t.Fatal("ACK treated continuation authority as the committed outcome")
	}
	if _, err := EncodeInterruptedManagedEndpointAck(replayed, receipt, readback.ContinuationRevision+1); err != nil {
		t.Fatal(err)
	}
	report.ObservedAt = expires
	if _, err := EncodeInterruptedManagedEndpointReport(late, report); err == nil {
		t.Fatal("readback at continuation expiry was accepted")
	}
}

func TestInterruptedManagedEndpointRejectsUnreviewedSuccessor(t *testing.T) {
	scope, wire, bound, report := interruptedManagedEndpointFixture(t)
	for name, mutate := range map[string]func(*backingchange.ManagedEndpointSwitchReport){
		"wrong reviewed digest": func(value *backingchange.ManagedEndpointSwitchReport) { value.ConfigSHA256 = strings.Repeat("d", 64) },
		"other proxy": func(value *backingchange.ManagedEndpointSwitchReport) {
			value.Proxy.ContainerID = strings.Repeat("f", 64)
		},
		"live and restart differ": func(value *backingchange.ManagedEndpointSwitchReport) { value.Observation.RestartGeneration-- },
		"all routes still before switch": func(value *backingchange.ManagedEndpointSwitchReport) {
			value.Observation = backingendpoint.ManagedObservation{ActiveGeneration: 5, RestartGeneration: 5, SavedGeneration: 5}
		},
		"observation predates dispatch": func(value *backingchange.ManagedEndpointSwitchReport) {
			value.ObservedAt = scope.AdmittedAt.Add(-time.Nanosecond)
		},
	} {
		t.Run(name, func(t *testing.T) {
			changed := report
			mutate(&changed)
			if err := ValidateInterruptedManagedEndpointReport(scope, bound, changed); err == nil {
				t.Fatal("mismatched physical readback was credited as the reviewed successor")
			}
		})
	}
	report.Observation.RestartGeneration--
	if _, err := EncodeInterruptedManagedEndpointReport(wire, report); err == nil {
		t.Fatal("report encoded incomplete Envoy recovery")
	}
	if _, err := OpenInterruptedManagedEndpointAssignment(scope, scope.Replacement, &agentpb.BackingChangeAssignment{}); err == nil {
		t.Fatal("readback accepted an unsealed assignment")
	}
}

func interruptedManagedEndpointFixture(
	t *testing.T,
) (InterruptedManagedEndpointScope, *agentpb.BackingChangeManagedEndpointInterruptedScope,
	BoundBackingChange, backingchange.ManagedEndpointSwitchReport,
) {
	t.Helper()
	forward, preflight, _, _ := postgresRollbackWireFixture(t)
	candidate := preflight.Serving
	candidate.StartedAt = forward.StartedAt.Add(time.Second)
	replacement := forward.Executor
	replacement.Generation++
	scope := InterruptedManagedEndpointScope{
		Forward:          forward,
		Replacement:      replacement,
		GrantRevision:    20,
		DispatchRevision: 21,
		AdmittedAt:       candidate.StartedAt.Add(time.Second),
		Candidate:        candidate,
	}
	forwardWire, err := workexecution.EncodeAgentAttempt(forward)
	if err != nil {
		t.Fatal(err)
	}
	wire := &agentpb.BackingChangeManagedEndpointInterruptedScope{
		Forward:                  forwardWire,
		ForwardStartedAtUnixNano: forward.StartedAt.UnixNano(),
		ReplacementHostId:        replacement.HostID,
		ReplacementAgentId:       replacement.AgentID,
		ReplacementGeneration:    replacement.Generation,
		GrantRevision:            scope.GrantRevision,
		DispatchRevision:         scope.DispatchRevision,
		AdmittedAtUnixNano:       scope.AdmittedAt.UnixNano(),
		Candidate:                EncodeStartedBackingPostgresCandidate(candidate),
	}
	service := ids.New(ids.KindService)
	authority := backingchange.ManagedEndpointAuthority{Proxy: backingchange.ManagedEndpointProxy{
		ContainerID: strings.Repeat(
			"e",
			64,
		), ImageID: "sha256:" + strings.Repeat("b", 64), StartedAt: forward.StartedAt.Add(-time.Minute),
		ServiceID: ids.New(
			ids.KindService,
		), ComposeName: "proxy", AppliedPlanID: ids.New(ids.KindPlan), RenderGeneration: 1},
		Original: backingchange.RuntimeGeneration{
			Runtime:  workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("b", 64)},
			VolumeID: ids.New(ids.KindVolume),
		},
		UpstreamNetwork: backingchange.ManagedEndpointNetwork{
			ID:       strings.TrimPrefix(candidate.Network, "gp_net_"),
			DockerID: candidate.NetworkID,
		},
		Transition: backingendpoint.ManagedTransition{ServiceID: service, Port: 5432,
			Before: backingendpoint.ManagedRoute{
				ReleaseID:  ids.New(ids.KindDeployment),
				Generation: 5,
				Upstream:   netip.MustParseAddr("10.0.4.4"),
			},
			After: backingendpoint.ManagedRoute{
				ReleaseID:  ids.New(ids.KindDeployment),
				Generation: 6,
				Upstream:   netip.MustParseAddr(candidate.Address),
			}},
	}
	sealed, err := authority.Transition.Seal()
	if err != nil {
		t.Fatal(err)
	}
	digest := sealed.AfterDigest()
	generation, err := candidate.Prepared.Generation()
	if err != nil {
		t.Fatal(err)
	}
	input := workexecution.Input{ID: forward.Input.ID, SHA256: strings.Repeat("c", 64)}
	pending := &backingchange.Effect{Plan: forward.Input, Sequence: 5, Step: backingchange.SwitchEndpoint,
		Target: generation, EndpointEpoch: 6, After: workexecution.Input{ID: forward.Input.ID, SHA256: strings.Repeat("e", 64)}}
	bound := BoundBackingChange{Attempt: forward, Plan: backingchange.Plan{Mode: backingchange.Managed},
		Cutover: backingchange.Cutover{
			Receipts: make([]backingchange.Receipt, 4),
			Pending:  pending,
		}, PendingGrantRevision: scope.GrantRevision,
		ManagedEndpoint: &authority, ManagedEndpointInput: input, ManagedPredecessor: &backingchange.ManagedPostgresTopology{},
		StartedPostgresCandidate: &candidate, StartedPostgresDispatchRevision: scope.GrantRevision - 1}
	report := backingchange.ManagedEndpointSwitchReport{
		GrantRevision:    scope.GrantRevision,
		DispatchRevision: scope.DispatchRevision,
		Authority:        input,
		Original:         authority.Original,
		Candidate:        generation,
		Proxy:            authority.Proxy,
		ConfigSHA256:     hex.EncodeToString(digest[:]),
		Observation: backingendpoint.ManagedObservation{
			ActiveGeneration:  6,
			RestartGeneration: 6,
			SavedGeneration:   6,
		},
		ObservedAt: forward.Deadline.Add(time.Minute),
	}
	return scope, wire, bound, report
}
