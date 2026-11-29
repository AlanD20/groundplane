package ingressexecution

import (
	"net/netip"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

func TestPrivateOriginAssignmentRetainsCapturedAuthority(t *testing.T) {
	for _, existing := range []bool{false, true} {
		plan := privateOriginTransportPlan(t, existing)
		attempt := privateOriginTransportAttempt(t, plan)
		message, err := EncodePrivateOriginAssignment(attempt, plan)
		if err != nil {
			t.Fatal(err)
		}
		wire := &agentpb.ControllerMessage{
			Payload: &agentpb.ControllerMessage_PrivateOriginAssignment{PrivateOriginAssignment: message},
		}
		encoded, err := proto.Marshal(wire)
		if err != nil {
			t.Fatal(err)
		}
		var incoming agentpb.ControllerMessage
		if err := proto.Unmarshal(encoded, &incoming); err != nil {
			t.Fatal(err)
		}
		observedAttempt, observedPlan, err := DecodePrivateOriginAssignment(
			incoming.GetPrivateOriginAssignment(),
			attempt.Executor,
		)
		if err != nil || observedAttempt != attempt || !reflect.DeepEqual(plan, observedPlan) {
			t.Fatalf(
				"origin assignment did not roundtrip exact predecessor, endpoint and route evidence, error = %v",
				err,
			)
		}
	}
}

func TestPrivateOriginAssignmentRejectsTampering(t *testing.T) {
	plan := privateOriginTransportPlan(t, true)
	attempt := privateOriginTransportAttempt(t, plan)
	for _, check := range []struct {
		name string
		edit func(*agentpb.PrivateOriginAssignment)
	}{
		{"alternate valid workload", func(message *agentpb.PrivateOriginAssignment) {
			message.Added.Workload = "10.80.11.23:80"
			message.Manifest.Routes[1].Workload = message.Added.Workload
		}},
		{"alternate valid predecessor identity", func(message *agentpb.PrivateOriginAssignment) {
			message.PreviousRuntimeId = strings.Repeat("a", 64)
		}},
		{"short fingerprint", func(message *agentpb.PrivateOriginAssignment) { message.OriginSpki = []byte{1} }},
		{"noncanonical address", func(message *agentpb.PrivateOriginAssignment) {
			message.OriginAddress = "192.168.0.11:029081"
		}},
		{"missing predecessor observation", func(message *agentpb.PrivateOriginAssignment) { message.Previous = nil }},
		{"oversize assignment", func(message *agentpb.PrivateOriginAssignment) {
			message.Added.Path = strings.Repeat("x", MaximumPrivateOriginBytes+4097)
		}},
		{"unknown nested route", func(message *agentpb.PrivateOriginAssignment) {
			unknown := protowire.AppendVarint(protowire.AppendTag(nil, 101, protowire.VarintType), 1)
			message.Manifest.Routes[0].ProtoReflect().SetUnknown(unknown)
		}},
	} {
		t.Run(check.name, func(t *testing.T) {
			message, err := EncodePrivateOriginAssignment(attempt, plan)
			if err != nil {
				t.Fatal(err)
			}
			check.edit(message)
			if _, _, err := DecodePrivateOriginAssignment(message, attempt.Executor); err == nil {
				t.Fatal("decoded modified origin authority")
			}
		})
	}
	message, err := EncodePrivateOriginAssignment(attempt, plan)
	if err != nil {
		t.Fatal(err)
	}
	stale := attempt.Executor
	stale.Generation++
	if _, _, err := DecodePrivateOriginAssignment(message, stale); err == nil {
		t.Fatal("delivered origin assignment to a different Agent generation")
	}
}

func TestPrivateOriginResultBindsExactObservation(t *testing.T) {
	plan := privateOriginTransportPlan(t, false)
	attempt := privateOriginTransportAttempt(t, plan)
	observed, err := plan.Manifest.Observation()
	if err != nil {
		t.Fatal(err)
	}
	for _, report := range []PrivateOriginReport{
		{Result: Applied, Observation: &observed, RuntimeID: strings.Repeat("d", 64)},
		{Result: Restored, Observation: &PrivateEdgeObservation{}},
		{Result: Uncertain},
	} {
		request, err := EncodePrivateOriginReport(attempt, report)
		if err != nil {
			t.Fatal(err)
		}
		wire := &agentpb.AgentMessage{
			Payload: &agentpb.AgentMessage_PrivateOriginResultRequest{PrivateOriginResultRequest: request},
		}
		encoded, err := proto.Marshal(wire)
		if err != nil {
			t.Fatal(err)
		}
		var incoming agentpb.AgentMessage
		if err := proto.Unmarshal(encoded, &incoming); err != nil {
			t.Fatal(err)
		}
		observedAttempt, decoded, err := DecodePrivateOriginReport(
			incoming.GetPrivateOriginResultRequest(),
			attempt.Executor,
		)
		if err != nil || observedAttempt != attempt || !reflect.DeepEqual(report, decoded) {
			t.Fatalf("origin settlement lost report evidence, error = %v", err)
		}
		ref, err := PrivateOriginResultReference(attempt, report)
		if err != nil {
			t.Fatal(err)
		}
		terminal := attempt
		finished := terminal.AssignedAt.Add(time.Second)
		terminal.FinishedAt, terminal.Result, terminal.Outcome = &finished, &ref, workexecution.Succeeded
		ack, err := EncodePrivateOriginAcknowledgement(terminal)
		if err != nil || ack.Evidence.GetInputId() != ref.ID || !ack.FinishedAt.AsTime().Equal(finished) {
			t.Fatalf("acknowledgement did not carry the sealed terminal receipt, error = %v", err)
		}
		request.RuntimeId = "not-a-container-identity"
		if _, _, err := DecodePrivateOriginReport(request, attempt.Executor); err == nil {
			t.Fatal("accepted malformed origin result evidence")
		}
	}
	first := PrivateOriginReport{Result: Applied, Observation: &observed, RuntimeID: strings.Repeat("d", 64)}
	second := first
	second.RuntimeID = strings.Repeat("e", 64)
	firstRef, firstErr := PrivateOriginResultReference(attempt, first)
	secondRef, secondErr := PrivateOriginResultReference(attempt, second)
	if firstErr != nil || secondErr != nil || firstRef.ID != secondRef.ID || firstRef.SHA256 == secondRef.SHA256 {
		t.Fatal("terminal proof did not bind changed runtime evidence")
	}
}

func privateOriginTransportPlan(t *testing.T, existing bool) PrivateOriginPlan {
	t.Helper()
	route := PrivateOriginRoute{
		Token: [32]byte{1}, Revision: 2, Host: "app.gp.test", Path: "/app/*", ReleaseID: ids.New(ids.KindDeployment),
		ProxyDigest: strings.Repeat("c", 64), Workload: netip.MustParseAddrPort("10.80.12.3:80"), Serving: true,
	}
	plan := PrivateOriginPlan{
		HostID: ids.New(ids.KindHost), TaskID: ids.New(ids.KindTask), EnvironmentID: ids.New(ids.KindEnvironment),
		ServiceID: ids.New(ids.KindService), ReleaseID: route.ReleaseID,
		OriginAddress: netip.MustParseAddrPort("192.168.0.11:29081"), OriginName: "origin.gp.test",
		OriginSPKI: [32]byte{2}, Added: route,
		Manifest: PrivateOriginManifest{Generation: 1, Routes: []PrivateOriginRoute{route}},
	}
	if existing {
		predecessor := route
		predecessor.Token, predecessor.Revision = [32]byte{3}, 1
		previous := PrivateOriginManifest{Generation: 1, Routes: []PrivateOriginRoute{predecessor}}
		observation, err := previous.Observation()
		if err != nil {
			t.Fatal(err)
		}
		plan.Previous, plan.PreviousRuntimeID = observation, strings.Repeat("d", 64)
		plan.Manifest = PrivateOriginManifest{Generation: 2, Routes: []PrivateOriginRoute{predecessor, route}}
	}
	return plan
}

func privateOriginTransportAttempt(t *testing.T, plan PrivateOriginPlan) workexecution.Attempt {
	t.Helper()
	digest, err := plan.SHA256()
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 11, 28, 4, 0, 0, 0, time.UTC)
	return workexecution.Attempt{
		ID: ids.New(ids.KindAttempt), TaskID: plan.TaskID, WorkItemID: ids.New(ids.KindWorkItem), Number: 1,
		Executor: workexecution.Identity{Executor: workexecution.Agent, HostID: plan.HostID,
			AgentID: ids.New(ids.KindAgent), Generation: 1},
		Direction: workexecution.Forward, Input: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: digest},
		AssignedAt: at, Deadline: at.Add(time.Minute),
	}
}
