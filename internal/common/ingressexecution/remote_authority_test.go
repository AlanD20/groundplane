package ingressexecution

import (
	"slices"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestRemoteIngressAssignmentBindsObservationAndForwardExecutor(t *testing.T) {
	plan := privateEdgeWirePlan()
	plan.PrivateEdge = nil
	executor := privateEdgeWireAttempt(t, plan).Executor
	request := &agentpb.ObservePublicIngress{
		HostId: plan.HostID, AgentId: executor.AgentID, EnrollmentGeneration: 2,
		Addresses: []string{plan.Addresses[0].String()}, PolicySha256: strings.Repeat("a", 64),
		Routes: []*agentpb.PublicIngressObservationRoute{{
			RouteId: ids.New(ids.KindRoute), ExecutorGeneration: executor.Generation,
			Addresses: []string{"10.2.0.5:80"},
		}},
	}
	expected := &agentpb.PublicIngressObservation{Endpoints: []*agentpb.PublicIngressObservationEndpoint{
		{
			RouteId: request.Routes[0].RouteId,
			Address: "10.2.0.5:80",
			Relay:   "10.1.0.1:29080",
			Proof:   strings.Repeat("b", 64),
		},
	}}
	var err error
	plan.Remote, err = NewRemoteAuthority(executor.Generation, [16]byte{1}, request, expected)
	if err != nil {
		t.Fatal(err)
	}
	attempt := privateEdgeWireAttempt(t, plan)
	attempt.Executor = executor
	message, err := EncodeAssignment(attempt, plan)
	if err != nil {
		t.Fatal(err)
	}
	_, opened, err := DecodeAssignment(message, executor)
	if err != nil || !slices.Equal(opened.Remote.Expected, plan.Remote.Expected) ||
		!slices.Equal(opened.Remote.Request, plan.Remote.Request) {
		t.Fatalf("round trip lost sealed remote authority: %v", err)
	}
	tampered := proto.CloneOf(message)
	tampered.Remote.Expected.Endpoints[0].Proof = strings.Repeat("c", 64)
	if _, _, err := DecodeAssignment(tampered, executor); err == nil {
		t.Fatal("a different selected proof did not invalidate the sealed assignment")
	}

	replacement := attempt
	replacement.Executor.AgentID = ids.New(ids.KindAgent)
	replacement.Executor.Generation++
	if _, err := EncodeAssignment(replacement, plan); err == nil {
		t.Fatal("a different Agent executor received forward activation authority")
	}
	replacement.Direction, replacement.Number = workexecution.Recovery, 2
	if _, err := EncodeAssignment(replacement, plan); err != nil {
		t.Fatalf("same-Host recovery could not open the retained authorized plan: %v", err)
	}
}
