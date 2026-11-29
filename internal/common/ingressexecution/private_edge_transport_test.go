package ingressexecution

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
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

func TestPublicIngressPrivateEdgeRoundTrip(t *testing.T) {
	for _, form := range []string{"legacy absent", "empty manifest", "captured publication"} {
		t.Run(form, func(t *testing.T) {
			plan := privateEdgeWirePlan()
			switch form {
			case "legacy absent":
				plan.PrivateEdge = nil
			case "empty manifest":
				plan.PrivateEdge.Manifest.Publications = []PrivateEdgePublication{}
			}
			attempt := privateEdgeWireAttempt(t, plan)
			message, err := EncodeAssignment(attempt, plan)
			if err != nil {
				t.Fatal(err)
			}
			encoded, err := proto.Marshal(message)
			if err != nil {
				t.Fatal(err)
			}
			if plan.PrivateEdge == nil {
				if message.GetPrivateEdge() != nil {
					t.Fatal("legacy assignment unexpectedly gained a private edge envelope")
				}
				legacy, err := proto.Marshal(&agentpb.PublicIngressAssignment{
					Attempt: message.Attempt, HostId: message.HostId, TaskId: message.TaskId, Revision: message.Revision,
					Digest: message.Digest, Addresses: message.Addresses, Configuration: message.Configuration,
					Predecessor: message.Predecessor,
				})
				if err != nil || !bytes.Equal(legacy, encoded) {
					t.Fatal("legacy assignment wire payload changed")
				}
			}
			var incoming agentpb.PublicIngressAssignment
			if err := proto.Unmarshal(encoded, &incoming); err != nil {
				t.Fatal(err)
			}
			decodedAttempt, decoded, err := DecodeAssignment(&incoming, attempt.Executor)
			if err != nil || decodedAttempt != attempt || !reflect.DeepEqual(decoded, plan) {
				t.Fatalf("assignment did not retain its sealed private edge plan, error = %v", err)
			}
		})
	}
}

func TestPublicIngressRejectsTamperedPrivateEdgeEnvelope(t *testing.T) {
	plan := privateEdgeWirePlan()
	attempt := privateEdgeWireAttempt(t, plan)
	for _, check := range []struct {
		name   string
		mutate func(*agentpb.PublicIngressAssignment)
	}{
		{"removed edge update", func(message *agentpb.PublicIngressAssignment) { message.PrivateEdge = nil }},
		{"missing manifest", func(message *agentpb.PublicIngressAssignment) { message.PrivateEdge.Manifest = nil }},
		{"missing captured receipt", func(message *agentpb.PublicIngressAssignment) {
			message.PrivateEdge.Manifest.Publications[0].Capture = nil
		}},
		{"valid alternate workload", func(message *agentpb.PublicIngressAssignment) {
			message.PrivateEdge.Manifest.Publications[0].Origin.Workload = "10.80.12.4:80"
		}},
		{"obsolete private address selector", func(message *agentpb.PublicIngressAssignment) {
			message.PrivateEdge.Manifest.Publications[0].RouteKey = "10.80.10.3:80"
		}},
		{"alternate scoped Route key", func(message *agentpb.PublicIngressAssignment) {
			message.PrivateEdge.Manifest.Publications[0].RouteKey = strings.Repeat("e", 64)
		}},
		{"noncanonical endpoint port", func(message *agentpb.PublicIngressAssignment) {
			message.PrivateEdge.Manifest.Publications[0].Endpoint = "192.168.0.11:029081"
		}},
		{"short publication token", func(message *agentpb.PublicIngressAssignment) {
			message.PrivateEdge.Manifest.Publications[0].Origin.Token = []byte{1}
		}},
		{"short origin pin", func(message *agentpb.PublicIngressAssignment) {
			message.PrivateEdge.Manifest.Publications[0].OriginSpki = []byte{1}
		}},
		{"oversized independent envelope", func(message *agentpb.PublicIngressAssignment) {
			message.PrivateEdge.Manifest.Publications[0].RouteKey = strings.Repeat("a", MaximumPrivateEdgeBytes)
		}},
		{"unknown nested authority", func(message *agentpb.PublicIngressAssignment) {
			origin := message.PrivateEdge.Manifest.Publications[0].Origin
			unknown := protowire.AppendVarint(protowire.AppendTag(nil, 101, protowire.VarintType), 1)
			origin.ProtoReflect().SetUnknown(unknown)
		}},
	} {
		t.Run(check.name, func(t *testing.T) {
			message, err := EncodeAssignment(attempt, plan)
			if err != nil {
				t.Fatal(err)
			}
			check.mutate(message)
			if _, _, err := DecodeAssignment(message, attempt.Executor); err == nil {
				t.Fatal("decoded a modified private ingress assignment")
			}
		})
	}
}

func privateEdgeWirePlan() Plan {
	configuration := []byte(`{"apps":{}}`)
	sum := sha256.Sum256(configuration)
	digest := "sha256:" + hex.EncodeToString(sum[:])
	runtime := strings.Repeat("f", 64)
	predecessor := &Receipt{RuntimeID: runtime, Revision: 17, Digest: "sha256:" + strings.Repeat("a", 64)}
	publication := PrivateEdgePublication{
		Capture:  Receipt{RuntimeID: runtime, Revision: 18, Digest: digest},
		RouteKey: strings.Repeat("b", 64),
		Endpoint: netip.MustParseAddrPort("192.168.0.11:29081"), OriginName: "origin.gp.test", OriginSPKI: [32]byte{1},
		Origin: PrivateOriginRoute{
			Token: [32]byte{
				2,
			}, Revision: 7, Host: "app.gp.test", Path: "/app/*", ReleaseID: ids.New(ids.KindDeployment),
			ProxyDigest: strings.Repeat("c", 64), Workload: netip.MustParseAddrPort("10.80.12.3:80"), Serving: true,
		},
	}
	return Plan{
		HostID: ids.New(ids.KindHost), TaskID: ids.New(ids.KindTask), Revision: 18, Digest: digest,
		Addresses: []netip.Addr{netip.MustParseAddr("192.168.0.21")}, Configuration: configuration,
		Predecessor: predecessor, PrivateEdge: &PrivateEdgeUpdate{
			PreviousGeneration: 7, PreviousDigest: "sha256:" + strings.Repeat("d", 64),
			Manifest: PrivateEdgeManifest{Generation: 8, Publications: []PrivateEdgePublication{publication}},
		},
	}
}

func privateEdgeWireAttempt(t *testing.T, plan Plan) workexecution.Attempt {
	t.Helper()
	sealed, err := plan.SHA256()
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 11, 28, 4, 0, 0, 0, time.UTC)
	return workexecution.Attempt{
		ID: ids.New(ids.KindAttempt), TaskID: plan.TaskID, WorkItemID: ids.New(ids.KindWorkItem), Number: 1,
		Executor: workexecution.Identity{Executor: workexecution.Agent, HostID: plan.HostID,
			AgentID: ids.New(ids.KindAgent), Generation: 1},
		Direction: workexecution.Forward, Input: workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: sealed},
		AssignedAt: at, Deadline: at.Add(time.Minute),
	}
}
