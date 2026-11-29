package ingressexecution

import (
	"bytes"
	"reflect"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

func TestPublicIngressReportPreservesManifestObservationPresence(t *testing.T) {
	plan := privateEdgeWirePlan()
	attempt := privateEdgeWireAttempt(t, plan)
	for _, check := range []struct {
		name        string
		observation *PrivateEdgeObservation
	}{
		{name: "legacy absent field"},
		{name: "observed absence", observation: &PrivateEdgeObservation{}},
		{name: "observed manifest", observation: &PrivateEdgeObservation{
			Generation: 7, Digest: "sha256:" + strings.Repeat("d", 64),
		}},
	} {
		t.Run(check.name, func(t *testing.T) {
			report := Report{Result: Restored, Receipt: plan.Predecessor, PrivateEdge: check.observation}
			outbound, err := EncodeReport(attempt, report)
			if err != nil {
				t.Fatal(err)
			}
			encoded, err := proto.Marshal(outbound)
			if err != nil {
				t.Fatal(err)
			}
			legacy, err := proto.Marshal(&agentpb.PublicIngressResultRequest{
				Attempt: outbound.Attempt, Outcome: outbound.Outcome, Receipt: outbound.Receipt,
			})
			if err != nil || bytes.Equal(encoded, legacy) != (check.observation == nil) {
				t.Fatal("wire bytes did not distinguish absent and independently observed absence")
			}
			var incoming agentpb.PublicIngressResultRequest
			if err := proto.Unmarshal(encoded, &incoming); err != nil {
				t.Fatal(err)
			}
			decodedAttempt, decoded, err := DecodeReport(&incoming, attempt.Executor)
			if err != nil || decodedAttempt != attempt || !reflect.DeepEqual(report, decoded) {
				t.Fatalf("result did not retain the original observation, error = %v", err)
			}
		})
	}
}

func TestPublicIngressReportRejectsMalformedManifestObservation(t *testing.T) {
	plan := privateEdgeWirePlan()
	attempt := privateEdgeWireAttempt(t, plan)
	digest := "sha256:" + strings.Repeat("d", 64)
	for _, check := range []struct {
		name   string
		mutate func(*agentpb.PrivateEdgeObservation)
	}{
		{"generation zero with digest", func(observation *agentpb.PrivateEdgeObservation) { observation.Generation = 0 }},
		{"generation without digest", func(observation *agentpb.PrivateEdgeObservation) { observation.Digest = "" }},
		{"noncanonical digest", func(observation *agentpb.PrivateEdgeObservation) {
			observation.Digest = strings.ToUpper(digest)
		}},
		{"oversized result payload", func(observation *agentpb.PrivateEdgeObservation) {
			observation.Digest = strings.Repeat("x", 4096)
		}},
		{"unknown nested evidence", func(observation *agentpb.PrivateEdgeObservation) {
			unknown := protowire.AppendVarint(protowire.AppendTag(nil, 101, protowire.VarintType), 1)
			observation.ProtoReflect().SetUnknown(unknown)
		}},
	} {
		t.Run(check.name, func(t *testing.T) {
			outbound, err := EncodeReport(attempt, Report{Result: Restored, Receipt: plan.Predecessor,
				PrivateEdge: &PrivateEdgeObservation{Generation: 7, Digest: digest}})
			if err != nil {
				t.Fatal(err)
			}
			check.mutate(outbound.PrivateEdge)
			if _, _, err := DecodeReport(outbound, attempt.Executor); err == nil {
				t.Fatal("decoded invalid manifest evidence")
			}
		})
	}
}
