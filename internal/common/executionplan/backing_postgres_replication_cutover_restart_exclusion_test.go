package executionplan

import (
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestPostgresRestartExclusionWireSeparatesProofFromDisconnect(t *testing.T) {
	attempt, _, _, _ := postgresReplicationBridgeWireFixture()
	intent := postgresFenceWireFixture(t, attempt)
	at := attempt.StartedAt.Add(time.Second)
	grant := backingchange.PostgresReplicationWriterFenceGrant{
		Preflight: backingchange.PostgresReplicationWriterFencePreflight{
			Intent: intent, ExactlyReviewedEndpoints: true, ObservedAt: at,
		},
		Revision: intent.FenceRevision + 1, AdmittedAt: at, ExpiresAt: at.Add(3 * time.Second), Replay: true,
	}
	observed := backingchange.PostgresReplicationWriterRestartExclusion{
		Intent: intent, GrantRevision: grant.Revision, ObservedAt: at.Add(time.Second),
		UpdateCompleted: intent.Original.Target.RestartPolicy != (backingchange.RestartPolicy{Name: "no"}),
	}
	proof, err := observed.Reference(grant)
	if err != nil {
		t.Fatal(err)
	}
	receipt := PostgresReplicationCutoverReply{
		Revision:         grant.Revision + 1,
		Evidence:         proof,
		Grant:            &grant,
		RestartExclusion: &observed,
	}
	for _, action := range []PostgresReplicationCutoverAction{RecordPostgresRestartExclusion, LookupPostgresRestartExclusion} {
		t.Run(string(action), func(t *testing.T) {
			request := PostgresReplicationCutoverRequest{Action: action, FenceRevision: intent.FenceRevision}
			if action == RecordPostgresRestartExclusion {
				request.RestartExclusion = &observed
			}
			wire, err := EncodePostgresReplicationCutoverRequest(attempt, request)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := PostgresReplicationCutoverRequestRoute(wire); err != nil {
				t.Fatal(err)
			}
			_, decoded, err := OpenPostgresReplicationCutoverRequest(wire, attempt.Executor)
			if err != nil || decoded.Action != action || decoded.Observation != nil ||
				!equalNullablePostgresSourceUndoProof(decoded.RestartExclusion, request.RestartExclusion) {
				t.Fatalf("request changed action or observation: %v", err)
			}
			payload, err := EncodePostgresReplicationCutoverReply(wire, attempt.Executor, receipt)
			if err != nil {
				t.Fatal(err)
			}
			opened, err := OpenPostgresReplicationCutoverReply(payload, wire, attempt.Executor)
			if err != nil || opened.Evidence != proof || opened.Revision != receipt.Revision ||
				opened.Observation != nil ||
				opened.RestartExclusion == nil ||
				*opened.RestartExclusion != observed ||
				opened.Grant == nil ||
				*opened.Grant != grant {
				t.Fatalf("exact restart-exclusion receipt did not round trip: %+v %v", opened, err)
			}
			for _, mutate := range []func(*agentpb.BackingChangePostgresReplicationCutoverReply){
				func(bad *agentpb.BackingChangePostgresReplicationCutoverReply) { bad.Revision = grant.Revision },
				func(bad *agentpb.BackingChangePostgresReplicationCutoverReply) {
					bad.Evidence.Sha256[0] ^= 1
				},
			} {
				bad := proto.CloneOf(payload)
				mutate(bad)
				if _, err := OpenPostgresReplicationCutoverReply(bad, wire, attempt.Executor); err == nil {
					t.Fatal("restart exclusion accepted a changed committed revision or proof")
				}
			}
			fresh, bad := grant, receipt
			fresh.Replay = false
			bad.Grant = &fresh
			if _, err := EncodePostgresReplicationCutoverReply(wire, attempt.Executor, bad); err == nil {
				t.Fatal("restart-exclusion receipt reopened disconnect dispatch authority")
			}
			isolation, err := EncodePostgresReplicationCutoverRequest(attempt, PostgresReplicationCutoverRequest{
				Action: LookupPostgresIsolation, FenceRevision: intent.FenceRevision,
			})
			if err != nil {
				t.Fatal(err)
			}
			payload.Accepted = isolation
			if _, err := OpenPostgresReplicationCutoverReply(payload, isolation, attempt.Executor); err == nil {
				t.Fatal("restart exclusion was accepted as physical disconnect")
			}
		})
	}
}
