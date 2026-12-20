package executionplan

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

func TestPostgresReplicationBridgeWireGrantBindsActionAndReplay(t *testing.T) {
	attempt, scope, created, attached := postgresReplicationBridgeWireFixture()
	for _, action := range []backingchange.PostgresReplicationBridgeAction{backingchange.PostgresReplicationBridgeCreate, backingchange.PostgresReplicationBridgeAttach} {
		t.Run(string(action), func(t *testing.T) {
			preflight := backingchange.PostgresReplicationPrivateBridgePreflight{
				Action:                action,
				Scope:                 scope.Bridge,
				Source:                scope.Source,
				ServingNetworksSHA256: created.ServingNetworksSHA256,
				ObservedAt:            attempt.AssignedAt.Add(time.Second),
			}
			revision := created.CreateRevision
			if action == backingchange.PostgresReplicationBridgeAttach {
				preflight.NetworkID, preflight.CreateRevision, preflight.ObservedAt = created.NetworkID, created.CreateRevision, created.ObservedAt.Add(
					time.Second,
				)
				revision = attached.AttachRevision
			}
			mode := PostgresReplicationBridgeRequest{
				Scope:     scope,
				Action:    action,
				Mode:      PostgresReplicationBridgePreflight,
				Preflight: &preflight,
			}
			wire, err := EncodePostgresReplicationBridgeRequest(attempt, mode)
			if err != nil {
				t.Fatal(err)
			}
			decodedAttempt, decoded, err := DecodePostgresReplicationBridgeRequest(wire, attempt.Executor)
			if err != nil || !workexecution.SameAssignment(decodedAttempt, attempt) || decoded.Scope != scope ||
				decoded.Action != action ||
				decoded.Preflight == nil ||
				*decoded.Preflight != preflight {
				t.Fatalf("bridge preflight did not round-trip: %+v %v", decoded, err)
			}
			grant := backingchange.PostgresReplicationPrivateBridgeGrant{Preflight: preflight, Revision: revision,
				AdmittedAt: preflight.ObservedAt, ExpiresAt: preflight.ObservedAt.Add(10 * time.Second)}
			reply, err := EncodePostgresReplicationBridgeGrant(wire, grant)
			if err != nil {
				t.Fatal(err)
			}
			got, err := OpenPostgresReplicationBridgeGrant(reply, wire)
			if err != nil || got != grant {
				t.Fatalf("fresh grant changed during round-trip: %+v %v", got, err)
			}
			requestRoute, err := PostgresReplicationBridgeRequestRoute(wire)
			replyRoute, ackErr := PostgresReplicationBridgeReplyRoute(reply)
			if err != nil || ackErr != nil || requestRoute != replyRoute {
				t.Fatalf("request/reply no longer route to the same waiter %v %v", err, ackErr)
			}
			mode.Mode, mode.Preflight = PostgresReplicationBridgeGrantLookup, nil
			lookup, err := EncodePostgresReplicationBridgeRequest(attempt, mode)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := EncodePostgresReplicationBridgeGrant(lookup, grant); err == nil {
				t.Fatal("lookup manufactured permission to dispatch")
			}
			grant.Replay = true
			replayed, err := EncodePostgresReplicationBridgeGrant(lookup, grant)
			if err != nil {
				t.Fatal(err)
			}
			if reopened, err := OpenPostgresReplicationBridgeGrant(replayed, lookup); err != nil || reopened != grant {
				t.Fatalf("lookup lost exact existing Grant: %+v %v", reopened, err)
			}
			if _, err := OpenPostgresReplicationBridgeGrant(replayed, wire); err == nil {
				t.Fatal("lookup reply matched a different exchange")
			}
			grant.Preflight.ServingNetworksSHA256 = strings.Repeat("d", 64)
			if _, err := EncodePostgresReplicationBridgeGrant(wire, grant); err == nil {
				t.Fatal("grant replaced an exact preflight observation")
			}
		})
	}
}

func TestPostgresReplicationBridgeWireReceiptIsExactAndHasNoDispatchAuthority(t *testing.T) {
	attempt, scope, created, attached := postgresReplicationBridgeWireFixture()
	for _, test := range []struct {
		action          backingchange.PostgresReplicationBridgeAction
		receipt         PostgresReplicationBridgeReceipt
		observedAt      time.Time
		receiptRevision int64
	}{
		{action: backingchange.PostgresReplicationBridgeCreate, receipt: PostgresReplicationBridgeReceipt{Created: &created}, observedAt: created.ObservedAt, receiptRevision: 43},
		{action: backingchange.PostgresReplicationBridgeAttach, receipt: PostgresReplicationBridgeReceipt{Attached: &attached}, observedAt: attached.ObservedAt, receiptRevision: 45},
	} {
		t.Run(string(test.action), func(t *testing.T) {
			mode := PostgresReplicationBridgeRequest{
				Scope:   scope,
				Action:  test.action,
				Mode:    PostgresReplicationBridgeReport,
				Receipt: test.receipt,
			}
			report, err := EncodePostgresReplicationBridgeRequest(attempt, mode)
			if err != nil {
				t.Fatal(err)
			}
			proof := PostgresReplicationBridgeAcknowledgment{
				Receipt:         test.receipt,
				ReceiptRevision: test.receiptRevision,
				Evidence: workexecution.Input{
					ID:     scope.Bridge.ID,
					SHA256: strings.Repeat("e", 64),
				},
				RecordedAt: test.observedAt.Add(time.Second),
			}
			ack, err := EncodePostgresReplicationBridgeReceiptAck(report, proof)
			if err != nil {
				t.Fatal(err)
			}
			got, err := OpenPostgresReplicationBridgeReceiptAck(ack, report)
			if err != nil || got.Evidence != proof.Evidence || got.ReceiptRevision != proof.ReceiptRevision ||
				got.RecordedAt != proof.RecordedAt ||
				!bytes.Equal(ack.GetReceipt().GetReport(), report.GetReceiptReport()) {
				t.Fatalf("receipt acknowledgement lost exact persisted proof %+v %v", got, err)
			}
			if _, err := OpenPostgresReplicationBridgeGrant(ack, report); err == nil {
				t.Fatal("receipt was usable as a grant")
			}
			bad := proto.CloneOf(ack)
			bad.GetReceipt().Report = bytes.Replace(
				bad.GetReceipt().GetReport(),
				[]byte(created.NetworkID),
				[]byte(strings.Repeat("f", 64)),
				1,
			)
			if _, err := OpenPostgresReplicationBridgeReceiptAck(bad, report); err == nil {
				t.Fatal("receipt accepted a substituted Docker network")
			}
			mode.Mode, mode.Receipt = PostgresReplicationBridgeReceiptLookup, PostgresReplicationBridgeReceipt{}
			lookup, err := EncodePostgresReplicationBridgeRequest(attempt, mode)
			if err != nil {
				t.Fatal(err)
			}
			replayed, err := EncodePostgresReplicationBridgeReceiptAck(lookup, proof)
			if err != nil || !proto.Equal(replayed.GetReceipt(), ack.GetReceipt()) {
				t.Fatalf("read-only lookup returned different receipt bytes: %+v %v", replayed, err)
			}
			if _, err := OpenPostgresReplicationBridgeReceiptAck(replayed, report); err == nil {
				t.Fatal("lookup reply matched a different request")
			}
		})
	}
}

func TestPostgresReplicationBridgeWireRejectsForeignAndNoncanonicalInput(t *testing.T) {
	attempt, scope, created, _ := postgresReplicationBridgeWireFixture()
	request := PostgresReplicationBridgeRequest{Scope: scope, Action: backingchange.PostgresReplicationBridgeCreate,
		Mode: PostgresReplicationBridgeReport, Receipt: PostgresReplicationBridgeReceipt{Created: &created}}
	wire, err := EncodePostgresReplicationBridgeRequest(attempt, request)
	if err != nil {
		t.Fatal(err)
	}
	foreign := attempt.Executor
	foreign.Generation++
	if _, _, err := DecodePostgresReplicationBridgeRequest(wire, foreign); err == nil {
		t.Fatal("foreign Agent generation decoded bridge request")
	}
	for _, alter := range []func(*agentpb.BackingChangePostgresReplicationBridgeRequest){
		func(bad *agentpb.BackingChangePostgresReplicationBridgeRequest) {
			bad.VerifyCandidateRevision = created.CreateRevision
		},
		func(bad *agentpb.BackingChangePostgresReplicationBridgeRequest) { bad.Action = 99 },
		func(bad *agentpb.BackingChangePostgresReplicationBridgeRequest) {
			bad.Mode = &agentpb.BackingChangePostgresReplicationBridgeRequest_ReceiptReport{ReceiptReport: append(bad.GetReceiptReport(), '\n')}
		},
		func(bad *agentpb.BackingChangePostgresReplicationBridgeRequest) {
			bad.Mode = &agentpb.BackingChangePostgresReplicationBridgeRequest_ReceiptReport{ReceiptReport: make([]byte, maximumPostgresReplicationBridgePayload+1)}
		},
		func(bad *agentpb.BackingChangePostgresReplicationBridgeRequest) {
			bad.SourceRuntime.ProtoReflect().SetUnknown(protowire.AppendVarint(protowire.AppendTag(nil, 99, protowire.VarintType), 1))
		},
		func(bad *agentpb.BackingChangePostgresReplicationBridgeRequest) {
			bad.Mode = &agentpb.BackingChangePostgresReplicationBridgeRequest_GrantLookup{GrantLookup: false}
		},
	} {
		bad := proto.CloneOf(wire)
		alter(bad)
		if _, _, err := DecodePostgresReplicationBridgeRequest(bad, attempt.Executor); err == nil {
			t.Fatalf(
				"unsafe bridge request decoded: action %s verify revision %d",
				bad.GetAction(),
				bad.GetVerifyCandidateRevision(),
			)
		}
	}
}

func postgresReplicationBridgeWireFixture() (workexecution.Attempt, PostgresReplicationBridgeScope,
	backingchange.PostgresReplicationCreatedPrivateBridge, backingchange.PostgresReplicationAttachedPrivateBridge,
) {
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	plan := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("1", 64)}
	attempt := workexecution.Attempt{
		ID:         ids.New(ids.KindAttempt),
		TaskID:     ids.New(ids.KindTask),
		WorkItemID: ids.New(ids.KindWorkItem),
		Number:     1,
		Executor: workexecution.Identity{
			Executor:   workexecution.Agent,
			HostID:     ids.New(ids.KindHost),
			AgentID:    ids.New(ids.KindAgent),
			Generation: 3,
		},
		Direction:  workexecution.Forward,
		Input:      plan,
		AssignedAt: now,
		StartedAt:  &now,
		Deadline:   now.Add(time.Minute),
	}
	scope := PostgresReplicationBridgeScope{
		VerifyCandidateRevision: 40,
		Bridge:                  workexecution.Input{ID: plan.ID, SHA256: strings.Repeat("2", 64)},
		Source: backingchange.RuntimeGeneration{
			Runtime:  workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("3", 64)},
			VolumeID: ids.New(ids.KindVolume),
		},
	}
	created := backingchange.PostgresReplicationCreatedPrivateBridge{
		Scope:          scope.Bridge,
		CreateRevision: 42,
		NetworkID:      strings.Repeat("4", 64),
		CreatedAt: now.Add(
			2 * time.Second,
		),
		ObservedAt:            now.Add(3 * time.Second),
		ServingNetworksSHA256: strings.Repeat("5", 64),
	}
	attached := backingchange.PostgresReplicationAttachedPrivateBridge{Created: created, AttachRevision: 44,
		SourceEndpointID: strings.Repeat("6", 64), ObservedAt: now.Add(5 * time.Second)}
	return attempt, scope, created, attached
}
