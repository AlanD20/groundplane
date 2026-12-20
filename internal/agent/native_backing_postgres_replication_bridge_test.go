package agent

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestPostgresReplicationBridgeAgentDispatchesOnlyFreshGrants(t *testing.T) {
	for _, test := range []struct {
		name          string
		phase         nativePostgresBridgePhase
		attach        bool
		replay        bool
		missing       bool
		lostReceipt   bool
		lostAttachACK bool
		alterGrant    bool
		want          []string
	}{
		{name: "create fresh", phase: nativePostgresBridgeFresh, want: []string{"prepare", "preflight", "create", "observe create", "receipt_report"}},
		{name: "create observe exact retained ID", phase: nativePostgresBridgeObserve, replay: true, want: []string{"grant_lookup", "observe create", "receipt_report"}},
		{name: "already admitted consults receipt", phase: nativePostgresBridgeFresh, replay: true, want: []string{"prepare", "preflight", "receipt_lookup"}},
		{name: "missing lookup never becomes write authority", phase: nativePostgresBridgeReadReceipt, missing: true, want: []string{"receipt_lookup"}},
		{name: "create receipt reply lost", phase: nativePostgresBridgeFresh, lostReceipt: true, want: []string{"prepare", "preflight", "create", "observe create", "receipt_report"}},
		{name: "redeliver exact retained report", phase: nativePostgresBridgeRedeliver, want: []string{"receipt_report"}},
		{name: "attach fresh with lost Docker ACK", phase: nativePostgresBridgeFresh, attach: true, lostAttachACK: true, want: []string{"prepare", "preflight", "attach", "observe attach", "receipt_report"}},
		{name: "attach observe", phase: nativePostgresBridgeObserve, attach: true, replay: true, want: []string{"grant_lookup", "observe attach", "receipt_report"}},
		{name: "attach grant names another bridge", phase: nativePostgresBridgeFresh, attach: true, alterGrant: true, want: []string{"prepare", "preflight"}},
		{name: "lookup never trusts fresh bit", phase: nativePostgresBridgeObserve, want: []string{"grant_lookup"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			input, request, preflight, grant, report := postgresNativeBridgePhaseFixture(test.phase, test.attach)
			grant.Replay = test.replay
			if test.alterGrant {
				grant.Preflight.NetworkID = strings.Repeat("d", 64)
			}
			if !input.valid(request.Scope) {
				t.Fatal("phase fixture did not pass the Agent's authorization checks")
			}
			var calls []string
			effects := nativePostgresBridgeEffects{
				prepare: func(context.Context) (backingchange.PostgresReplicationPrivateBridgePreflight, error) {
					calls = append(calls, "prepare")
					return preflight, nil
				},
				grant: func(_ context.Context, outgoing executionplan.PostgresReplicationBridgeRequest) (backingchange.PostgresReplicationPrivateBridgeGrant, error) {
					calls = append(calls, string(outgoing.Mode))
					return grant, nil
				},
				receipt: func(_ context.Context, outgoing executionplan.PostgresReplicationBridgeRequest) (executionplan.PostgresReplicationBridgeAcknowledgment, error) {
					calls = append(calls, string(outgoing.Mode))
					if test.missing || test.lostReceipt {
						return executionplan.PostgresReplicationBridgeAcknowledgment{}, errors.New(
							"receipt unavailable",
						)
					}
					if outgoing.Mode == executionplan.PostgresReplicationBridgeReport &&
						(!matchesNativePostgresBridgeReceipt(input, outgoing.Receipt) || outgoing.Receipt.Created != nil && *outgoing.Receipt.Created != *report.Created ||
							outgoing.Receipt.Attached != nil && *outgoing.Receipt.Attached != *report.Attached) {
						t.Fatalf("reported a different receipt: %+v", outgoing.Receipt)
					}
					return executionplan.PostgresReplicationBridgeAcknowledgment{
						Receipt:         report,
						ReceiptRevision: grant.Revision + 1,
					}, nil
				},
				create: func(context.Context, backingchange.PostgresReplicationPrivateBridgeGrant) (string, error) {
					calls = append(calls, "create")
					return report.Created.NetworkID, nil
				},
				attach: func(context.Context, backingchange.PostgresReplicationPrivateBridgeGrant) (bool, error) {
					calls = append(calls, "attach")
					if test.lostAttachACK {
						return true, errors.New("lost Docker ACK")
					}
					return true, nil
				},
				observeCreated: func(_ context.Context, _ backingchange.PostgresReplicationPrivateBridgeGrant, id string) (backingchange.PostgresReplicationCreatedPrivateBridge, error) {
					calls = append(calls, "observe create")
					if id != report.Created.NetworkID {
						t.Fatal("readback changed the exact Docker NetworkID")
					}
					return *report.Created, nil
				},
				observeAttached: func(context.Context, backingchange.PostgresReplicationPrivateBridgeGrant) (backingchange.PostgresReplicationAttachedPrivateBridge, error) {
					calls = append(calls, "observe attach")
					return *report.Attached, nil
				},
			}
			got, err := runNativePostgresBridgePhase(t.Context(), input, request, effects)
			wantErr := test.missing || test.lostReceipt || test.alterGrant ||
				test.phase == nativePostgresBridgeObserve && !test.replay
			if !slices.Equal(calls, test.want) || (err != nil) != wantErr {
				t.Fatalf("phase=%+v calls=%v want=%v err=%v", got, calls, test.want, err)
			}
			if test.lostReceipt &&
				(got.RetainedNetworkID != report.Created.NetworkID || got.Report.Created == nil || *got.Report.Created != *report.Created) {
				t.Fatalf("lost receipt reply discarded exact identity or report: %+v", got)
			}
		})
	}
}

func TestPostgresReplicationBridgeAgentMatchesExactReply(t *testing.T) {
	assigned := time.Now().UTC().Add(-time.Second)
	exchange, started := nativeStartClockFixture(t, assigned)
	attempt, err := workexecution.DecodeAgentAttempt(started.GetAttempt(), exchange.identity)
	if err != nil {
		t.Fatal(err)
	}
	attempt.StartedAt = &assigned
	_, request, preflight, grant, _ := postgresNativeBridgePhaseFixture(nativePostgresBridgeFresh, false)
	preflight.Scope.ID = attempt.Input.ID
	request.Scope.Bridge, request.Mode, request.Preflight = preflight.Scope, executionplan.PostgresReplicationBridgePreflight, &preflight
	grant.Preflight = preflight
	wire, err := executionplan.EncodePostgresReplicationBridgeRequest(attempt, request)
	if err != nil {
		t.Fatal(err)
	}
	reply, err := executionplan.EncodePostgresReplicationBridgeGrant(wire, grant)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	returned := make(chan error, 1)
	go func() {
		got, err := exchange.postgresReplicationBridgeGrant(ctx, attempt, request)
		if err == nil && got != grant {
			err = errors.New("exchange changed exact bridge grant")
		}
		returned <- err
	}()
	select {
	case outgoing := <-exchange.outgoing:
		if !proto.Equal(outgoing.GetBackingChangePostgresReplicationBridgeRequest(), wire) {
			t.Fatal("outgoing native bridge request lost its exact authority")
		}
	case <-ctx.Done():
		t.Fatal("bridge waiter did not send request")
	}
	foreign := proto.CloneOf(reply)
	foreign.RequestSha256[0] ^= 0x80
	for _, value := range []*agentpb.BackingChangePostgresReplicationBridgeReply{foreign, reply} {
		handled, err := exchange.accept(
			&agentpb.ControllerMessage{Payload: &agentpb.ControllerMessage_BackingChangePostgresReplicationBridgeReply{
				BackingChangePostgresReplicationBridgeReply: value,
			}},
		)
		if !handled || (err == nil) != (value == reply) {
			t.Fatalf("reply bypassed exact waiter routing: %t %v", handled, err)
		}
	}
	select {
	case err := <-returned:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("Agent did not receive matched grant")
	}
}

func postgresNativeBridgePhaseFixture(phase nativePostgresBridgePhase, attach bool) (nativePostgresBridgeInput,
	executionplan.PostgresReplicationBridgeRequest, backingchange.PostgresReplicationPrivateBridgePreflight,
	backingchange.PostgresReplicationPrivateBridgeGrant, executionplan.PostgresReplicationBridgeReceipt,
) {
	now := time.Now().UTC()
	ref := workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("1", 64)}
	source := backingchange.RuntimeGeneration{Runtime: ref, VolumeID: ids.New(ids.KindVolume)}
	created := backingchange.PostgresReplicationCreatedPrivateBridge{
		Scope:          ref,
		CreateRevision: 42,
		NetworkID:      strings.Repeat("2", 64),
		CreatedAt: now.Add(
			time.Millisecond,
		),
		ObservedAt:            now.Add(2 * time.Millisecond),
		ServingNetworksSHA256: strings.Repeat("3", 64),
	}
	action := backingchange.PostgresReplicationBridgeCreate
	preflight := backingchange.PostgresReplicationPrivateBridgePreflight{Action: action, Scope: ref, Source: source,
		ServingNetworksSHA256: created.ServingNetworksSHA256, ObservedAt: now}
	grant := backingchange.PostgresReplicationPrivateBridgeGrant{Preflight: preflight, Revision: created.CreateRevision,
		AdmittedAt: now, ExpiresAt: now.Add(time.Second)}
	receipt := executionplan.PostgresReplicationBridgeReceipt{Created: &created}
	input := nativePostgresBridgeInput{VerifyCandidateRevision: 41, Action: action, Phase: phase}
	if attach {
		action = backingchange.PostgresReplicationBridgeAttach
		input.Action = action
		input.Created = &executionplan.PostgresReplicationBridgeAcknowledgment{Receipt: receipt, ReceiptRevision: 43,
			Evidence: ref, RecordedAt: created.ObservedAt}
		preflight.Action, preflight.NetworkID, preflight.CreateRevision, preflight.ObservedAt = action, created.NetworkID, created.CreateRevision, created.ObservedAt
		grant.Preflight, grant.Revision, grant.AdmittedAt = preflight, 44, preflight.ObservedAt
		receipt = executionplan.PostgresReplicationBridgeReceipt{
			Attached: &backingchange.PostgresReplicationAttachedPrivateBridge{
				Created: created, AttachRevision: grant.Revision, SourceEndpointID: strings.Repeat("4", 64), ObservedAt: now.Add(3 * time.Millisecond),
			},
		}
	}
	if phase == nativePostgresBridgeObserve && !attach {
		input.RetainedNetworkID = created.NetworkID
	}
	if phase == nativePostgresBridgeRedeliver {
		input.RetainedReport = receipt
	}
	return input, executionplan.PostgresReplicationBridgeRequest{
		Action: action,
		Scope: executionplan.PostgresReplicationBridgeScope{
			VerifyCandidateRevision: 41, Bridge: ref, Source: source},
	}, preflight, grant, receipt
}
