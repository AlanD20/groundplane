package composehelper

import (
	"context"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestInterruptedPostgresBridgeAttachDistinguishesEmptyAndExactPrimary(t *testing.T) {
	ctx := t.Context()
	standby := postgresStandbyCreateFixture(t)
	spec := (PostgresReplicationPrivateBridge{Standby: standby, Subnet: netip.MustParsePrefix("10.68.33.0/24"),
		Gateway: netip.MustParseAddr("10.68.33.1")}).spec()
	docker, state := postgresPrivateBridgeProvisionFixture(t, spec, standby.NetworkID, standby.SourceEndpointID)
	before, err := PreparePostgresReplicationPrivateBridgeCreate(ctx, docker, spec)
	if err != nil {
		t.Fatal(err)
	}
	before.ObservedAt = spec.Scope.Attempt.StartedAt.Add(time.Second)
	create := testPostgresPrivateBridgeGrant(before, 42)
	create.Replay = true
	state.createdAt = create.AdmittedAt.Add(time.Second)
	created := PostgresReplicationCreatedPrivateBridge{
		Scope:                 before.Scope,
		CreateRevision:        create.Revision,
		NetworkID:             standby.NetworkID,
		CreatedAt:             state.createdAt,
		ObservedAt:            state.createdAt.Add(time.Second),
		ServingNetworksSHA256: before.ServingNetworksSHA256,
	}
	before.Action, before.NetworkID, before.CreateRevision = PostgresReplicationBridgeAttach, created.NetworkID, created.CreateRevision
	before.ObservedAt = created.ObservedAt.Add(time.Second)
	attach := testPostgresPrivateBridgeGrant(before, 44)
	attach.Replay = true
	spec.Scope.Attempt.Deadline = attach.ExpiresAt.Add(time.Second)
	replacement := spec.Scope.Attempt.Executor
	replacement.Generation++
	input := PostgresReplicationBridgeAttachRecoveryInput{
		PostgresReplicationPrivateBridgeRetirementInput: PostgresReplicationPrivateBridgeRetirementInput{
			Spec: spec, CreateGrant: create, Created: created, CreatedReceiptRevision: 43, Actor: replacement,
			ConfirmClaim: func(context.Context, workexecution.Attempt, workexecution.Identity) error { return nil },
		},
		AttachGrant: attach,
	}
	if _, err := input.openAttachRecovery(attach.ExpiresAt.Add(-time.Nanosecond)); err == nil {
		t.Fatal("original Attach was read while still permitted to dispatch")
	}
	now := time.Now().UTC()
	for _, invalid := range []func(*PostgresReplicationBridgeAttachRecoveryInput){
		func(bad *PostgresReplicationBridgeAttachRecoveryInput) { bad.AttachGrant.Replay = false },
		func(bad *PostgresReplicationBridgeAttachRecoveryInput) { bad.Actor.HostID = ids.New(ids.KindHost) },
		func(bad *PostgresReplicationBridgeAttachRecoveryInput) { bad.Actor.Generation-- },
		func(bad *PostgresReplicationBridgeAttachRecoveryInput) {
			bad.AttachGrant.Preflight.NetworkID = strings.Repeat("d", 64)
		},
		func(bad *PostgresReplicationBridgeAttachRecoveryInput) { bad.CreatedReceiptRevision = attach.Revision },
	} {
		bad := input
		invalid(&bad)
		if _, err := bad.openAttachRecovery(now); err == nil {
			t.Fatal("substituted or uncommitted Attach recovery authority was accepted")
		}
	}
	name, err := input.openAttachRecovery(now)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name          string
		attached      bool
		recorded      bool
		dormant       bool
		servingDrift  bool
		otherEndpoint bool
		wantErr       bool
	}{
		{name: "empty bridge"},
		{name: "source only", attached: true},
		{name: "exact committed source", attached: true, recorded: true},
		{name: "missing committed source", recorded: true, wantErr: true},
		{name: "substituted committed endpoint", attached: true, recorded: true, otherEndpoint: true, wantErr: true},
		{name: "additional dormant consumer", attached: true, dormant: true, wantErr: true},
		{name: "changed serving attachment", attached: true, servingDrift: true, wantErr: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			state.attached, state.dormant, state.changedServing = test.attached, test.dormant, test.servingDrift
			request := input
			if test.recorded {
				endpoint := standby.SourceEndpointID
				if test.otherEndpoint {
					endpoint = strings.Repeat("d", 64)
				}
				request.Attached = backingchange.PostgresReplicationAttachedPrivateBridge{
					Created:          backingchange.PostgresReplicationCreatedPrivateBridge(created),
					AttachRevision:   attach.Revision,
					SourceEndpointID: endpoint,
					ObservedAt:       attach.AdmittedAt.Add(time.Second),
				}
				request.AttachedReceiptRevision = 45
			}
			if _, err := request.openAttachRecovery(now); err != nil {
				t.Fatal(err)
			}
			endpoint, err := inspectPostgresBridgeMembershipDigest(
				ctx,
				docker,
				request,
				name,
				retainedPostgresBridgeEndpoint(request),
				request.Created.ServingNetworksSHA256,
			)
			if (err != nil) != test.wantErr {
				t.Fatalf("unexpected recovery endpoint %q: %v", endpoint, err)
			}
			if !test.wantErr &&
				((endpoint != "") != test.attached || test.attached && endpoint != standby.SourceEndpointID) {
				t.Fatalf("bridge was not classified using the exact endpoint: %q", endpoint)
			}
			if test.recorded && !test.wantErr {
				state.attached = false
				empty := ""
				if _, err := inspectPostgresBridgeMembershipDigest(ctx, docker, request, name, &empty, request.Created.ServingNetworksSHA256); err != nil {
					t.Fatalf("detach readback could not verify emptiness after a committed Attach: %v", err)
				}
			}
		})
	}
}
