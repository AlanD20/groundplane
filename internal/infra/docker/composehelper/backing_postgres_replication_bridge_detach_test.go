package composehelper

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestInterruptedPostgresBridgeDetachRequiresOneFreshExactGrant(t *testing.T) {
	now := time.Now().UTC()
	anchor := backingchange.PostgresReplicationBridgeAttachObservation{
		PostgresReplicationPrivateBridgeRetirementPreflight: backingchange.PostgresReplicationPrivateBridgeRetirementPreflight{
			Scope:                  workexecution.Input{ID: ids.New(ids.KindPlan), SHA256: strings.Repeat("a", 64)},
			NetworkID:              strings.Repeat("b", 64),
			ServingNetworksSHA256:  strings.Repeat("c", 64),
			CreatedReceiptRevision: 11,
			ObservedAt:             now.Add(-time.Minute),
		},
		AttachRevision: 12, AttachedReceiptRevision: 13, SourceEndpointID: strings.Repeat("d", 64),
	}
	original := workexecution.Identity{
		Executor:   workexecution.Agent,
		HostID:     ids.New(ids.KindHost),
		AgentID:    ids.New(ids.KindAgent),
		Generation: 1,
	}
	actor := original
	actor.Generation++
	source := strings.Repeat("e", 64)
	for _, tt := range []struct {
		name        string
		replay      bool
		remains     bool
		stale       bool
		substitute  bool
		changed     bool
		newerActor  bool
		wantEffects int
		wantSuccess bool
	}{
		{name: "lost reply with confirmed detach", wantEffects: 1, wantSuccess: true},
		{name: "lost reply with original still attached", remains: true, wantEffects: 1},
		{name: "source endpoint changed after admission", changed: true},
		{name: "substituted source container in grant", substitute: true},
		{name: "expired fresh grant", stale: true},
		{name: "replay reads confirmed empty", replay: true, wantSuccess: true},
		{name: "replay survives later same-host Agent", replay: true, newerActor: true, wantSuccess: true},
		{name: "replay never disconnects original still attached", replay: true, remains: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			input := PostgresReplicationBridgeDetachInput{
				Observed: anchor, ObservationRevision: 14,
				PostgresReplicationBridgeAttachRecoveryInput: PostgresReplicationBridgeAttachRecoveryInput{
					PostgresReplicationPrivateBridgeRetirementInput: PostgresReplicationPrivateBridgeRetirementInput{
						Actor: actor, Spec: PostgresReplicationPrivateBridgeSpec{Scope: PostgresReplicationSlotInput{
							Attempt: workexecution.Attempt{Executor: original},
							Source:  PostgresReplicationRuntime{Target: backingchange.FenceTarget{ContainerID: source}},
						}},
					},
				},
			}
			if tt.newerActor {
				input.Actor.Generation++
			}
			attached := !tt.replay || tt.remains
			admitted, effects := false, 0
			observed := func() PostgresReplicationBridgeAttachObservation {
				result := anchor
				result.ObservedAt = time.Now().UTC()
				if !attached {
					result.SourceEndpointID = ""
				}
				return result
			}
			validate := func(_ context.Context, endpoint string) (PostgresReplicationBridgeAttachObservation, error) {
				current := observed()
				if admitted && tt.changed {
					current.SourceEndpointID = strings.Repeat("f", 64)
				}
				if endpoint != current.SourceEndpointID {
					return PostgresReplicationBridgeAttachObservation{}, errors.New("bridge membership changed")
				}
				return current, nil
			}
			admit := func(_ context.Context, before *backingchange.PostgresReplicationBridgeDetachPreflight) (
				backingchange.PostgresReplicationBridgeDetachGrant, error,
			) {
				at := time.Now().UTC()
				if before == nil && !tt.replay {
					return backingchange.PostgresReplicationBridgeDetachGrant{}, nil
				}
				saved := backingchange.PostgresReplicationBridgeDetachPreflight{
					Observed:            anchor,
					ObservationRevision: 14,
					SourceContainerID:   source,
				}
				if before != nil {
					saved = *before
				}
				if tt.replay {
					saved.Observed.ObservedAt = at.Add(-time.Second)
				}
				if tt.substitute {
					saved.SourceContainerID = strings.Repeat("f", 64)
				}
				admitted = true
				expiry := at.Add(time.Second)
				if tt.stale {
					at, expiry = at.Add(-2*time.Second), at.Add(-time.Second)
				}
				return backingchange.PostgresReplicationBridgeDetachGrant{
					Preflight: saved, Actor: actor, Revision: 15, AdmittedAt: at, ExpiresAt: expiry, Replay: tt.replay,
				}, nil
			}
			result, err := detachInterruptedPostgresReplicationBridge(
				t.Context(),
				input,
				admit,
				validate,
				func(context.Context) error {
					if !admitted {
						t.Fatal("disconnect ran before committed authority")
					}
					effects++
					attached = tt.remains
					return errors.New("Docker reply was lost")
				},
			)
			if (err == nil) != tt.wantSuccess || effects != tt.wantEffects ||
				tt.wantSuccess &&
					(result.GrantRevision != 15 || result.Actor != input.Actor || result.Empty.NetworkID != anchor.NetworkID) {
				t.Fatalf("unexpected detach outcome: effects=%d result=%+v err=%v", effects, result, err)
			}
		})
	}
}
