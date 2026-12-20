package composehelper

import (
	"context"
	"errors"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
)

func TestPostgresNativeReplicationWriterDisconnectRequiresFreshAdmission(t *testing.T) {
	tests := []struct {
		name           string
		replay         bool
		replacedOnRead int
		alreadyOff     bool
		policyStuck    bool
		updateFailed   bool
		recordFailed   bool
		stillOn        bool
		disables       int
		records        int
		dispatches     int
		acknowledge    bool
	}{
		{name: "lost reply with confirmed detach", disables: 1, records: 1, dispatches: 1, acknowledge: true},
		{name: "reviewed no restart policy", alreadyOff: true, records: 1, dispatches: 1, acknowledge: true},
		{name: "replayed admission is read only", replay: true},
		{name: "endpoint replaced while admitting", replacedOnRead: 2},
		{name: "endpoint changed after restart update", replacedOnRead: 3, disables: 1},
		{name: "endpoint changed after restart exclusion commit", replacedOnRead: 4, disables: 1, records: 1},
		{name: "restart exclusion unconfirmed", policyStuck: true, disables: 1},
		{name: "restart update failure with transient new policy", updateFailed: true, disables: 1},
		{name: "restart exclusion commit unconfirmed", recordFailed: true, disables: 1, records: 1},
		{name: "lost reply with surviving endpoint", stillOn: true, disables: 1, records: 1, dispatches: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			intent := backingchange.PostgresReplicationWriterFenceIntent{FenceRevision: 10}
			intent.Original.Target.RestartPolicy = backingchange.RestartPolicy{Name: "unless-stopped"}
			if tt.alreadyOff {
				intent.Original.Target.RestartPolicy.Name = "no"
			}
			attached, disabled, admitted := true, tt.alreadyOff, false
			reads, disables, records, dispatches := 0, 0, 0, 0
			inspect := func(_ context.Context, state postgresWriterFenceState) error {
				reads++
				if attached != (state != postgresWriterPrivateRestartDisabled) ||
					disabled != (tt.alreadyOff || state != postgresWriterAttached) || reads == tt.replacedOnRead {
					return errors.New("reviewed network endpoint changed")
				}
				return nil
			}
			admit := func(_ context.Context, preflight backingchange.PostgresReplicationWriterFencePreflight) (
				backingchange.PostgresReplicationWriterFenceGrant, error,
			) {
				admitted = true
				now := time.Now().UTC()
				return backingchange.PostgresReplicationWriterFenceGrant{Preflight: preflight, Revision: 11,
					AdmittedAt: now, ExpiresAt: now.Add(time.Second), Replay: tt.replay}, nil
			}
			observation, err := disconnectPostgresReplicationWriter(t.Context(), intent, inspect, admit,
				func(ctx context.Context, exclusion backingchange.PostgresReplicationWriterRestartExclusion) error {
					records++
					deadline, ok := ctx.Deadline()
					if !admitted || !attached || !disabled || reads != 3 || dispatches != 0 ||
						exclusion.Intent != intent || exclusion.GrantRevision != 11 ||
						exclusion.UpdateCompleted != !tt.alreadyOff || exclusion.ObservedAt.IsZero() ||
						!ok || !exclusion.ObservedAt.Before(deadline) {
						t.Fatalf("unexpected restart exclusion %+v before disconnect", exclusion)
					}
					if tt.recordFailed {
						return errors.New("Controller did not confirm the restart exclusion proof")
					}
					return nil
				},
				func(context.Context) error {
					if !admitted || !attached {
						t.Fatal("restart exclusion dispatched before the grant or after disconnect")
					}
					disables++
					disabled = !tt.policyStuck
					if tt.updateFailed {
						return errors.New("Docker update failed after changing the visible policy")
					}
					return nil
				},
				func(context.Context) {
					if !disabled || records != 1 || reads != 4 {
						t.Fatal("disconnect dispatched before recording and reattesting restart exclusion")
					}
					dispatches++
					attached = tt.stillOn
				})
			if disables != tt.disables || records != tt.records || dispatches != tt.dispatches ||
				(err == nil) != tt.acknowledge ||
				observation.ServingAbsent != tt.acknowledge ||
				observation.PrivateOnly != tt.acknowledge ||
				observation.RestartDisabled != tt.acknowledge ||
				tt.acknowledge && observation.GrantRevision != 11 {
				t.Fatalf(
					"unexpected fence with %d restart commands, %d exclusion records and %d network commands: %+v, %v",
					disables,
					records,
					dispatches,
					observation,
					err,
				)
			}
		})
	}
}

func TestPostgresNativeReplicationWriterFenceRejectsAlternativePaths(t *testing.T) {
	pair, _ := replicationProofFixture(t)
	pair.Source.Target.RestartPolicy = backingchange.RestartPolicy{Name: "on-failure", MaximumRetryCount: 3}
	pair.Source.EndpointID, pair.NetworkID, pair.Network = strings.Repeat(
		"c",
		64,
	), strings.Repeat(
		"d",
		64,
	), "replication"
	serving := backingchange.PostgresReplicationEndpoint{
		Network:    ids.New(ids.KindNetwork),
		NetworkID:  strings.Repeat("e", 64),
		EndpointID: strings.Repeat("f", 64),
		Address:    netip.MustParseAddr("10.53.0.2"),
	}
	servingName := "gp_net_" + serving.Network
	networks := map[string]postgresPrivateBridgeSourceEndpoint{
		servingName: {
			NetworkID:  serving.NetworkID,
			EndpointID: serving.EndpointID,
			IPAddress:  serving.Address.String(),
		},
		pair.Network: {
			NetworkID:  pair.NetworkID,
			EndpointID: pair.Source.EndpointID,
			IPAddress:  pair.Source.Address.String(),
		},
	}
	retries := 3
	view := postgresWriterFenceSourceView{
		ID:             pair.Source.Target.ContainerID,
		Name:           "/postgres",
		ConfigHash:     pair.Source.ConfigHash,
		Mode:           servingName,
		Networks:       networks,
		RestartName:    "on-failure",
		RestartRetries: &retries,
	}
	if !matchesPostgresWriterFenceSource(view, pair, serving, postgresWriterAttached) ||
		matchesPostgresWriterFenceSource(view, pair, serving, postgresWriterAttachedRestartDisabled) {
		t.Fatal("approved preflight policy was not distinguished from disabled restart")
	}
	delete(networks, servingName)
	if matchesPostgresWriterFenceSource(view, pair, serving, postgresWriterPrivateRestartDisabled) {
		t.Fatal("isolated source with active restart policy accepted as fenced")
	}
	view.RestartName = "no"
	if matchesPostgresWriterFenceSource(view, pair, serving, postgresWriterPrivateRestartDisabled) {
		t.Fatal("disabled policy with retained retry count accepted as fenced")
	}
	retries = 0
	if !matchesPostgresWriterFenceSource(view, pair, serving, postgresWriterPrivateRestartDisabled) {
		t.Fatal("exact private-only restart-disabled source was rejected")
	}
	view.Ports = map[string][]postgresWriterFenceHostBinding{"5432/tcp": {{HostPort: "5432"}}}
	if matchesPostgresWriterFenceSource(view, pair, serving, postgresWriterPrivateRestartDisabled) {
		t.Fatal("a published socket survived the claimed fence")
	}
	view.Ports = nil
	networks["additional"] = postgresPrivateBridgeSourceEndpoint{}
	if matchesPostgresWriterFenceSource(view, pair, serving, postgresWriterPrivateRestartDisabled) {
		t.Fatal("an unreviewed alternate network survived the claimed fence")
	}
}
