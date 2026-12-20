package composehelper

import (
	"context"
	"errors"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

func TestPostgresNativeReplicationWriterDrainUsesOnlyFreshExactAdmission(t *testing.T) {
	tests := []struct {
		name        string
		noClients   bool
		replayed    bool
		changed     bool
		seen        int
		acknowledge bool
	}{
		{name: "empty census requires no grant", noClients: true, acknowledge: true},
		{name: "lost command reply is resolved by empty census", seen: 1, acknowledge: true},
		{name: "consumed grant never kills again", replayed: true},
		{name: "replacement backend start refused", changed: true},
	}
	intent := postgresWriterDrainFixture(t)
	started := time.Now().UTC().Truncate(time.Microsecond).Add(-time.Minute)
	backend := backingchange.PostgresReplicationWriterBackend{PID: 4242, StartedAt: started}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			remaining := []backingchange.PostgresReplicationWriterBackend{backend}
			if tt.noClients {
				remaining = nil
			}
			signals := 0
			effects := postgresWriterDrainEffects{
				inspect: func(context.Context) error { return nil },
				census: func(context.Context) (postgresWriterDrainCensusResult, error) {
					return postgresWriterDrainCensusResult{Backends: remaining,
						NoLocalWriters: true, NoPreparedTransactions: true, NoLogicalWriters: true}, nil
				},
				terminate: func(_ context.Context, grant backingchange.PostgresReplicationWriterDrainGrant) error {
					backends := grant.Preflight.Backends
					if len(backends) != 1 || backends[0] != backend {
						t.Fatalf("drain widened its approved backend set: %+v", backends)
					}
					signals++
					remaining = nil
					return errors.New("Docker reply was lost")
				},
			}
			observed, err := drainPostgresReplicationWriters(
				t.Context(),
				intent,
				effects,
				func(_ context.Context, preflight backingchange.PostgresReplicationWriterDrainPreflight) (backingchange.PostgresReplicationWriterDrainGrant, error) {
					if tt.noClients {
						t.Fatal("empty census asked for a termination grant")
					}
					if tt.changed {
						preflight.Backends = []backingchange.PostgresReplicationWriterBackend{
							{PID: backend.PID, StartedAt: started.Add(time.Second)},
						}
					}
					at := time.Now().UTC()
					return backingchange.PostgresReplicationWriterDrainGrant{
						Preflight:  preflight,
						Revision:   intent.IsolationRevision + 1,
						AdmittedAt: at,
						ExpiresAt:  at.Add(time.Second),
						Replay:     tt.replayed,
					}, nil
				},
			)
			if signals != tt.seen || (err == nil) != tt.acknowledge || observed.NoRemoteWriters != tt.acknowledge {
				t.Fatalf("writer drain returned %+v with %d commands: %v", observed, signals, err)
			}
		})
	}
}

func TestPostgresNativeReplicationWriterDrainSQLRefusesExpiredOrReplayedGrant(t *testing.T) {
	intent := postgresWriterDrainFixture(t)
	now := time.Now().UTC()
	grant := backingchange.PostgresReplicationWriterDrainGrant{
		Preflight: backingchange.PostgresReplicationWriterDrainPreflight{
			Intent: intent, Backends: []backingchange.PostgresReplicationWriterBackend{
				{PID: 4242, StartedAt: now.Add(-time.Minute).Truncate(time.Microsecond)},
			},
			NoLocalWriters: true, NoPreparedTransactions: true, NoLogicalWriters: true, ObservedAt: now.Add(-time.Second),
		},
		Revision: intent.IsolationRevision + 1, AdmittedAt: now, ExpiresAt: now.Add(12 * time.Second),
	}
	cases := []struct {
		name             string
		replay, tooLate  bool
		reply            string
		dispatch, accept bool
	}{
		{name: "fresh grant", reply: "t\n", dispatch: true, accept: true},
		{name: "database clock or census rejection", reply: "f\n", dispatch: true},
		{name: "window cannot fit a statement", tooLate: true},
		{name: "consumed grant", replay: true},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			candidate := grant
			candidate.Replay = tt.replay
			if tt.tooLate {
				candidate.ExpiresAt = now.Add(postgresReplicationSlotStatementTimeout / 2)
			}
			var called bool
			docker := runner.NewFake()
			docker.RunFunc = func(_ context.Context, cmd runner.RunCmdOpts) (runner.Result, error) {
				if called || !slices.Contains(cmd.Args, "--env=PGAPPNAME=gp_writer_drain_17") {
					t.Fatalf("expected one command under the admitted connection identity: %+v", cmd.Args)
				}
				called = true
				return runner.Result{Stdout: []byte(tt.reply)}, nil
			}
			err := terminatePostgresWriterDrainBackends(t.Context(), docker, strings.Repeat("a", 64), candidate)
			if called != tt.dispatch || (err == nil) != tt.accept {
				t.Fatalf("command called=%v, error=%v", called, err)
			}
		})
	}
}

func TestPostgresNativeReplicationDrainCensusFailsClosedOnNonRemoteWriters(t *testing.T) {
	for _, flags := range [][3]bool{{true, true, true}, {false, true, true}, {true, false, true}, {true, true, false}} {
		docker := runner.NewFake()
		docker.RunFunc = func(_ context.Context, _ runner.RunCmdOpts) (runner.Result, error) {
			text := func(value bool) string {
				if value {
					return "true"
				}
				return "false"
			}
			return runner.Result{Stdout: []byte(`{"Backends":[{"pid":42,"started_at":"2026-12-07T10:20:30.123456Z"}],` +
				`"NoLocalWriters":` + text(flags[0]) + `,"NoPreparedTransactions":` + text(flags[1]) + `,"NoLogicalWriters":` + text(flags[2]) + "}\n")}, nil
		}
		got, err := readPostgresWriterDrainCensus(t.Context(), docker, strings.Repeat("a", 64))
		if flags == [3]bool{true, true, true} {
			if err != nil || len(got.Backends) != 1 || got.Backends[0].PID != 42 ||
				got.Backends[0].StartedAt.Nanosecond() != 123456000 {
				t.Fatalf("exact remote backend was lost: %+v, %v", got, err)
			}
		} else if err == nil {
			t.Fatalf("undrainable writer class was allowed: %v", flags)
		}
	}
}

func postgresWriterDrainFixture(t *testing.T) backingchange.PostgresReplicationWriterDrainIntent {
	t.Helper()
	standby := postgresStandbyCreateFixture(t)
	scope := standby.Scope
	plan := scope.Plan
	effect := backingchange.Effect{Plan: scope.Attempt.Input, Sequence: 2, Step: backingchange.FenceOriginal,
		Target: scope.Source.Generation, After: plan.CandidateInput}
	pin := backingchange.PostgresReplicationRuntimePin{Target: scope.Source.Target, ConfigHash: scope.Source.ConfigHash,
		Storage: backingchange.PostgresStorageIdentity(scope.Source.Data)}
	intent := backingchange.PostgresReplicationWriterFenceIntent{
		Effect:           effect,
		FenceRevision:    20,
		VerifiedRevision: 19,
		Original:         pin,
		Standby:          backingchange.RuntimeGeneration{Runtime: plan.CandidateInput, VolumeID: plan.CandidateVolume},
		Binding: backingchange.PostgresReplicationWriterFenceBinding{Mode: plan.Mode, Authority: scope.Attempt.Input,
			Serving: backingchange.PostgresReplicationEndpoint{
				Network:    ids.New(ids.KindNetwork),
				NetworkID:  strings.Repeat("d", 64),
				EndpointID: strings.Repeat("e", 64),
				Address:    netip.MustParseAddr("10.55.1.2"),
			}},
		Private: backingchange.PostgresReplicationEndpoint{Network: standby.Network, NetworkID: standby.NetworkID,
			EndpointID: standby.SourceEndpointID, Address: standby.SourceAddress},
	}
	isolation := backingchange.PostgresReplicationWriterFenceObservation{Intent: intent, GrantRevision: 21,
		ServingAbsent: true, PrivateOnly: true, RestartDisabled: true, ObservedAt: time.Now().UTC()}
	proof, err := isolation.Reference()
	if err != nil {
		t.Fatal(err)
	}
	return backingchange.PostgresReplicationWriterDrainIntent{
		Fence:             intent,
		IsolationRevision: 22,
		IsolationEvidence: proof,
	}
}
