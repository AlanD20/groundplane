package composehelper

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/runner"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestPostgresNativeReplicationPromotionChecksNewTimelineWithoutRedispatch(t *testing.T) {
	probe, intent := privatePostgresPromotionFixture(t)
	parent := intent.Source
	for _, tt := range []struct {
		name        string
		replayed    bool
		oldLineage  bool
		lost        bool
		dispatches  int
		acknowledge bool
	}{
		{name: "lost command response and positive timeline", dispatches: 1, acknowledge: true},
		{name: "consumed admission never dispatches", replayed: true},
		{name: "same timeline cannot prove promotion", oldLineage: true, dispatches: 1},
		{name: "incomplete inspection cannot prove promotion", lost: true, dispatches: 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dispatches := 0
			effects := postgresPrivatePromotionEffects{
				replay: func(context.Context) (postgres16protocol.PhysicalReplay, error) {
					return probe.Verified.Observation.Replay, nil
				},
				inspect: func(context.Context) (postgresPrivatePromotionState, error) {
					if tt.lost {
						return postgresPrivatePromotionState{}, errors.New("connection ended during promotion")
					}
					return postgresPrivatePromotionState{}, nil
				},
				finish: func(context.Context) (postgres16protocol.ReplicationIdentity, uint32, string, error) {
					promoted := parent
					if !tt.oldLineage {
						promoted.Timeline++
					}
					return promoted, parent.Timeline, parent.FlushLSN, nil
				},
				dispatch: func(context.Context, backingchange.PostgresReplicationPrivatePromotionGrant) { dispatches++ },
			}
			observed, err := promotePostgresPrivateStandby(
				t.Context(),
				intent,
				effects,
				func(_ context.Context, p backingchange.PostgresReplicationPrivatePromotionPreflight) (backingchange.PostgresReplicationPrivatePromotionGrant, error) {
					now := time.Now().UTC()
					return backingchange.PostgresReplicationPrivatePromotionGrant{Preflight: p, Revision: 27,
						AdmittedAt: now, ExpiresAt: now.Add(time.Second), Replay: tt.replayed}, nil
				},
			)
			if dispatches != tt.dispatches || (err == nil) != tt.acknowledge || observed.PrivateOnly != tt.acknowledge {
				t.Fatalf("unexpected promotion result after %d commands: %+v %v", dispatches, observed, err)
			}
		})
	}
}

func privatePostgresPromotionFixture(
	t *testing.T,
) (PostgresReplicationCutoverProbe, backingchange.PostgresReplicationPrivatePromotionIntent) {
	t.Helper()
	probe := replicationPrivateStandbyFixture(t)
	parent := probe.Verified.SourceFloor
	standby, err := probe.Verified.Generation()
	if err != nil {
		t.Fatal(err)
	}
	ref := func(c string) workexecution.Input {
		return workexecution.Input{ID: probe.Cutover.Plan.ID, SHA256: strings.Repeat(c, 64)}
	}
	intent := backingchange.PostgresReplicationPrivatePromotionIntent{
		EnableRevision:    25,
		Standby:           probe.Verified,
		CutoffRevision:    21,
		ReplayRevision:    23,
		CutoffEvidence:    ref("a"),
		ReplayEvidence:    ref("b"),
		IsolationEvidence: ref("c"),
		Source:            parent,
		Effect: backingchange.Effect{
			Plan:     probe.Cutover.Plan,
			Sequence: 4,
			Step:     backingchange.EnableCandidate,
			Target:   standby,
			After:    ref("b"),
		},
	}
	return probe, intent
}

func TestPostgresPrivatePromotionSQLDispatchRequiresFreshBoundedGrant(t *testing.T) {
	probe, intent := privatePostgresPromotionFixture(t)
	now := time.Now().UTC()
	preflight := backingchange.PostgresReplicationPrivatePromotionPreflight{
		Intent: intent, Replay: probe.Verified.Observation.Replay, PrivateOnly: true, OriginalIsolated: true, ObservedAt: now,
	}
	for _, tt := range []struct {
		name   string
		start  time.Time
		expiry time.Time
		replay bool
		want   bool
	}{
		{name: "fresh", start: now, expiry: now.Add(12 * time.Second), want: true},
		{name: "live replay", start: now, expiry: now.Add(12 * time.Second), replay: true},
		{name: "expired", start: now.Add(-10 * time.Second), expiry: now.Add(-time.Second)},
		{name: "no time left for a statement", start: now, expiry: now.Add(time.Second)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			p := preflight
			p.ObservedAt = tt.start
			grant := backingchange.PostgresReplicationPrivatePromotionGrant{
				Preflight: p, Revision: 27, AdmittedAt: tt.start, ExpiresAt: tt.expiry, Replay: tt.replay,
			}
			called := false
			docker := runner.NewFake()
			docker.RunFunc = func(_ context.Context, opts runner.RunCmdOpts) (runner.Result, error) {
				if called || !slices.Contains(opts.Args, "--env=PGAPPNAME=gp_private_promote_1b") {
					t.Fatal("promotion did not use the single admitted SQL session")
				}
				called = true
				return runner.Result{}, nil
			}
			dispatchPostgresPrivatePromotion(t.Context(), docker, strings.Repeat("d", 64), grant)
			if called != tt.want {
				t.Fatalf("expected command dispatch=%v, got %v", tt.want, called)
			}
		})
	}
}

func TestPostgresNativeReplicationPromotionTimelineRequiresMonotonicParents(t *testing.T) {
	for _, tt := range []struct {
		history string
		ok      bool
	}{
		{"1\t0/20\told fork\n3\t0/40\tno recovery target specified\n", true},
		{"1\t0/20\told fork\n3\t0/40\ttruncated", false},
		{"2\t0/20\told fork\n2\t0/40\tduplicate parent\n", false},
		{"2\t0/40\told fork\n3\t0/20\tbackward WAL\n", false},
		{"1\t0/20\told fork\n5\t0/40\tself-reference\n", false},
	} {
		parent, fork, err := parsePostgresPromotionTimelineFork([]byte(tt.history), 5)
		if (err == nil) != tt.ok || tt.ok && (parent != 3 || fork != "0/40") {
			t.Errorf("unexpected history result %d %q %v for %q", parent, fork, err, tt.history)
		}
	}
}
