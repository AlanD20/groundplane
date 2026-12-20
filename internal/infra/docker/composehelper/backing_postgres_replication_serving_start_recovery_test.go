package composehelper

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
)

func TestPostgresServingStartRejectsExactOriginalSocketMountOverlap(t *testing.T) {
	candidate := dormantPostgresMount{Type: "volume", Name: "candidate-socket", Source: "/docker/volumes/new/_data",
		Destination: postgres16protocol.SocketDirectory, Writable: true}
	for _, tt := range []struct {
		name     string
		original dormantPostgresMount
		overlap  bool
	}{
		{name: "distinct socket storage", original: dormantPostgresMount{Type: "volume", Name: "old-socket", Source: "/docker/volumes/old/_data"}},
		{name: "same named Docker socket", original: dormantPostgresMount{Type: "volume", Name: "candidate-socket"}, overlap: true},
		{name: "raw bind of the candidate socket parent", original: dormantPostgresMount{Type: "bind", Source: "/docker/volumes/new"}, overlap: true},
		{name: "volume alias on candidate socket path", original: dormantPostgresMount{Type: "volume", Name: "old-alias", Source: candidate.Source}, overlap: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			err := verifyPostgresReplicationDistinctServingSocket(
				[]dormantPostgresMount{tt.original},
				[]dormantPostgresMount{candidate},
				candidate.Name,
			)
			if (err != nil) != tt.overlap ||
				tt.overlap && !strings.Contains(err.Error(), "share the candidate Unix socket mount") {
				t.Fatalf("unexpected socket overlap result: %v", err)
			}
		})
	}
}

func TestRecoverPostgresServingStartRequiresExactRunningBootWithoutReplayDispatch(t *testing.T) {
	now := time.Now().UTC()
	started := StartedPostgresRestore{StartedAt: now, Address: "10.51.0.3"}
	initial := postgres16protocol.ReplicationIdentity{SystemID: "82716354", Timeline: 4, FlushLSN: "0/70"}
	for _, tt := range []struct {
		name                             string
		replay, expiry, unready, noRoute bool
		timeline, regression             bool
		wantStart, want                  bool
	}{
		{name: "first grant starts once", wantStart: true, want: true},
		{name: "inherited grant only checks a running boot", replay: true, want: true},
		{name: "fresh expired grant never starts", expiry: true},
		{name: "inheritance cannot start a dormant container", replay: true, unready: true},
		{name: "Managed serving route advanced early", replay: true, noRoute: true},
		{name: "running timeline changed after readback", replay: true, timeline: true},
		{name: "second SQL identity floor regressed", replay: true, regression: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			grant := executionplan.PostgresReplicationServingStartGrant{
				ExpiresAt: now.Add(time.Minute),
				Replay:    tt.replay,
			}
			if tt.expiry || tt.replay {
				grant.ExpiresAt = now.Add(-time.Second)
			}
			var dispatched, observed bool
			effects := interruptedPostgresServingStartEffects{
				start: func(ctx context.Context) error {
					deadline, ok := ctx.Deadline()
					if dispatched || tt.replay || !ok || !deadline.Equal(grant.ExpiresAt) {
						t.Fatal("unexpected or unbounded Start effect")
					}
					dispatched = true
					return nil
				},
				read: func(context.Context) (StartedPostgresRestore, postgres16protocol.ReplicationIdentity, error) {
					observed = true
					if tt.unready {
						return StartedPostgresRestore{}, postgres16protocol.ReplicationIdentity{}, invalidReplicationProbe()
					}
					return started, initial, nil
				},
				confirmRunning: func(_ context.Context, runtime StartedPostgresRestore, floor postgres16protocol.ReplicationIdentity) (
					postgres16protocol.ReplicationIdentity, error,
				) {
					if !observed || runtime != started || floor != initial || tt.noRoute {
						return postgres16protocol.ReplicationIdentity{}, invalidReplicationProbe()
					}
					if tt.timeline {
						floor.Timeline++
					}
					floor.FlushLSN = "0/74"
					if tt.regression {
						floor.FlushLSN = "0/68"
					}
					return floor, nil
				},
			}
			actual, identity, err := recoverPostgresServingStart(t.Context(), grant, effects)
			if dispatched != tt.wantStart || (err == nil) != tt.want || tt.expiry && observed ||
				tt.want && (actual != started || identity.FlushLSN != "0/74") {
				t.Fatalf(
					"boot=%+v identity=%+v dispatched=%v observed=%v error=%v",
					actual,
					identity,
					dispatched,
					observed,
					err,
				)
			}
		})
	}
}
