package composehelper

import (
	"context"
	"crypto/sha256"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
)

func TestInterruptedPostgresPrivateShutdownRecoversOnlyExactCleanExit(t *testing.T) {
	probe, intent := privatePostgresPromotionFixture(t)
	now := time.Now().UTC()
	deadline := now.Add(-time.Minute)
	promoted := intent.Source
	promoted.Timeline++
	promotion := backingchange.PostgresReplicationPrivatePromotionObservation{
		GrantRevision: 27, Intent: intent, Promoted: promoted, ParentTimeline: intent.Source.Timeline, ForkLSN: intent.Source.FlushLSN,
		PrivateOnly: true, OriginalIsolated: true, ObservedAt: deadline.Add(-30 * time.Second),
	}
	for _, tt := range []struct {
		name          string
		replay, live  bool
		lost, changed bool
		regressed     bool
		wantSignals   int
		want          bool
	}{
		{name: "first grant signals once", live: true, wantSignals: 1, want: true},
		{name: "expired grant reopens clean checkpoint without signaling", replay: true, want: true},
		{name: "expired grant without a proven exit holds", replay: true, lost: true},
		{name: "mount or boot changed after reading control", replay: true, changed: true},
		{name: "wrong promoted checkpoint timeline", replay: true, regressed: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			admitted := now.Add(-12 * time.Second)
			if tt.live {
				admitted = now.Add(-2 * time.Second)
			}
			grant := backingchange.PostgresReplicationPrivateShutdownGrant{
				Promotion: promotion, PromotionRevision: 28, Revision: 31,
				AdmittedAt: admitted, ExpiresAt: admitted.Add(10 * time.Second), Replay: tt.replay,
			}
			if !validInterruptedPostgresPrivateShutdownGrant(grant, intent, deadline, now) {
				t.Fatal("test case has invalid grant")
			}
			stopped := privatePostgresStandbyInspection{
				ContainerID: probe.Standby.ContainerID, StartedAt: probe.Verified.Observation.StartedAt,
				FinishedAt: admitted.Add(time.Second),
			}
			var preflights, signals, custody, reads int
			effects := interruptedPostgresPrivateShutdownEffects{
				beforeSignal: func(ctx context.Context) error {
					preflights++
					bound, ok := ctx.Deadline()
					if !ok || !bound.Equal(grant.ExpiresAt) {
						t.Fatal("SIGINT was not bound to the exact grant deadline")
					}
					return nil
				},
				signal: func(context.Context) { signals++ },
				wait: func(context.Context) (privatePostgresStandbyInspection, error) {
					if tt.lost {
						return privatePostgresStandbyInspection{}, invalidReplicationProbe()
					}
					return stopped, nil
				},
				attest: func(_ context.Context, current privatePostgresStandbyInspection) error {
					custody++
					if current != stopped || tt.changed && custody == 2 {
						return invalidReplicationProbe()
					}
					return nil
				},
				control: func(context.Context) (postgres16protocol.ReplicationIdentity, [sha256.Size]byte, error) {
					reads++
					if custody != 1 {
						t.Fatal("read control outside exact stopped boot custody")
					}
					identity := promoted
					if tt.regressed {
						identity.Timeline--
					}
					return identity, sha256.Sum256([]byte("clean exact checkpoint")), nil
				},
			}
			report, err := readInterruptedPostgresPrivateShutdown(t.Context(), grant, effects)
			if (err == nil) != tt.want || signals != tt.wantSignals || preflights != tt.wantSignals {
				t.Fatalf("report=%+v signals=%d preflights=%d error=%v", report, signals, preflights, err)
			}
			if tt.want && (custody != 2 || reads != 1 || report.Validate(grant) != nil) {
				t.Fatal("clean shutdown checkpoint did not survive both custody checks")
			}
		})
	}
}
