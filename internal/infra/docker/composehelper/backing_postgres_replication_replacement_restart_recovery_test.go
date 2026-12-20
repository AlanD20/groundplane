package composehelper

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
)

func TestInterruptedPostgresReplacementRestartDistinguishesPendingFromUnverified(t *testing.T) {
	unverified := errors.New("retained original or serving boot changed")
	for _, tt := range []struct {
		name                string
		policy              backingchange.RestartPolicy
		readbackErr         error
		replay              bool
		wantReadback        bool
		wantVerifiedPending bool
	}{
		{name: "verified old policy", policy: backingchange.RestartPolicy{Name: "no"}, replay: true,
			wantReadback: true, wantVerifiedPending: true},
		{name: "old policy on different boot", policy: backingchange.RestartPolicy{Name: "no"}, replay: true,
			readbackErr: unverified, wantReadback: true},
		{name: "desired policy on different boot", policy: backingchange.RestartPolicy{Name: "unless-stopped"}, replay: true,
			readbackErr: unverified, wantReadback: true},
		{name: "foreign policy", policy: backingchange.RestartPolicy{Name: "always"}, replay: true},
		{name: "invalid retry count", policy: backingchange.RestartPolicy{Name: "no", MaximumRetryCount: 2}, replay: true},
		{name: "fresh grant cannot enter the replay reader", policy: backingchange.RestartPolicy{Name: "no"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			readPolicy, readback := false, false
			grant := executionplan.PostgresReplicationReplacementRestartGrant{Replay: tt.replay,
				Policy: backingchange.RestartPolicy{Name: "unless-stopped"}, ExpiresAt: time.Now().Add(-time.Minute)}
			got, err := readInterruptedPostgresReplicationReplacementRestart(
				t.Context(),
				grant,
				func(context.Context) (backingchange.RestartPolicy, error) {
					readPolicy = true
					return tt.policy, nil
				},
				func(_ context.Context, policy backingchange.RestartPolicy) (executionplan.PostgresServingObservation, error) {
					readback = true
					if policy != tt.policy {
						t.Fatalf("checked policy %v instead of observed policy %v", policy, tt.policy)
					}
					return executionplan.PostgresServingObservation{}, tt.readbackErr
				},
			)
			if got != (executionplan.PostgresReplicationReplacementRestarted{}) || err == nil ||
				readPolicy != tt.replay || readback != tt.wantReadback ||
				(tt.readbackErr != nil && !errors.Is(err, tt.readbackErr)) ||
				strings.Contains(err.Error(), "still has restart disabled") != tt.wantVerifiedPending {
				t.Fatalf("readPolicy=%t readback=%t result=%+v error=%v", readPolicy, readback, got, err)
			}
		})
	}
}
