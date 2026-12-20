package composehelper

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
)

func TestInterruptedPostgresWriterFenceDispatchRequiresTerminalRestartUpdate(t *testing.T) {
	attached := backingchange.PostgresReplicationWriterAttached
	isolated := backingchange.PostgresReplicationWriterIsolated
	uncertain := errors.New("Docker did not confirm the command")
	for _, tt := range []struct {
		name                               string
		replay, expired, disabled, changed bool
		updateErr, disconnectErr           error
		observed                           backingchange.PostgresReplicationWriterFenceRecoveryState
		want                               []string
	}{
		{name: "active restart policy", observed: isolated, want: []string{"attached", "disable", "disabled", "disconnect", "read"}},
		{name: "restart disabled by original policy", disabled: true, observed: isolated,
			want: []string{"attached", "disabled", "disconnect", "read"}},
		{name: "restart update uncertain", updateErr: uncertain, want: []string{"attached", "disable"}},
		{name: "source membership changed", changed: true, want: []string{"attached", "disable", "disabled"}},
		{name: "disconnect reply lost, absence proven", disconnectErr: uncertain, observed: isolated,
			want: []string{"attached", "disable", "disabled", "disconnect", "read"}},
		{name: "disconnect reply lost, original remains attached", disconnectErr: uncertain, observed: attached,
			want: []string{"attached", "disable", "disabled", "disconnect", "read"}},
		{name: "inherited grant", replay: true},
		{name: "expired grant", expired: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			grant := backingchange.PostgresReplicationWriterFenceGrant{
				Replay:    tt.replay,
				ExpiresAt: time.Now().Add(time.Minute),
			}
			if tt.expired {
				grant.ExpiresAt = time.Now().Add(-time.Second)
			}
			var steps []string
			policy := backingchange.RestartPolicy{Name: "unless-stopped"}
			if tt.disabled {
				policy.Name = "no"
			}
			checkDeadline := func(ctx context.Context) {
				if deadline, ok := ctx.Deadline(); !ok || !deadline.Equal(grant.ExpiresAt) {
					t.Fatalf("effect escaped grant deadline: %v", deadline)
				}
			}
			observed, err := dispatchInterruptedPostgresWriterFence(
				t.Context(), grant, policy, interruptedPostgresWriterFenceDispatch{
					inspect: func(ctx context.Context, state postgresWriterFenceState) error {
						checkDeadline(ctx)
						if state == postgresWriterAttached {
							steps = append(steps, "attached")
							return nil
						}
						if state != postgresWriterAttachedRestartDisabled {
							t.Fatalf("unexpected topology check: %v", state)
						}
						steps = append(steps, "disabled")
						if tt.changed {
							return uncertain
						}
						return nil
					},
					disableRestart: func(ctx context.Context) error {
						checkDeadline(ctx)
						steps = append(steps, "disable")
						return tt.updateErr
					},
					disconnect: func(ctx context.Context) error {
						checkDeadline(ctx)
						steps = append(steps, "disconnect")
						return tt.disconnectErr
					},
					observe: func(context.Context) (backingchange.PostgresReplicationWriterFenceRecoveryObservation, error) {
						steps = append(steps, "read")
						return backingchange.PostgresReplicationWriterFenceRecoveryObservation{State: tt.observed}, nil
					},
				},
			)
			if !slices.Equal(steps, tt.want) || (err == nil) != (tt.observed == isolated) ||
				err == nil && observed.State != isolated {
				t.Fatalf("steps=%v observation=%+v error=%v", steps, observed, err)
			}
		})
	}
}
