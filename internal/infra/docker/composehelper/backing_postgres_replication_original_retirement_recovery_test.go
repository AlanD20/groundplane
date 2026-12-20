package composehelper

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
)

func TestInterruptedPostgresOriginalRetirementNeverResendsSignal(t *testing.T) {
	now := time.Now().UTC()
	saved := executionplan.PostgresReplicationOriginalRetired{GrantRevision: 15, ExitedCleanly: true}
	for _, tt := range []struct {
		name                               string
		replay, expired, cancel, uncertain bool
		wantErr                            bool
		steps                              []string
	}{
		{name: "fresh stop", steps: []string{"confirm", "signal", "read"}},
		{name: "lost signal reply", uncertain: true, steps: []string{"confirm", "signal", "read"}},
		{name: "inherited live grant", replay: true, steps: []string{"read"}},
		{name: "inherited expired grant", replay: true, expired: true, steps: []string{"read"}},
		{name: "expired before confirmation", expired: true, wantErr: true},
		{name: "canceled during confirmation", cancel: true, wantErr: true, steps: []string{"confirm"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			grant := executionplan.PostgresReplicationOriginalRetirementGrant{
				Replay:    tt.replay,
				ExpiresAt: now.Add(time.Minute),
			}
			if tt.expired {
				grant.ExpiresAt = now.Add(-time.Second)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var steps []string
			got, err := applyInterruptedPostgresReplicationOriginalRetirement(
				ctx,
				grant,
				func(dispatch context.Context) error {
					steps = append(steps, "confirm")
					if deadline, ok := dispatch.Deadline(); !ok || !deadline.Equal(grant.ExpiresAt) {
						t.Fatalf("confirmation escaped grant deadline: %v", deadline)
					}
					if tt.cancel {
						cancel()
					}
					return nil
				},
				func(dispatch context.Context) error {
					steps = append(steps, "signal")
					if deadline, ok := dispatch.Deadline(); !ok || !deadline.Equal(grant.ExpiresAt) {
						t.Fatalf("signal escaped grant deadline: %v", deadline)
					}
					if tt.uncertain {
						return errors.New("Docker reply was lost")
					}
					return nil
				},
				func(context.Context) (executionplan.PostgresReplicationOriginalRetired, error) {
					steps = append(steps, "read")
					return saved, nil
				},
			)
			if !slices.Equal(steps, tt.steps) || (err != nil) != tt.wantErr || !tt.wantErr && got != saved {
				t.Fatalf("steps=%v proof=%+v error=%v", steps, got, err)
			}
		})
	}
}
