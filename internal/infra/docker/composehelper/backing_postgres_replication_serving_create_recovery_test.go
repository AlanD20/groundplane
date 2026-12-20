package composehelper

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
)

func TestRecoverPostgresServingCreateObservesOnlyExactDormantCandidate(t *testing.T) {
	now := time.Now().UTC()
	containerID := strings.Repeat("a", 64)
	for _, tt := range []struct {
		name                              string
		replay, existing, changed, sealed bool
		wantCreate, want                  bool
	}{
		{name: "first grant creates one candidate", wantCreate: true, want: true},
		{name: "first grant refuses someone else's prior create", existing: true},
		{name: "inherited grant only reads back its dormant container", replay: true, existing: true, want: true},
		{name: "inherited grant never creates a missing container", replay: true},
		{name: "candidate changed after custody read", replay: true, existing: true, changed: true},
		{name: "vacancy without storage authority cannot create", sealed: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			grant := executionplan.PostgresReplicationServingCreateGrant{
				ExpiresAt: now.Add(time.Minute),
				Replay:    tt.replay,
			}
			created, inspected := false, 0
			effects := interruptedPostgresServingCreateEffects{
				list: func(context.Context) ([]string, error) {
					if tt.existing || created {
						return []string{containerID}, nil
					}
					return nil, nil
				},
				attest: func(_ context.Context, id string) error {
					if tt.sealed {
						return invalidReplicationProbe()
					}
					if id != "" && (id != containerID || inspected != 1) {
						t.Fatal("allowed a data consumer before verifying the exact dormant container")
					}
					return nil
				},
				create: func(ctx context.Context) ([]string, error) {
					deadline, ok := ctx.Deadline()
					if grant.Replay || created || !ok || !deadline.Equal(grant.ExpiresAt) {
						t.Fatal("unexpected or unbounded Create")
					}
					created = true
					return []string{containerID}, nil
				},
				inspect: func(_ context.Context, id string) (time.Time, error) {
					if id != containerID {
						t.Fatal("inspected a different container")
					}
					inspected++
					if tt.changed && inspected == 2 {
						return now.Add(time.Second), nil
					}
					return now, nil
				},
			}
			id, at, err := recoverPostgresServingCreate(t.Context(), grant, effects)
			if (err == nil) != tt.want || created != tt.wantCreate ||
				tt.want && (id != containerID || !at.Equal(now) || inspected != 2) {
				t.Fatalf("id=%q created=%v inspected=%d error=%v", id, created, inspected, err)
			}
		})
	}
}
