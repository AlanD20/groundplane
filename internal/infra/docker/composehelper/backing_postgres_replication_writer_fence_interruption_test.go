package composehelper

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
)

func TestInterruptedPostgresWriterFenceRequiresExactTopology(t *testing.T) {
	cases := []struct {
		name             string
		grant, isolation int64
		physical         postgresWriterFenceState
		want             backingchange.PostgresReplicationWriterFenceRecoveryState
		checked          []postgresWriterFenceState
	}{
		{
			name: "no grant and original attachment unchanged", physical: postgresWriterAttached,
			want: backingchange.PostgresReplicationWriterAttached, checked: []postgresWriterFenceState{postgresWriterAttached},
		},
		{
			name: "no grant and unexpected isolation", physical: postgresWriterPrivateRestartDisabled,
			checked: []postgresWriterFenceState{postgresWriterAttached},
		},
		{
			name: "restart disabled before disconnect", grant: 10, physical: postgresWriterAttachedRestartDisabled,
			want:    backingchange.PostgresReplicationWriterRestartDisabled,
			checked: []postgresWriterFenceState{postgresWriterAttached, postgresWriterAttachedRestartDisabled},
		},
		{
			name: "disconnect receipt lost", grant: 10, physical: postgresWriterPrivateRestartDisabled,
			want: backingchange.PostgresReplicationWriterIsolated, checked: []postgresWriterFenceState{
				postgresWriterAttached, postgresWriterAttachedRestartDisabled, postgresWriterPrivateRestartDisabled,
			},
		},
		{
			name: "attachment conflicts with accepted isolation", grant: 10, isolation: 11, physical: postgresWriterAttached,
			checked: []postgresWriterFenceState{postgresWriterPrivateRestartDisabled},
		},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			var checked []postgresWriterFenceState
			input := PostgresReplicationWriterFenceInterruptionInput{
				Grant: backingchange.PostgresReplicationWriterFenceGrant{
					Revision: tt.grant,
				}, IsolationRevision: tt.isolation,
			}
			physical, state, err := classifyInterruptedPostgresWriterFenceTopology(t.Context(), input,
				func(_ context.Context, requested postgresWriterFenceState) error {
					checked = append(checked, requested)
					if requested != tt.physical {
						return errors.New("observed topology differs")
					}
					return nil
				})
			if (err == nil) != (tt.want != "") || (err == nil && (physical != tt.physical || state != tt.want)) ||
				!slices.Equal(checked, tt.checked) {
				t.Fatalf("classified physical=%v state=%q checked=%v err=%v", physical, state, checked, err)
			}
		})
	}
}
