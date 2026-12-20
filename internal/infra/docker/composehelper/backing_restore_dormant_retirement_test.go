package composehelper

import (
	"context"
	"errors"
	"slices"
	"testing"
)

func TestDormantPostgresRetirementRequiresEachExactAbsence(t *testing.T) {
	tests := []struct {
		name        string
		initial     dormantPostgresRetirementState
		foreign     bool
		neverStart  bool
		retained    bool
		wantActions []string
		wantErr     bool
	}{
		{name: "lost Docker replies reconciled by readback", initial: dormantPostgresRetirementState{true, true, true},
			neverStart: true, wantActions: []string{"verify", "container", "volume", "data", "data"}},
		{name: "already removed container", initial: dormantPostgresRetirementState{false, true, true},
			wantActions: []string{"volume", "data", "data"}},
		{name: "resume cleared bind", initial: dormantPostgresRetirementState{false, false, true},
			wantActions: []string{"data", "data"}},
		{name: "fully absent repeat"},
		{name: "untracked bind target", initial: dormantPostgresRetirementState{false, true, false}, wantErr: true},
		{name: "running candidate does not qualify", initial: dormantPostgresRetirementState{true, true, true},
			wantActions: []string{"verify"}, wantErr: true},
		{
			name:        "foreign writer after container removal",
			initial:     dormantPostgresRetirementState{true, true, true},
			neverStart:  true,
			foreign:     true,
			wantActions: []string{"verify", "container"},
			wantErr:     true,
		},
		{name: "unknown volume removal cannot delete files", initial: dormantPostgresRetirementState{false, true, true},
			retained: true, wantActions: []string{"volume"}, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			current := tt.initial
			var actions []string
			batches := 0
			err := retireDormantPostgresRestore(t.Context(), dormantPostgresRetirementEffects{
				inspect: func(context.Context) (dormantPostgresRetirementState, error) {
					if tt.foreign && !current.Container {
						return current, errors.New("foreign bind")
					}
					return current, nil
				},
				verify: func(context.Context) error {
					actions = append(actions, "verify")
					if !tt.neverStart {
						return errors.New("runtime was started")
					}
					return nil
				},
				removeContainer: func(context.Context) error {
					actions = append(actions, "container")
					current.Container = false
					return errors.New("Docker response lost")
				},
				removeVolume: func(context.Context) error {
					actions = append(actions, "volume")
					current.Volume = tt.retained
					return errors.New("Docker response lost")
				},
				removeDirectory: func(context.Context) (bool, error) {
					actions = append(actions, "data")
					batches++
					current.Directory = batches < 2
					return !current.Directory, nil
				},
			})
			if (err != nil) != tt.wantErr || !slices.Equal(actions, tt.wantActions) {
				t.Fatalf("cleanup actions %v, error %v", actions, err)
			}
		})
	}
}
