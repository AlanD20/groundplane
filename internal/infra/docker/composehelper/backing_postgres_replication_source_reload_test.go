package composehelper

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

func TestPostgresProtectedSourceReloadRecovery(t *testing.T) {
	for _, tt := range []struct {
		name        string
		replay      bool
		beforeGrace bool
		late        bool
		beforeRetry bool
		history     bool
		stale       bool
		roleChanged bool
		wantCalls   int
		wantSuccess bool
	}{
		{name: "lost reply with confirmed reload", wantCalls: 1, wantSuccess: true},
		{name: "replay observes previous reload", replay: true, wantSuccess: true},
		{name: "replay observes baseline loaded after expiry", replay: true, late: true, wantSuccess: true},
		{name: "replay observes predecessor baseline before retry", replay: true, beforeRetry: true, history: true, wantSuccess: true},
		{name: "replay without a predecessor rejects baseline before admission", replay: true, beforeRetry: true},
		{name: "replay before expiry holds recovery", replay: true, beforeGrace: true},
		{name: "replay cannot infer reload from stale baseline", replay: true, stale: true},
		{name: "replay cannot accept replaced role", replay: true, roleChanged: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			recovery := postgresReplicationSlotRecoveryFixture(t)
			input := PostgresReplicationProtectedSourceReloadInput{
				Scope: recovery.Spec.Scope,
				Slot:  recovery.Slot.Receipt,
			}
			at := input.Slot.ObservedAt
			now := time.Now().UTC()
			actor := recovery.Actor
			input.Slot.Inactive = true
			input.Scope.Attempt.Deadline = at.Add(15 * time.Second)
			input.Install = backingchange.PostgresReplicationProtectedSourceInstallGrant{
				MaterialRevision: 48, Revision: 49, MaterialEvidence: input.Scope.Attempt.Input,
				SourceConfig: input.Scope.Attempt.Input, AdmittedAt: at.Add(time.Second), ExpiresAt: at.Add(2 * time.Second),
			}
			observation := backingchange.PostgresReplicationSourceSQLRecoveryObservation{
				InstallRevision: input.Install.Revision, Source: input.Slot.Source, Role: input.Slot.Intent.Slot,
				ObservedAt: now.Add(-time.Second), ConfigLoadedAt: at.Add(2 * time.Second),
				DiskHBAParseOK: true, ProtectedTLS: true, RoleOID: 1000, RoleMarked: true, RoleRestricted: true,
			}
			active := func(inode uint64) backingchange.PostgresStorageIdentity {
				return backingchange.PostgresStorageIdentity{Device: 1, Inode: inode}
			}
			grant := backingchange.PostgresReplicationProtectedSourceReloadGrant{
				FilesRestored: backingchange.PostgresReplicationProtectedSourceFilesRestored{
					UndoRevision: 50, Actor: actor, ActiveHBA: active(1), ActiveAuto: active(2), Journal: active(3),
					ObservedAt: now.Add(-2 * time.Second),
				},
				FilesRestoredRevision: 51, FilesRestoredEvidence: input.Scope.Attempt.Input,
				Observation: observation, ObservationRevision: 52, ObservationEvidence: input.Scope.Attempt.Input,
				Actor: actor, Revision: 53, AdmittedAt: now, ExpiresAt: now.Add(5 * time.Second), Replay: tt.replay,
			}
			grant.FilesRestoredEvidence.SHA256 = strings.Repeat("c", 64)
			grant.ObservationEvidence.SHA256 = strings.Repeat("d", 64)
			if tt.history {
				grant.RetryPredecessorRevision, grant.ObservationRevision, grant.Revision = 53, 54, 55
			}
			if err := grant.Validate(input.Scope.Attempt, input.Slot, input.Install, actor); err != nil {
				t.Fatalf("invalid reload fixture: %v", err)
			}
			calls := 0
			observe := func(context.Context) (PostgresReplicationSourceSQLRecoveryObservation, error) {
				state := observation
				if calls > 0 || tt.replay {
					state.BaselineTLS, state.ProtectedTLS = true, false
					state.ObservedAt = grant.AdmittedAt.Add(time.Second)
					if tt.replay && !tt.beforeGrace {
						state.ObservedAt = grant.ExpiresAt.Add(time.Second)
					}
					if !tt.stale {
						state.ConfigLoadedAt = grant.AdmittedAt.Add(time.Millisecond)
					}
					if tt.late {
						state.ConfigLoadedAt = grant.ExpiresAt.Add(time.Millisecond)
					}
					if tt.beforeRetry {
						state.ConfigLoadedAt = grant.AdmittedAt.Add(-time.Millisecond)
					}
					if tt.roleChanged {
						state.RoleOID++
					}
				}
				return state, nil
			}
			receipt, err := applyPostgresReplicationProtectedSourceRecoveryReload(
				t.Context(),
				input,
				grant,
				actor,
				observe,
				func(context.Context) error {
					calls++
					return errors.New("Docker reply was lost")
				},
			)
			if calls != tt.wantCalls || (err == nil) != tt.wantSuccess || err == nil && receipt.Recovered != tt.replay {
				t.Fatalf("unexpected reload recovery: calls=%d receipt=%+v err=%v", calls, receipt, err)
			}
			if err == nil && tt.beforeRetry && receipt.RecoveredFromRevision != grant.RetryPredecessorRevision {
				t.Fatalf("predecessor proof missed historical grant %d: %+v", grant.RetryPredecessorRevision, receipt)
			}
			expired := grant
			expired.Replay = true
			unapplied := backingchange.PostgresReplicationProtectedSourceReloadRecoveryObservation{
				GrantRevision: expired.Revision, Observation: observation,
			}
			if err := unapplied.Validate(input.Scope.Attempt, input.Slot, input.Install, expired, actor); err == nil {
				t.Fatal("unchanged state before expiry supports a second reload")
			}
			unapplied.Observation.ObservedAt = expired.ExpiresAt.Add(time.Second)
			if err := unapplied.Validate(input.Scope.Attempt, input.Slot, input.Install, expired, actor); err != nil {
				t.Fatalf("unchanged state after expiry did not support a new grant: %v", err)
			}
		})
	}
}

func TestPostgresProtectedSourceReloadDispatchRequiresLiveGrant(t *testing.T) {
	fixture := postgresReplicationSlotRecoveryFixture(t)
	now := time.Now().UTC()
	grant := backingchange.PostgresReplicationProtectedSourceReloadGrant{
		Revision: 53, AdmittedAt: now, ExpiresAt: now.Add(12 * time.Second),
		Observation: backingchange.PostgresReplicationSourceSQLRecoveryObservation{
			Source: fixture.Slot.Receipt.Source, Role: fixture.Slot.Receipt.Intent.Slot, ConfigLoadedAt: now.Add(-time.Minute),
		},
	}
	calls := 0
	commands := runner.NewFake()
	commands.RunFunc = func(_ context.Context, _ runner.RunCmdOpts) (runner.Result, error) {
		calls++
		return runner.Result{Stdout: []byte("t\n")}, nil
	}
	source := fixture.Spec.Scope.Source.Target.ContainerID
	if err := dispatchPostgresReplicationProtectedSourceReload(t.Context(), commands, source, grant); err != nil {
		t.Fatal(err)
	}
	replayed := grant
	replayed.Replay = true
	expired := grant
	expired.ExpiresAt = now.Add(time.Second)
	for _, invalid := range []backingchange.PostgresReplicationProtectedSourceReloadGrant{replayed, expired} {
		if err := dispatchPostgresReplicationProtectedSourceReload(t.Context(), commands, source, invalid); err == nil {
			t.Fatal("reload reached Docker without a fresh authority window")
		}
	}
	if calls != 1 {
		t.Fatalf("Docker executions = %d, want 1", calls)
	}
}
