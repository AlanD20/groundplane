package composehelper

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
)

func TestPostgresProtectedSourceRoleRetirementKeepsExactRoleAndIsReadOnlyOnReplay(t *testing.T) {
	input, reload, original := postgresProtectedSourceRoleRetirementFixture(t)
	for _, test := range []struct {
		name       string
		prior      string
		readback   string
		replay     bool
		wantCalls  int
		wantAbsent bool
	}{
		{name: "lost drop response with proven absence", readback: "absent", wantCalls: 1, wantAbsent: true},
		{name: "prior disappearance with exact old OID idle", prior: "absent", wantAbsent: true},
		{name: "different OID remains held", prior: "substituted"},
		{name: "unmarked role remains held", prior: "unmarked"},
		{name: "active original role remains held", prior: "active"},
		{name: "previous OID sessions defeat absent readback", readback: "busy", wantCalls: 1},
		{name: "replay returns proven absence", prior: "absent", replay: true, wantAbsent: true},
		{name: "replay on unchanged role never drops", replay: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			grant := original
			grant.Replay = test.replay
			if err := grant.Validate(input.Scope.Attempt, input.Slot, input.Install, reload, grant.Actor); err != nil {
				t.Fatalf("invalid retirement fixture: %v", err)
			}
			calls := 0
			observe := func(context.Context) (PostgresReplicationSourceSQLRecoveryObservation, error) {
				mode := test.prior
				if calls != 0 {
					mode = test.readback
				}
				state := grant.Reloaded.Observation
				state.ObservedAt = grant.AdmittedAt.Add(time.Millisecond)
				if grant.Replay {
					state.ObservedAt = grant.ExpiresAt.Add(time.Millisecond)
				}
				switch mode {
				case "absent":
					state.RoleOID, state.RoleMarked, state.RoleRestricted = 0, false, false
				case "substituted":
					state.RoleOID++
				case "unmarked":
					state.RoleMarked = false
				case "active":
					state.RoleSessions = true
				case "busy":
					return PostgresReplicationSourceSQLRecoveryObservation{}, invalidReplicationProbe()
				}
				return state, nil
			}
			retired, err := retirePostgresReplicationProtectedSourceRole(
				t.Context(),
				input,
				reload,
				grant,
				grant.Actor,
				observe,
				func(ctx context.Context) error {
					calls++
					deadline, hasDeadline := ctx.Deadline()
					if !hasDeadline || deadline.After(grant.ExpiresAt) {
						t.Fatal("role retirement dispatch lacked its grant deadline")
					}
					return errors.New("Docker reply was lost")
				},
			)
			if calls != test.wantCalls || (err == nil) != test.wantAbsent ||
				test.wantAbsent &&
					(retired.PriorRoleOID != grant.Reloaded.Observation.RoleOID || retired.Observation.RoleOID != 0) {
				t.Fatalf("unexpected role retirement: calls=%d receipt=%+v err=%v", calls, retired, err)
			}
		})
	}
}

func postgresProtectedSourceRoleRetirementFixture(t *testing.T) (PostgresReplicationProtectedSourceReloadInput,
	backingchange.PostgresReplicationProtectedSourceReloadGrant, backingchange.PostgresReplicationProtectedSourceRoleRetirementGrant,
) {
	t.Helper()
	recovery := postgresReplicationSlotRecoveryFixture(t)
	input := PostgresReplicationProtectedSourceReloadInput{Scope: recovery.Spec.Scope, Slot: recovery.Slot.Receipt}
	at, now, actor := input.Slot.ObservedAt, time.Now().UTC(), recovery.Actor
	input.Slot.Inactive = true
	input.Scope.Attempt.Deadline = at.Add(15 * time.Second)
	input.Install = backingchange.PostgresReplicationProtectedSourceInstallGrant{MaterialRevision: 48, Revision: 49,
		MaterialEvidence: input.Scope.Attempt.Input, SourceConfig: input.Scope.Attempt.Input,
		AdmittedAt: at.Add(time.Second), ExpiresAt: at.Add(2 * time.Second)}
	observed := backingchange.PostgresReplicationSourceSQLRecoveryObservation{
		InstallRevision: input.Install.Revision, Source: input.Slot.Source, Role: input.Slot.Intent.Slot,
		ObservedAt: now.Add(-time.Second), ConfigLoadedAt: at.Add(2 * time.Second),
		DiskHBAParseOK: true, ProtectedTLS: true, RoleOID: 1000, RoleMarked: true, RoleRestricted: true,
	}
	active := func(inode uint64) backingchange.PostgresStorageIdentity {
		return backingchange.PostgresStorageIdentity{Device: 1, Inode: inode}
	}
	reload := backingchange.PostgresReplicationProtectedSourceReloadGrant{
		FilesRestored: backingchange.PostgresReplicationProtectedSourceFilesRestored{UndoRevision: 50, Actor: actor,
			ActiveHBA: active(1), ActiveAuto: active(2), Journal: active(3), ObservedAt: now.Add(-2 * time.Second)},
		FilesRestoredRevision: 51, FilesRestoredEvidence: input.Scope.Attempt.Input,
		Observation: observed, ObservationRevision: 52, ObservationEvidence: input.Scope.Attempt.Input,
		Actor: actor, Revision: 53, AdmittedAt: now, ExpiresAt: now.Add(2 * time.Second),
	}
	reload.FilesRestoredEvidence.SHA256 = strings.Repeat("c", 64)
	reload.ObservationEvidence.SHA256 = strings.Repeat("d", 64)
	observed.BaselineTLS, observed.ProtectedTLS = true, false
	observed.ObservedAt, observed.ConfigLoadedAt = now.Add(time.Second), now.Add(time.Millisecond)
	grant := backingchange.PostgresReplicationProtectedSourceRoleRetirementGrant{
		Reloaded: backingchange.PostgresReplicationProtectedSourceReloaded{
			GrantRevision: 53,
			Actor:         actor,
			Observation:   observed,
		},
		ReloadedRevision: 54, ReloadedEvidence: input.Scope.Attempt.Input,
		Actor: actor, Revision: 55, AdmittedAt: now.Add(3 * time.Second), ExpiresAt: now.Add(5 * time.Second),
	}
	grant.ReloadedEvidence.SHA256 = strings.Repeat("e", 64)
	return input, reload, grant
}
