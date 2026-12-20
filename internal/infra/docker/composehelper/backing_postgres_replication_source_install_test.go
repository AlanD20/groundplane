package composehelper

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
)

func TestPostgresReplicationSourceInstallConsumesOneReload(t *testing.T) {
	input := postgresStandbyCreateFixture(t)
	at := time.Now().UTC().Add(-time.Second)
	installAt := at.Add(time.Millisecond)
	grant := backingchange.PostgresReplicationProtectedSourceInstallGrant{
		Revision:     20,
		SourceConfig: input.Scope.Attempt.Input,
		AdmittedAt:   at,
		ExpiresAt:    at.Add(time.Minute),
	}
	install := PostgresReplicationProtectedAccess{SourceConfig: grant.SourceConfig, AppliedRevision: grant.Revision}
	for _, mode := range []string{"lost reload reply", "lost role reply", "changed files", "expired before role", "existing role"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			var events []string
			record := func(event string) func(context.Context) error {
				return func(context.Context) error {
					events = append(events, event)
					return nil
				}
			}
			reads := 0
			effects := postgresReplicationSourceInstallEffects{
				attest:    record("attest"),
				preflight: record("preflight"),
				publish: func(context.Context) (time.Time, error) {
					events = append(events, "publish")
					return installAt, nil
				},
				confirm: func(_ context.Context, input PostgresReplicationProtectedAccess) error {
					events = append(events, "confirm")
					if !input.InstalledAt.Equal(installAt) || mode == "changed files" {
						return errors.New("protected configuration changed")
					}
					if mode == "expired before role" {
						cancel()
					}
					return nil
				},
				createRole: func(context.Context) error {
					events = append(events, "role")
					if mode == "lost role reply" {
						return errors.New("lost role transaction reply")
					}
					return nil
				},
				reload: func(context.Context) error {
					events = append(events, "reload")
					return errors.New("lost reload reply")
				},
				observe: func(_ context.Context, input PostgresReplicationProtectedAccess) (PostgresReplicationAccessObservation, error) {
					events = append(events, "observe")
					reads++
					if reads == 1 {
						return PostgresReplicationAccessObservation{}, errors.New("reload pending")
					}
					return PostgresReplicationAccessObservation{
						SourceConfig:    input.SourceConfig,
						AppliedRevision: input.AppliedRevision,
						ConfigLoadedAt:  input.InstalledAt.Add(time.Millisecond),
					}, nil
				},
			}
			if mode == "existing role" {
				effects.preflight = func(context.Context) error {
					events = append(events, "preflight")
					return errors.New("role already exists")
				}
			}
			_, err := runPostgresReplicationSourceInstall(ctx, install, grant, effects)
			var want []string
			switch mode {
			case "lost reload reply":
				want = []string{
					"attest",
					"preflight",
					"publish",
					"attest",
					"confirm",
					"role",
					"attest",
					"confirm",
					"reload",
					"observe",
					"observe",
				}
			case "lost role reply":
				want = []string{"attest", "preflight", "publish", "attest", "confirm", "role"}
			case "existing role":
				want = []string{"attest", "preflight"}
			default:
				want = []string{"attest", "preflight", "publish", "attest", "confirm"}
			}
			if !slices.Equal(events, want) || (err == nil) != (mode == "lost reload reply") {
				t.Fatalf("unexpected effects or settlement: %v, %v", events, err)
			}
		})
	}
}
