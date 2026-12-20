package composehelper

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

func TestPostgresReplicationStandbyCreateUsesOneFreshGrantAndPositiveReadback(t *testing.T) {
	input := postgresStandbyCreateFixture(t)
	preflight := backingchange.PostgresReplicationStandbyCreatePreflight{SourceReceiptRevision: 20}
	container := strings.Repeat("a", 64)
	for _, mode := range []string{"created", "lost grant", "replayed grant", "changed vacancy", "unknown bind", "late container", "replaced container"} {
		t.Run(mode, func(t *testing.T) {
			var events []string
			var grant backingchange.PostgresReplicationStandbyCreateGrant
			prepares, reads := 0, 0
			effects := postgresReplicationStandbyCreateEffects{
				prepare: func(context.Context) (runner.RunCmdOpts, error) {
					events = append(events, "check")
					prepares++
					if mode == "changed vacancy" && prepares == 2 {
						return runner.RunCmdOpts{}, errors.New("name no longer vacant")
					}
					return runner.RunCmdOpts{}, nil
				},
				bind: func(context.Context, backingchange.PostgresReplicationStandbyCreateGrant) error {
					events = append(events, "bind")
					if mode == "unknown bind" {
						return errors.New("could not reopen the admitted access volume")
					}
					return nil
				},
				dispatch: func(context.Context, runner.RunCmdOpts) { events = append(events, "create") },
				inspect: func(context.Context) (privatePostgresStandbyInspection, error) {
					events = append(events, "inspect")
					reads++
					current := privatePostgresStandbyInspection{Status: "created", ContainerID: container,
						CreatedAt: grant.AdmittedAt.Add(time.Nanosecond)}
					if mode == "late container" {
						current.CreatedAt = grant.ExpiresAt
					}
					if mode == "replaced container" && reads == 2 {
						current.ContainerID = strings.Repeat("b", 64)
					}
					return current, nil
				},
				confirm: func(_ context.Context, _ backingchange.PostgresReplicationStandbyCreateGrant, observed string) error {
					events = append(events, "confirm")
					if observed != container {
						return errors.New("observed image or mount changed")
					}
					return nil
				},
			}
			observe, err := runPostgresReplicationStandbyCreate(
				t.Context(),
				input,
				preflight,
				effects,
				func(_ context.Context, request backingchange.PostgresReplicationStandbyCreatePreflight) (backingchange.PostgresReplicationStandbyCreateGrant, error) {
					events = append(events, "admit")
					if mode == "lost grant" || !request.NameVacant || !request.AccessVolumeVacant ||
						request.ObservedAt.IsZero() {
						return grant, errors.New("no committed admission received")
					}
					grant = backingchange.PostgresReplicationStandbyCreateGrant{Preflight: request, Revision: 21,
						AdmittedAt: request.ObservedAt, ExpiresAt: request.ObservedAt.Add(10 * time.Second), Replay: mode == "replayed grant"}
					return grant, nil
				},
			)
			var want []string
			switch mode {
			case "created", "replaced container":
				want = []string{"check", "admit", "check", "bind", "create", "inspect", "confirm", "inspect"}
			case "late container":
				want = []string{"check", "admit", "check", "bind", "create", "inspect"}
			case "unknown bind":
				want = []string{"check", "admit", "check", "bind"}
			case "changed vacancy":
				want = []string{"check", "admit", "check"}
			default:
				want = []string{"check", "admit"}
			}
			if (err == nil) != (mode == "created") || !slices.Equal(events, want) ||
				err == nil &&
					(!observe.CreatedOnly || observe.GrantRevision != grant.Revision || observe.ContainerID != container) {
				t.Fatalf("unexpected effects or observation: %v, %v", events, err)
			}
		})
	}
}
