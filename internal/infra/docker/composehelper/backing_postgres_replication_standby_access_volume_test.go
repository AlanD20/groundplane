package composehelper

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/runner"
)

func TestPostgresReplicationAccessBindRequiresExactReadbackAfterLostReply(t *testing.T) {
	input := postgresStandbyCreateFixture(t)
	at := time.Now().UTC()
	volume := privatePostgresStandbyAccessVolume(input)
	stage := PostgresReplicationAccessStaging{
		Directory: "/backing/" + volume,
		Storage:   backingchange.PostgresStorageIdentity{Device: 1, Inode: 12},
	}
	placement := backingchange.PostgresReplicationStandbyPlacement{
		AccessVolume:  volume,
		AccessStorage: stage.Storage,
		StandbyConfig: input.Scope.Plan.CandidateInput,
	}
	grant := backingchange.PostgresReplicationStandbyCreateGrant{
		Preflight: backingchange.PostgresReplicationStandbyCreatePreflight{
			Placement: placement, SourceReceiptRevision: input.ProtectedAccessRevision, SourceReceiptEvidence: input.ProtectedAccess,
			NameVacant: true, AccessVolumeVacant: true, ObservedAt: at,
		},
		Revision:   15,
		AdmittedAt: at,
		ExpiresAt:  at.Add(time.Second),
	}
	for _, mode := range []string{"exact", "foreign grant", "occupied", "replay"} {
		t.Run(mode, func(t *testing.T) {
			authorized := grant
			authorized.Replay = mode == "replay"
			labels := postgresReplicationAccessVolumeLabels(input.Scope.Attempt.ID, grant)
			if mode == "foreign grant" {
				labels[postgresReplicationAccessGrantLabel] = "16"
			}
			docker := runner.NewFake()
			creates := 0
			docker.RunFunc = func(_ context.Context, cmd runner.RunCmdOpts) (runner.Result, error) {
				switch strings.Join(cmd.Args[:2], " ") {
				case "volume ls":
					if mode == "occupied" {
						return runner.Result{Stdout: []byte(volume + "\n")}, nil
					}
				case "container ls":
				case "volume create":
					creates++
					if !slices.Contains(cmd.Args, "device="+stage.Directory) ||
						!slices.Contains(
							cmd.Args,
							postgresReplicationAccessGrantLabel+"=15",
						) || cmd.Args[len(cmd.Args)-1] != volume {
						t.Fatalf("create did not bind the exact staged directory and grant: %v", cmd.Args)
					}
					return runner.Result{}, errors.New("lost Docker reply")
				case "volume inspect":
					body, err := json.Marshal(map[string]any{
						"Name": volume, "Driver": "local", "Scope": "local", "Labels": labels,
						"Options": map[string]string{"type": "none", "o": "bind", "device": stage.Directory},
					})
					return runner.Result{Stdout: body}, err
				default:
					t.Fatalf("unexpected Docker command: %v", cmd.Args)
				}
				return runner.Result{}, nil
			}
			err := createPostgresReplicationAccessVolume(t.Context(), docker, input, stage, authorized)
			wantCreate := 0
			if mode == "exact" || mode == "foreign grant" {
				wantCreate = 1
			}
			if (err == nil) != (mode == "exact") || creates != wantCreate {
				t.Fatalf("unexpected bind outcome: dispatched %d times, error %v", creates, err)
			}
		})
	}
}
