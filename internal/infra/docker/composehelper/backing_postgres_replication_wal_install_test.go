package composehelper

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
)

func TestPostgresReplicationWALInstallRequiresExactLoadedPolicy(t *testing.T) {
	for _, variant := range []struct {
		name             string
		replay           bool
		stale            bool
		fileBeforeReload bool
		substituted      bool
		wantPublish      int
		wantReload       int
		wantSuccess      bool
	}{
		{name: "lost reload response", wantPublish: 1, wantReload: 1, wantSuccess: true},
		{name: "stale source before publication", stale: true, wantPublish: 1},
		{name: "completed replay is read only", replay: true, wantSuccess: true},
		{name: "file without loaded policy", replay: true, fileBeforeReload: true},
		{name: "substituted file during replay", replay: true, substituted: true},
	} {
		t.Run(variant.name, func(t *testing.T) {
			now := time.Now().UTC()
			lineage := postgres16protocol.ReplicationIdentity{SystemID: "8615141", Timeline: 1, FlushLSN: "0/42"}
			grant := backingchange.PostgresReplicationWALInstallGrant{Replay: variant.replay, Revision: 7,
				AdmittedAt: now.Add(-time.Second), ExpiresAt: now.Add(5 * time.Second),
				Policy: backingchange.PostgresReplicationWALPolicyPreflight{
					Source:         lineage,
					ProposedLimit:  256 * postgresWALMiB,
					ConfigLoadedAt: now.Add(-time.Hour),
					NextAutoSHA256: strings.Repeat("a", 64),
				}}
			oldState := postgresReplicationWALPolicyState{
				Setting:        "-1",
				Source:         "default",
				ConfigLoadedAt: grant.Policy.ConfigLoadedAt,
			}
			if variant.stale {
				oldState.HasSlots = true
			}
			newState := postgresReplicationWALPolicyState{
				Setting:        "256",
				Source:         "configuration file",
				HasFilePolicy:  true,
				SourceFile:     postgresReplicationSourcePGData + "/postgresql.auto.conf",
				ConfigLoadedAt: now,
			}
			state := oldState
			if variant.replay && !variant.fileBeforeReload {
				state = newState
			}
			custody := PostgresReplicationWALFileCustody{
				State:     PostgresReplicationWALPublished,
				StagedAt:  now.Add(-time.Millisecond),
				PriorFile: backingchange.PostgresStorageIdentity{Device: 1, Inode: 2},
				NextFile:  backingchange.PostgresStorageIdentity{Device: 1, Inode: 3},
			}
			publishes, loads, reads := 0, 0, 0
			effects := postgresReplicationWALInstallEffects{
				attest: func(context.Context) error { return nil },
				state: func(context.Context) (postgresReplicationWALPolicyState, error) {
					return state, nil
				},
				lineage: func(context.Context) (postgres16protocol.ReplicationIdentity, error) {
					return lineage, nil
				},
				publish: func(ctx context.Context, confirm func(context.Context) error) (PostgresReplicationWALFileCustody, error) {
					publishes++
					return custody, confirm(ctx)
				},
				inspect: func(context.Context) (PostgresReplicationWALFileCustody, error) {
					reads++
					value := custody
					if variant.substituted && reads == 2 {
						value.PriorFile.Inode++
					}
					return value, nil
				},
				reload: func(context.Context) error {
					loads++
					state = newState
					return errors.New("reload response lost after server applied WAL policy")
				},
			}
			got, err := installPostgresReplicationWALPolicy(t.Context(), grant, effects)
			if (err == nil) != variant.wantSuccess || publishes != variant.wantPublish || loads != variant.wantReload {
				t.Fatalf("publish=%d, reload=%d, proof=%+v, err=%v", publishes, loads, got, err)
			}
			if variant.wantSuccess &&
				(got.PriorFile != custody.PriorFile || got.ActiveFile != custody.NextFile || got.Validate(grant) != nil) {
				t.Fatalf("receipt failed to bind exact retained and active inodes: %+v", got)
			}
		})
	}
}
