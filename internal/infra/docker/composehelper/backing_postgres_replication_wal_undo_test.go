package composehelper

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestPostgresReplicationWALUndoVerifiesLoadedDefaultBeforeReclaim(t *testing.T) {
	for _, trial := range []struct {
		name               string
		custody            backingchange.PostgresReplicationWALFileState
		bounded, replay    bool
		complete, conflict bool
		exchanges, reloads int
		reclaims           int
		success            bool
	}{
		{name: "lost reload response", custody: backingchange.PostgresReplicationWALPublished, bounded: true,
			exchanges: 1, reloads: 1, reclaims: 1, success: true},
		{name: "not yet loaded", custody: backingchange.PostgresReplicationWALPublished, exchanges: 1, reclaims: 1, success: true},
		{name: "staged", custody: backingchange.PostgresReplicationWALStaged, reclaims: 1, success: true},
		{name: "untouched", custody: backingchange.PostgresReplicationWALOriginal, complete: true, success: true},
		{name: "replay verifies reclaimed journal", custody: backingchange.PostgresReplicationWALPublished, bounded: true,
			replay: true, complete: true, success: true},
		{name: "replay finishes exact journal", custody: backingchange.PostgresReplicationWALPublished, bounded: true,
			replay: true, reclaims: 1, success: true},
		{name: "replay cannot reload old setting", custody: backingchange.PostgresReplicationWALPublished, bounded: true,
			replay: true, conflict: true},
		{name: "changed policy before exchange", custody: backingchange.PostgresReplicationWALPublished, conflict: true},
	} {
		t.Run(trial.name, func(t *testing.T) {
			now := time.Now().UTC()
			lineage := postgres16protocol.ReplicationIdentity{SystemID: "8615141", Timeline: 1, FlushLSN: "0/42"}
			install := backingchange.PostgresReplicationWALInstallGrant{Revision: 7,
				Policy: backingchange.PostgresReplicationWALPolicyPreflight{
					Source:         lineage,
					ProposedLimit:  256 * postgresWALMiB,
					ConfigLoadedAt: now.Add(-time.Hour),
				}}
			actor := workexecution.Identity{Generation: 3}
			staged := backingchange.PostgresReplicationWALFileCustody{
				State:     trial.custody,
				StagedAt:  now.Add(-time.Minute),
				PriorFile: backingchange.PostgresStorageIdentity{Device: 1, Inode: 2},
				NextFile:  backingchange.PostgresStorageIdentity{Device: 1, Inode: 3},
			}
			original := postgresReplicationWALPolicyState{
				Setting:        "-1",
				Source:         "default",
				ConfigLoadedAt: install.Policy.ConfigLoadedAt,
			}
			state := original
			state.HasFilePolicy = trial.custody == backingchange.PostgresReplicationWALPublished
			limit := int64(-1)
			if trial.bounded {
				state.Setting, state.Source = "256", "configuration file"
				state.SourceFile = postgresReplicationSourcePGData + "/postgresql.auto.conf"
				state.ConfigLoadedAt = now.Add(-time.Second)
				limit = install.Policy.ProposedLimit
			}
			undo := backingchange.PostgresReplicationWALUndoGrant{
				Revision: 12, AdmittedAt: now.Add(-time.Millisecond), ExpiresAt: now.Add(time.Second), Replay: trial.replay,
				Observation: backingchange.PostgresReplicationWALRecoveryObservation{
					Custody:        staged,
					ActiveLimit:    limit,
					Source:         lineage,
					ConfigLoadedAt: state.ConfigLoadedAt,
				},
			}
			exchanged := trial.custody != backingchange.PostgresReplicationWALPublished
			if trial.replay {
				undo.AdmittedAt, undo.ExpiresAt = now.Add(-500*time.Millisecond), now.Add(-time.Millisecond)
				exchanged = true
				state.HasFilePolicy = false
				if !trial.conflict {
					state = original
					state.ConfigLoadedAt = now
				}
			}
			if !trial.replay && trial.conflict {
				state.HasSlots = true
			}
			reclaimed := trial.complete
			exchanges, reloads, reclaims := 0, 0, 0
			effects := postgresReplicationWALUndoEffects{
				postgresReplicationWALRecoveryRead: postgresReplicationWALRecoveryRead{
					attest:  func(context.Context) error { return nil },
					inspect: func(context.Context) (PostgresReplicationWALFileCustody, error) { return staged, nil },
					state:   func(context.Context) (postgresReplicationWALPolicyState, error) { return state, nil },
					lineage: func(context.Context) (postgres16protocol.ReplicationIdentity, error) { return lineage, nil },
				},
				restore: func(ctx context.Context, confirm func(context.Context) error) error {
					exchanges++
					if err := confirm(ctx); err != nil {
						return err
					}
					exchanged, state.HasFilePolicy = true, false
					return nil
				},
				original: func() (bool, error) {
					if !exchanged {
						return false, errors.New("original inode still retained")
					}
					return reclaimed, nil
				},
				reload: func(context.Context) error {
					reloads++
					state = original
					state.ConfigLoadedAt = now
					return errors.New("reload reply lost")
				},
				reclaim: func(ctx context.Context, confirm func(context.Context) error) error {
					reclaims++
					if err := confirm(ctx); err != nil {
						return err
					}
					reclaimed = true
					return nil
				},
			}
			result, err := undoInterruptedPostgresReplicationWAL(t.Context(), install, undo, actor, effects)
			if (err == nil) != trial.success || exchanges != trial.exchanges || reloads != trial.reloads ||
				reclaims != trial.reclaims {
				t.Fatalf(
					"exchange=%d reload=%d reclaim=%d receipt=%+v err=%v",
					exchanges,
					reloads,
					reclaims,
					result,
					err,
				)
			}
			if trial.success && (result.ActiveFile != staged.PriorFile || result.Actor != actor || !reclaimed) {
				t.Fatalf("undo did not seal exact restored custody: %+v", result)
			}
		})
	}
}
