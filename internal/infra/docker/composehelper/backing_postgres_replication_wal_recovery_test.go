package composehelper

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
)

func TestInterruptedPostgresReplicationWALObservationRequiresStableFileAndLivePolicy(t *testing.T) {
	now := time.Now().UTC()
	lineage := postgres16protocol.ReplicationIdentity{SystemID: "8615141", Timeline: 1, FlushLSN: "0/42"}
	grant := backingchange.PostgresReplicationWALInstallGrant{
		Revision: 7,
		Policy: backingchange.PostgresReplicationWALPolicyPreflight{
			Source: lineage, ProposedLimit: 256 * postgresWALMiB, ConfigLoadedAt: now.Add(-time.Hour),
		},
	}
	original := PostgresReplicationWALFileCustody{
		State: PostgresReplicationWALOriginal, PriorFile: backingchange.PostgresStorageIdentity{Device: 1, Inode: 2},
	}
	staged := original
	staged.State, staged.StagedAt = PostgresReplicationWALStaged, now.Add(-time.Second)
	staged.NextFile = backingchange.PostgresStorageIdentity{Device: 1, Inode: 3}
	published := staged
	published.State = PostgresReplicationWALPublished
	oldState := postgresReplicationWALPolicyState{
		Setting:        "-1",
		Source:         "default",
		ConfigLoadedAt: grant.Policy.ConfigLoadedAt,
	}
	pending := oldState
	pending.HasFilePolicy = true
	loaded := postgresReplicationWALPolicyState{Setting: "256", Source: "configuration file", HasFilePolicy: true,
		SourceFile: postgresReplicationSourcePGData + "/postgresql.auto.conf", ConfigLoadedAt: now}
	withSlot, foreignFile, conflictingFile, foreignLimit, oldLoad := loaded, loaded, loaded, loaded, loaded
	withSlot.HasSlots = true
	foreignFile.SourceFile = postgresReplicationSourcePGData + "/postgresql.conf"
	conflictingFile.HasForeignFilePolicy = true
	foreignLimit.Setting = "255"
	oldLoad.ConfigLoadedAt = staged.StagedAt.Add(-time.Second)
	for _, trial := range []struct {
		name        string
		custody     PostgresReplicationWALFileCustody
		state       postgresReplicationWALPolicyState
		wantLimit   int64
		changeFile  bool
		changeState bool
		loseClaim   bool
		historyFork bool
	}{
		{name: "unchanged original", custody: original, state: oldState, wantLimit: -1},
		{name: "staged replacement", custody: staged, state: oldState, wantLimit: -1},
		{name: "file published before reload", custody: published, state: pending, wantLimit: -1},
		{name: "exact applied replacement", custody: published, state: loaded, wantLimit: grant.Policy.ProposedLimit},
		{name: "published setting without file entry", custody: published, state: oldState},
		{name: "file policy with no matching publication", custody: staged, state: pending},
		{name: "loaded setting with old file", custody: original, state: loaded},
		{name: "another slot exists", custody: published, state: withSlot},
		{name: "different sourced config file", custody: published, state: foreignFile},
		{name: "operator file introduces a WAL setting", custody: published, state: conflictingFile},
		{name: "different loaded limit", custody: published, state: foreignLimit},
		{name: "load predates staged journal", custody: published, state: oldLoad},
		{name: "file changes while reading", custody: published, state: loaded, changeFile: true},
		{name: "reload while reading", custody: published, state: pending, changeState: true},
		{name: "ownership lost while reading", custody: staged, state: oldState, loseClaim: true},
		{name: "another timeline", custody: published, state: loaded, historyFork: true},
	} {
		t.Run(trial.name, func(t *testing.T) {
			attestations, reads, inspections := 0, 0, 0
			effects := postgresReplicationWALRecoveryRead{
				attest: func(context.Context) error {
					attestations++
					if trial.loseClaim && attestations == 2 {
						return errors.New("replacement lost Work claim")
					}
					return nil
				},
				inspect: func(context.Context) (PostgresReplicationWALFileCustody, error) {
					inspections++
					got := trial.custody
					if trial.changeFile && inspections == 2 {
						got.PriorFile.Inode++
					}
					return got, nil
				},
				state: func(context.Context) (postgresReplicationWALPolicyState, error) {
					reads++
					if trial.changeState && reads == 2 {
						return loaded, nil
					}
					return trial.state, nil
				},
				lineage: func(context.Context) (postgres16protocol.ReplicationIdentity, error) {
					got := lineage
					if trial.historyFork {
						got.Timeline++
					}
					return got, nil
				},
			}
			got, err := observeInterruptedPostgresReplicationWAL(t.Context(), grant, effects)
			if trial.wantLimit == 0 {
				if err == nil || got != (backingchange.PostgresReplicationWALRecoveryObservation{}) {
					t.Fatalf("unsafe observation escaped: %+v, %v", got, err)
				}
				return
			}
			if err != nil || got.ActiveLimit != trial.wantLimit || got.Custody != trial.custody ||
				got.Source != lineage || got.InstallRevision != grant.Revision || !got.ConfigLoadedAt.Equal(trial.state.ConfigLoadedAt) ||
				attestations != 2 || reads != 2 || inspections != 2 {
				t.Fatalf("unexpected observation: %+v, %v", got, err)
			}
		})
	}
}
