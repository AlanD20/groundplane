package pginstancebackup

import (
	"context"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
)

func TestPromotedReplicationTransferReplayRequiresPreviouslyAdoptedInode(t *testing.T) {
	for _, tt := range []struct {
		name             string
		initial          RestoreCandidateTransferState
		replay, wantSync bool
		wantMove, want   bool
	}{
		{name: "inherited grant refuses private inode", initial: RestoreCandidateTransferPrivate, replay: true},
		{name: "inherited grant verifies previously adopted inode", initial: RestoreCandidateTransferAdopted, replay: true, want: true, wantSync: true},
		{name: "fresh grant moves the private inode once", initial: RestoreCandidateTransferPrivate, wantMove: true, want: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			grant := backingchange.PostgresReplicationStorageTransferGrant{
				Replay:    tt.replay,
				ExpiresAt: time.Now().Add(time.Minute),
			}
			state := tt.initial
			read := func(_ context.Context, expected RestoreCandidateTransferState) error {
				if state != expected {
					return restoreTargetConflict()
				}
				return nil
			}
			var moved, synced bool
			err := applyPromotedReplicationTransfer(t.Context(), grant, read, read,
				func(ctx context.Context, verify func(context.Context) error) error {
					if moved || grant.Replay {
						t.Fatal("storage publication repeated or ran under a replay")
					}
					if err := verify(ctx); err != nil {
						return err
					}
					state, moved = RestoreCandidateTransferAdopted, true
					return nil
				},
				func(context.Context) error {
					if state != RestoreCandidateTransferAdopted {
						t.Fatal("readback has no committed inode to synchronize")
					}
					synced = true
					return nil
				},
			)
			if (err == nil) != tt.want || moved != tt.wantMove || synced != tt.wantSync ||
				!tt.want && state != tt.initial {
				t.Fatalf("state=%s moved=%v synced=%v err=%v", state, moved, synced, err)
			}
		})
	}
}
