package composehelper

import (
	"context"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
)

func TestManagedPostgresRecoveryOriginalAdmitsOneStartAndReadsLostReply(t *testing.T) {
	t.Parallel()
	for _, trial := range []struct {
		name        string
		modifyGrant func(*ManagedPostgresRecoveryOriginalGrant)
		loseFence   bool
		wantStart   bool
	}{
		{name: "lost reply after exact dispatch", wantStart: true},
		{name: "consumed grant", modifyGrant: func(grant *ManagedPostgresRecoveryOriginalGrant) { grant.Replay = true }},
		{name: "grant for wrong retirement", modifyGrant: func(grant *ManagedPostgresRecoveryOriginalGrant) { grant.Preflight.RetiredRevision-- }},
		{name: "Grant for different inode", modifyGrant: func(grant *ManagedPostgresRecoveryOriginalGrant) { grant.Preflight.PrimaryStorage.Inode++ }},
		{name: "expired dispatch", modifyGrant: func(grant *ManagedPostgresRecoveryOriginalGrant) { grant.ExpiresAt = grant.AdmittedAt }},
		{name: "post-grant fence loss", loseFence: true},
	} {
		t.Run(trial.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			input := ManagedPostgresRecoveryOriginalInput{RetiredRevision: 10,
				Retired: ManagedPostgresDormantCleanupReadback{
					ManagedPostgresDormantCleanupObservation: ManagedPostgresDormantCleanupObservation{
						ObservedAt: time.Now().UTC().Add(-time.Minute),
					},
				},
				Retirement: FencedManagedPostgresDormantCleanupInput{FenceRevision: 4, PhaseRevision: 6,
					ManagedPostgresDormantCleanupInput: ManagedPostgresDormantCleanupInput{
						Forward: workexecution.Attempt{
							ID: "original",
						}, Replacement: workexecution.Identity{Generation: 2},
						Bound: executionplan.BoundBackingChange{
							ManagedPredecessor: &backingchange.ManagedPostgresTopology{
								PrimaryStorage: backingchange.PostgresStorageIdentity{Device: 1, Inode: 80},
							},
						},
					}},
			}
			fenceReads, starts, readbacks := 0, 0, 0
			var admitted time.Time
			actual, err := startManagedPostgresRecoveryOriginal(ctx, input, managedPostgresRecoveryOriginalEffects{
				stopped: func(context.Context) error {
					fenceReads++
					if fenceReads == 2 && trial.loseFence {
						return invalidManagedPostgresRecoveryOriginal()
					}
					return nil
				},
				start: func(ctx context.Context) error {
					starts++
					deadline, _ := ctx.Deadline()
					if fenceReads != 2 || !deadline.Equal(admitted.Add(time.Second)) {
						t.Fatal("Start did not wait for the fresh and bounded post-admission fence")
					}
					return context.DeadlineExceeded
				},
				running: func(_ context.Context, grant ManagedPostgresRecoveryOriginalGrant) (ManagedPostgresRecoveryOriginalReadback, error) {
					readbacks++
					if starts != 1 || grant.Revision != 11 {
						t.Fatal("did not read back the exact admitted Start")
					}
					return ManagedPostgresRecoveryOriginalReadback{RetiredRevision: 10, StartRevision: 11}, nil
				},
			}, func(_ context.Context, before ManagedPostgresRecoveryOriginalPreflight) (ManagedPostgresRecoveryOriginalGrant, error) {
				if fenceReads != 1 || starts != 0 || before.RetiredRevision != 10 {
					t.Fatal("requested authority before proving the exact fence and retired candidate")
				}
				admitted = time.Now().UTC()
				grant := ManagedPostgresRecoveryOriginalGrant{Preflight: before, Revision: 11,
					AdmittedAt: admitted, ExpiresAt: admitted.Add(time.Second)}
				if trial.modifyGrant != nil {
					trial.modifyGrant(&grant)
				}
				return grant, nil
			})
			if trial.wantStart {
				if err != nil || actual.StartRevision != 11 || starts != 1 || readbacks != 1 {
					t.Fatalf("lost response was not reconciled by one exact readback: %v", err)
				}
			} else if err == nil || starts != 0 || readbacks != 0 {
				t.Fatal("invalid Start authority caused an effect")
			}
		})
	}
}
