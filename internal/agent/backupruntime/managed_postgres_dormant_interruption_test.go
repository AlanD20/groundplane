package backupruntime

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
	"github.com/AlanD20/groundplane/internal/infra/docker/instancestage"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
)

// BACK-16 covers preserving the exact serving runtime and data outside a
// candidate. The private stage cannot retire on partial or unrelated readback.
func TestManagedPostgresDormantReadbackRequiresOriginalAndCompleteAdoptedAbsence(t *testing.T) {
	now := time.Date(2026, 12, 6, 17, 0, 0, 0, time.UTC)
	prior := backingchange.ManagedPostgresTopology{
		Primary: backingchange.FenceTarget{ContainerID: strings.Repeat("a", 64),
			StartedAt: now.Add(
				-time.Hour,
			), RestartPolicy: backingchange.RestartPolicy{Name: "unless-stopped"}},
		ConfigSHA256: strings.Repeat("b", 64),
	}
	prior.Route.Generation = 5
	authority := executionplan.InterruptedAdoptedPostgresCleanupDelivery{Dormant: executionplan.DormantBackingCandidate{
		ContainerID: strings.Repeat("c", 64), DataDevice: 2, DataInode: 10}, VerifiedRevision: 40,
		InterruptedPostgresCandidateCleanupDelivery: executionplan.InterruptedPostgresCandidateCleanupDelivery{
			CleanupGrantRevision: 41, RecordedAt: now.Add(-time.Second)}, Bound: executionplan.BoundBackingChange{ManagedPredecessor: &prior}}
	readback := composehelper.ManagedPostgresDormantCleanupReadback{VerifiedRevision: 40, CleanupRevision: 41,
		ManagedPostgresDormantCleanupObservation: composehelper.ManagedPostgresDormantCleanupObservation{
			Candidate: authority.Dormant, CandidateAbsent: true, VolumeAbsent: true, DirectoryAbsent: true,
			Original: backingfence.Observation{
				ContainerID: prior.Primary.ContainerID,
				StartedAt:   prior.Primary.StartedAt,
				Status:      backingfence.Running,
			},
			EndpointEpoch: prior.Route.Generation, ConfigSHA256: prior.ConfigSHA256, ObservedAt: now,
		}}
	if !matchesInterruptedManagedPostgresDormantReadback(authority, readback, now) {
		t.Fatal("exact adopted absence and unchanged original did not authorize retirement of its private stage")
	}
	for name, mutate := range map[string]func(*composehelper.ManagedPostgresDormantCleanupReadback){
		"Docker bind remains":    func(result *composehelper.ManagedPostgresDormantCleanupReadback) { result.VolumeAbsent = false },
		"retained inode remains": func(result *composehelper.ManagedPostgresDormantCleanupReadback) { result.DirectoryAbsent = false },
		"different candidate":    func(result *composehelper.ManagedPostgresDormantCleanupReadback) { result.Candidate.DataInode++ },
		"different grant":        func(result *composehelper.ManagedPostgresDormantCleanupReadback) { result.CleanupRevision++ },
		"original is fenced": func(result *composehelper.ManagedPostgresDormantCleanupReadback) {
			result.Original.Status = backingfence.Exited
		},
		"different route epoch": func(result *composehelper.ManagedPostgresDormantCleanupReadback) { result.EndpointEpoch++ },
	} {
		t.Run(name, func(t *testing.T) {
			changed := readback
			mutate(&changed)
			if matchesInterruptedManagedPostgresDormantReadback(authority, changed, now) {
				t.Fatal("unconfirmed or substituted readback authorized retirement")
			}
		})
	}
}

func TestManagedPostgresDormantPrivateStageRejectsWrongLayout(t *testing.T) {
	request := pginstancebackup.RestoreCandidateRequest{Stage: instancestage.Spec{Engine: instancestage.Postgres,
		PostgresRestore: instancestage.PostgresRestoreTarget{
			VolumeRoot: "/var/lib/groundplane",
			VolumeDir:  "/var/lib/groundplane/owned",
		}}}
	legacy := request.Stage
	legacy.PostgresRestore = instancestage.PostgresRestoreTarget{}
	if err := verifyInterruptedManagedPostgresPrivateStage(context.Background(), request, instancestage.PostgresRestoreRecovery{Spec: legacy}); err == nil {
		t.Fatal("Managed cleanup accepted another private stage layout")
	}
	if err := verifyInterruptedManagedPostgresPrivateStage(context.Background(), request,
		instancestage.PostgresRestoreRecovery{Spec: request.Stage, VolumePresent: true}); err == nil {
		t.Fatal("Managed cleanup accepted a private volume without its exact payload lease")
	}
	if err := verifyInterruptedManagedPostgresPrivateStage(context.Background(), request,
		instancestage.PostgresRestoreRecovery{Spec: request.Stage}); err != nil {
		t.Fatalf("exact absent replay was refused: %v", err)
	}
}
