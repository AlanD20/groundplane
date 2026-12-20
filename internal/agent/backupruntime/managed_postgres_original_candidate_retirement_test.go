package backupruntime

import (
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/docker/backingfence"
	"github.com/AlanD20/groundplane/internal/infra/docker/composehelper"
)

func TestManagedPostgresOriginalCandidateRetirementBindsPrivateCleanupToAdoptedGrant(t *testing.T) {
	authority, now := managedPostgresOriginalCandidateRetirementFixture()
	readback := composehelper.ManagedPostgresDormantCleanupReadback{VerifiedRevision: authority.VerifiedRevision,
		FenceRevision: authority.FenceRevision, PhaseRevision: authority.PhaseRevision, CleanupRevision: 56,
		ManagedPostgresDormantCleanupObservation: composehelper.ManagedPostgresDormantCleanupObservation{
			Candidate: authority.Dormant, CandidateAbsent: true, VolumeAbsent: true, DirectoryAbsent: true,
			Original: authority.OriginalFence, EndpointEpoch: authority.Bound.ManagedPredecessor.Route.Generation,
			ConfigSHA256: authority.Bound.ManagedPredecessor.ConfigSHA256, ObservedAt: now,
		}}
	for _, test := range []struct {
		name   string
		alter  func(*ManagedPostgresOriginalCandidateRetirement, *composehelper.ManagedPostgresDormantCleanupReadback)
		accept bool
	}{
		{name: "first grant obtained during adopted cleanup", accept: true},
		{name: "replay of already captured cleanup grant", accept: true, alter: func(scope *ManagedPostgresOriginalCandidateRetirement, _ *composehelper.ManagedPostgresDormantCleanupReadback) {
			scope.CleanupGrantRevision = 56
		}},
		{name: "replay names a different grant", alter: func(scope *ManagedPostgresOriginalCandidateRetirement, _ *composehelper.ManagedPostgresDormantCleanupReadback) {
			scope.CleanupGrantRevision = 55
		}},
		{name: "cleanup grant predates fenced phase", alter: func(_ *ManagedPostgresOriginalCandidateRetirement, result *composehelper.ManagedPostgresDormantCleanupReadback) {
			result.CleanupRevision = result.PhaseRevision
		}},
		{name: "retained original stopped at a different instant", alter: func(_ *ManagedPostgresOriginalCandidateRetirement, result *composehelper.ManagedPostgresDormantCleanupReadback) {
			result.Original.FinishedAt = result.Original.FinishedAt.Add(time.Second)
		}},
		{name: "retirement partly complete", alter: func(_ *ManagedPostgresOriginalCandidateRetirement, result *composehelper.ManagedPostgresDormantCleanupReadback) {
			result.DirectoryAbsent = false
		}},
		{name: "altered route digest", alter: func(_ *ManagedPostgresOriginalCandidateRetirement, result *composehelper.ManagedPostgresDormantCleanupReadback) {
			result.ConfigSHA256 = strings.Repeat("d", 64)
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			scope, result := authority, readback
			if test.alter != nil {
				test.alter(&scope, &result)
			}
			if ok := matchesManagedPostgresOriginalCandidateRetirement(scope, result, now); ok != test.accept {
				t.Fatalf("unexpected private retirement authorization: %t", ok)
			}
		})
	}
}

func TestManagedPostgresOriginalCandidateRetirementRequiresFencedRestorePhase(t *testing.T) {
	authority, _ := managedPostgresOriginalCandidateRetirementFixture()
	if !validManagedPostgresOriginalCandidateRetirement(authority) {
		t.Fatal("expected exact checkpoint 7 with verified dormant candidate to permit inspection")
	}
	missingPredecessor := authority
	missingPredecessor.Bound.ManagedEndpoint = nil
	foreign := authority
	foreign.OriginalFence.ContainerID = strings.Repeat("e", 64)
	oldPhase := authority
	oldPhase.PhaseRevision--
	wrongGrant := authority
	wrongGrant.CleanupGrantRevision = authority.PhaseRevision
	for _, rejected := range []ManagedPostgresOriginalCandidateRetirement{missingPredecessor, foreign, oldPhase, wrongGrant} {
		if validManagedPostgresOriginalCandidateRetirement(rejected) {
			t.Fatal("retirement accepted a substituted checkpoint or predecessor")
		}
	}
}

func managedPostgresOriginalCandidateRetirementFixture() (ManagedPostgresOriginalCandidateRetirement, time.Time) {
	now := time.Date(2026, 12, 6, 17, 0, 0, 0, time.UTC)
	forwardStarted := now.Add(-time.Minute)
	prior := backingchange.ManagedPostgresTopology{
		Primary: backingchange.FenceTarget{ContainerID: strings.Repeat("a", 64),
			StartedAt: now.Add(
				-time.Hour,
			), RestartPolicy: backingchange.RestartPolicy{Name: "unless-stopped"}},
		ConfigSHA256: strings.Repeat("b", 64),
	}
	prior.Route.Generation = 5
	fence := backingfence.Observation{ContainerID: prior.Primary.ContainerID, StartedAt: prior.Primary.StartedAt,
		Status: backingfence.Exited, RestartDisabled: true, FinishedAt: now.Add(-30 * time.Second)}
	return ManagedPostgresOriginalCandidateRetirement{
		InterruptedAdoptedPostgresCleanupDelivery: executionplan.InterruptedAdoptedPostgresCleanupDelivery{
			InterruptedPostgresCandidateCleanupDelivery: executionplan.InterruptedPostgresCandidateCleanupDelivery{
				Forward: workexecution.Attempt{StartedAt: &forwardStarted, Deadline: now.Add(time.Second)},
			},
			Dormant: executionplan.DormantBackingCandidate{
				ContainerID: strings.Repeat("c", 64),
				DataDevice:  2,
				DataInode:   10,
			},
			VerifiedRevision: 50, Bound: executionplan.BoundBackingChange{ManagedPredecessor: &prior,
				ManagedEndpoint: &backingchange.ManagedEndpointAuthority{}, PendingGrantRevision: 54,
				Cutover: backingchange.Cutover{Receipts: []backingchange.Receipt{
					{Effect: backingchange.Effect{Step: backingchange.VerifyCandidate}},
					{Effect: backingchange.Effect{Step: backingchange.FenceOriginal}},
					{Effect: backingchange.Effect{Step: backingchange.VerifyFinalData}},
				}, Pending: &backingchange.Effect{Step: backingchange.EnableCandidate}},
			}},
		FenceRevision: 52, PhaseRevision: 54, OriginalFence: fence,
	}, now
}
