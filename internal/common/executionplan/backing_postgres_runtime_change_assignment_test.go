package executionplan

import (
	"net/netip"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/postgres16protocol"
)

func TestPostgresRuntimeChangeReviewBindsExactRetainedSource(t *testing.T) {
	attempt, _, _, _ := postgresReplicationBridgeWireFixture()
	original := postgresFenceWireFixture(t, attempt).Original
	reference, err := original.Reference(ids.New(ids.KindPlan))
	if err != nil {
		t.Fatal(err)
	}
	release, err := postgres16protocol.DecodeManagedReleaseIndex(archiveTestRelease(t))
	if err != nil {
		t.Fatal(err)
	}
	review := PostgresRuntimeChangeReview{Source: original, SlotNonce: [16]byte{1}, MaximumRetainedWALBytes: 64 << 20,
		SeedTools: release.Images[0], Bridge: backingchange.PostgresReplicationBridgeTopology{
			Network: ids.New(ids.KindNetwork), Subnet: netip.MustParsePrefix("10.55.6.0/29"),
			Gateway: netip.MustParseAddr(
				"10.55.6.1",
			), SourceAddress: netip.MustParseAddr("10.55.6.2"), StandbyAddress: netip.MustParseAddr("10.55.6.3"),
		}}
	plan := backingchange.Plan{BackingProject: original.Target.ProjectID, Environment: original.Target.EnvironmentID,
		PriorRuntime: &reference.Runtime, PriorVolume: reference.VolumeID}
	if !review.matchesPlan(plan) {
		t.Fatal("exact reviewed source was rejected")
	}
	for _, mutate := range []func(*PostgresRuntimeChangeReview){
		func(changed *PostgresRuntimeChangeReview) { changed.Source.Storage.Inode++ },
		func(changed *PostgresRuntimeChangeReview) {
			changed.Source.Target.StartedAt = changed.Source.Target.StartedAt.AddDate(0, 0, 1)
		},
		func(changed *PostgresRuntimeChangeReview) { changed.SlotNonce = [16]byte{} },
		func(changed *PostgresRuntimeChangeReview) {
			changed.Bridge.StandbyAddress = changed.Bridge.SourceAddress
		},
	} {
		changed := review
		mutate(&changed)
		if changed.matchesPlan(plan) {
			t.Fatal("substituted source or invalid replication policy retained the original authority")
		}
	}
}
