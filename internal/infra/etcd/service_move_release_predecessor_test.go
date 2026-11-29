package etcd

import (
	"testing"

	"github.com/AlanD20/groundplane/internal/common/ids"
	domain "github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releaserender"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releases"
)

func TestMoveReleasePredecessorKeepsGlobalLineageOutOfDestinationRuntime(t *testing.T) {
	serviceID := ids.New(ids.KindService)
	sourceReleaseID := ids.New(ids.KindDeployment)
	member := releaserender.ReleaseTaskRenderMember{Intent: domain.Intent{
		ServiceID: serviceID, PriorServingReleaseID: sourceReleaseID,
	}}
	absent := releases.BlueprintNativePredecessorReference{
		ServiceID: serviceID, FixedReadRevision: 5, ProjectionRevision: 4,
	}
	predecessors, err := resolveBlueprintNativePredecessors(
		[]releases.BlueprintNativePredecessorReference{
			absent,
		},
		[]releaserender.ReleaseTaskRenderMember{member},
		sourceReleaseID,
	)
	if err != nil || len(predecessors) != 1 || predecessors[0].Serving != nil || predecessors[0].RuntimeRevision != 0 {
		t.Fatalf("Move did not resolve the destination prior absence: %+v, %v", predecessors, err)
	}
	for _, lineage := range []string{"", ids.New(ids.KindDeployment)} {
		if _, err := resolveBlueprintNativePredecessors(
			[]releases.BlueprintNativePredecessorReference{absent}, []releaserender.ReleaseTaskRenderMember{member}, lineage,
		); err == nil {
			t.Fatalf("destination prior absence was accepted with unrelated Move lineage %q", lineage)
		}
	}
	if _, err := resolveBlueprintNativePredecessors(
		nil, []releaserender.ReleaseTaskRenderMember{member}, sourceReleaseID,
	); err == nil {
		t.Fatal("Move proceeded without an explicit absence witness")
	}
}
