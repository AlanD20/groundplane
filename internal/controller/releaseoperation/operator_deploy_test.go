package releaseoperation

import (
	"strings"
	"testing"

	domain "github.com/AlanD20/groundplane/internal/core/release"
	"github.com/AlanD20/groundplane/internal/infra/etcd/releasequeries"
)

func TestOperatorDeployReviewRejectsImageOrServingChanges(t *testing.T) {
	imageID := "sha256:" + strings.Repeat("a", 64)
	guard := operatorDeployGuard{
		HostID: "host", ServingReleaseID: "previous", ProjectionRevision: 17,
		Image: "api:next", LocalImageID: imageID, Tag: "next",
		Strategy: domain.StrategyBlueGreen, OnFailure: domain.OnFailureSwitchBack, Replicas: 1,
	}
	planning := releasequeries.ReleasePlanningService{
		ProjectionRevision: 17,
		Projection:         domain.ServiceProjection{ServingReleaseID: "previous"},
	}
	candidate := releaseCandidateInput{
		priorReleaseID: "previous", tag: "next", strategy: domain.StrategyBlueGreen, onFailure: domain.OnFailureSwitchBack,
		workload: domain.WorkloadSeal{RequestedReference: "api:next", LocalImageID: imageID, ReplicaCount: 1},
	}
	if !guard.matches(planning) || guard.verify(candidate, "host") != nil {
		t.Fatal("review rejected the selected predecessor and image")
	}
	changed := candidate
	changed.workload.LocalImageID = "sha256:" + strings.Repeat("b", 64)
	if guard.verify(changed, "host") == nil || guard.verify(candidate, "replacement-host") == nil {
		t.Fatal("review accepted a retagged image or a different Host")
	}
	planning.ProjectionRevision++
	if guard.matches(planning) {
		t.Fatal("review accepted a changed serving projection even with the same Release ID")
	}
}
