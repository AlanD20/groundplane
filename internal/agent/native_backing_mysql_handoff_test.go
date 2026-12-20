package agent

import (
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestMySQLHandoffMissingPredecessorPreservesItsRetainedVolume(t *testing.T) {
	root := environmentpath.DefaultVolumeRoot
	plan := backingchange.Plan{BackingProject: ids.New(ids.KindProject), Environment: ids.New(ids.KindEnvironment),
		Service: ids.New(ids.KindService), CandidateVolume: ids.New(ids.KindVolume)}
	host := ids.New(ids.KindHost)
	directory, err := environmentpath.Derive(
		root,
		environmentpath.Scope{ProjectKind: environmentpath.ProjectKindBacking,
			ProjectID: plan.BackingProject, EnvironmentID: plan.Environment},
	)
	if err != nil {
		t.Fatal(err)
	}
	key := "db-" + strings.ToLower(plan.CandidateVolume)
	bound := executionplan.BoundBackingChange{
		Plan:    plan,
		Attempt: workexecution.Attempt{Executor: workexecution.Identity{HostID: host}},
		PriorAbsence: &backingchange.DirectPredecessorAbsence{
			HostID:                    host,
			ProjectID:                 plan.BackingProject,
			EnvironmentID:             plan.Environment,
			ServiceID:                 plan.Service,
			ConsumerNetworkID:         ids.New(ids.KindNetwork),
			AuthorizedVolumeDirectory: directory,
		},
		Runtime: &agentpb.BackingInstanceRuntime{Compose: &agentpb.ComposeArtifact{AuthorizedVolumeDir: directory,
			Volumes: []*agentpb.ComposeVolume{{VolumeId: plan.CandidateVolume, ComposeName: key,
				DockerName: executionplan.MySQLCandidateManagedVolume(plan)}}}},
	}
	target, err := mySQLCandidateTransferTarget(bound, root)
	if err != nil || target.PriorVolumeID != "" || target.CandidateComposeKey != key {
		t.Fatalf("genuine missing primary had no separate managed destination: %+v %v", target, err)
	}
	prior := ids.New(ids.KindVolume)
	bound.Plan.PriorVolume = prior
	bound.PriorAbsence.RetainedVolume = &backingchange.RetainedPredecessorVolume{ID: prior, Key: "mysql-original"}
	target, err = mySQLCandidateTransferTarget(bound, root)
	if err != nil || target.PriorVolumeID != prior || target.PriorComposeKey != "mysql-original" ||
		target.CandidateVolumeID == target.PriorVolumeID {
		t.Fatalf("isolated transfer lost the old data reservation: %+v %v", target, err)
	}
	bound.PriorAbsence.RetainedVolume.Key = key
	if _, err := mySQLCandidateTransferTarget(bound, root); err == nil {
		t.Fatal("candidate attempted to overwrite the retained predecessor path")
	}
}
