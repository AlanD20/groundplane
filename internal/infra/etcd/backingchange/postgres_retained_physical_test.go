package backingchange

import (
	"testing"
	"time"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
)

func TestPostgresRetainedOriginalRequiresExactPublication(t *testing.T) {
	store, repository, ref, at := nativeCutoverFixture(t)
	state, err := repository.Read(t.Context(), ref, store.revision)
	if err != nil {
		t.Fatal(err)
	}
	source, _ := rollbackJoinedSource(t, state.Plan, ref, at)
	source.ForwardAttempt = ref
	target := source.OriginalRuntime.Target
	source.OriginalFence = PostgresFencePresent{ContainerID: target.ContainerID, StartedAt: target.StartedAt,
		FinishedAt: at.Add(-time.Second), Status: "exited", RestartDisabled: true,
		Storage: change.PostgresStorageIdentity{Device: 1, Inode: 20}}
	proof := source.Cutover.Plan
	record := PostgresRetainedPhysical{RetiredBy: ref, Action: workexecution.ActionRestore, ForwardTaskID: ref.TaskID,
		ApprovedPlan: proof, ServingProof: proof, FenceProof: proof, PublishedAt: at,
		ProjectID: target.ProjectID, EnvironmentID: target.EnvironmentID, ServiceID: target.ServiceID,
		Volume:          change.RetainedPredecessorVolume{ID: target.DataVolumeID, Key: target.DataVolumeKey},
		VolumeDirectory: source.OriginalRuntime.AuthorizedVolumeDirectory, ServingVolumeAtCutover: source.Forward.CandidateVolume,
		Runtime: &target, Fence: &source.OriginalFence, ArtifactSHA256: source.OriginalRuntime.AppliedArtifactSHA256}
	publication, err := postgresRetainedOwnerPublication(record)
	if err != nil {
		t.Fatal(err)
	}
	mutation := publication.Mutations[0]
	row := keyvalue.KeyValue{Key: mutation.Key, ModRevision: 42, Version: 1, Value: mutation.Value}
	_, guard, err := readPostgresRetainedOriginal(source, &row, 42, 44)
	if err != nil || guard != (keyvalue.Condition{Key: mutation.Key, ModRevision: 42}) {
		t.Fatalf("exact original could not be reviewed: %+v, %v", guard, err)
	}
	if _, _, err := readPostgresRetainedOriginal(source, &row, 41, 44); err == nil {
		t.Fatal("original published independently from serving result was approved")
	}
	source.OriginalFence.Storage.Inode++
	if _, _, err := readPostgresRetainedOriginal(source, &row, 42, 44); err == nil {
		t.Fatal("changed retained inode was approved")
	}
}
