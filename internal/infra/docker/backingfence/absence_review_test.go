package backingfence

import (
	"testing"

	"github.com/AlanD20/groundplane/internal/common/backingendpoint"
)

func TestDirectRestoreReviewPinsConsumerNetworkAndRejectsLateAlias(t *testing.T) {
	executor, daemon, target, _ := missingFixture(t)
	wantDockerID := target.ConsumerNetwork.DockerID
	target.ConsumerNetwork.DockerID = ""
	target.PrivateNetwork = AbsenceNetwork{}
	daemon.joinConsumer("1", "2", "10.93.1.3", "ordinary-consumer")
	got, err := executor.proveDirectReviewAbsence(t.Context(), target)
	if err != nil || got.ConsumerDockerID != wantDockerID || len(got.ObservedVolumeIDs) != 1 ||
		got.ObservedVolumeIDs[0] != target.RetainedVolumes[0].ID {
		t.Fatalf("owned network and retained volume were not independently proved: %+v, %v", got, err)
	}
	daemon.joinConsumer("3", "4", "10.93.1.4", backingendpoint.New(target.ServiceID))
	if got, err := executor.proveDirectReviewAbsence(t.Context(), target); err == nil || got.ConsumerDockerID != "" {
		t.Fatalf("consumer alias conflict yielded absence: %+v, %v", got, err)
	}
	daemon.consumer.Labels["com.groundplane.project-id"] = "foreign"
	if got, err := executor.proveDirectReviewAbsence(t.Context(), target); err == nil || got.ConsumerDockerID != "" {
		t.Fatalf("same-name foreign Docker network yielded absence: %+v, %v", got, err)
	}
}
