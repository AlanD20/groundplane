package backingservices

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/backingruntimefact"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/core"
	"github.com/AlanD20/groundplane/internal/infra/etcd/backingpostgresruntime"
	"github.com/AlanD20/groundplane/internal/infra/etcd/environmentprojection"
)

func TestDirectPostgresPredecessorBindsCurrentGenerationOrPositiveAbsence(t *testing.T) {
	fixture := newInstanceRestoreReviewFixture(t, "postgres")
	owner, profile := fixture.selection.Owner, fixture.profile
	at := time.Date(2026, 8, 24, 12, 0, 0, 0, time.UTC)
	host := ids.NewAt(ids.KindHost, at, 40)
	priorVolume := profile.Service.Mounts[0].Volume
	candidate := InstanceRestoreRuntimeRequest{Owner: owner, ReviewID: ids.NewAt(ids.KindPlan, at, 41),
		CandidateVolumeID: ids.NewAt(ids.KindVolume, at, 42), CandidateArtifactID: ids.NewAt(ids.KindConfig, at, 43)}
	appliedRequest := InstanceRestoreRuntimeRequest{Owner: owner, ReviewID: ids.NewAt(ids.KindPlan, at, 44),
		CandidateVolumeID: priorVolume, CandidateArtifactID: ids.NewAt(ids.KindConfig, at, 45)}
	profile.Service.Mounts = append([]core.Mount(nil), profile.Service.Mounts...)
	profile.Service.Mounts[0].Volume = candidate.CandidateVolumeID
	profile.Files = testInstanceRestoreReviewFiles(appliedRequest)
	runtime, err := RenderDirectInstanceRestoreCompose(appliedRequest, profile)
	if err != nil {
		t.Fatal(err)
	}
	container := strings.Repeat("a", 64)
	provisionedAt, currentBoot := at.Add(time.Minute), at.Add(3*time.Minute)
	record := backingpostgresruntime.Record{LocalImageID: profile.LocalImageID,
		Provisioning: &environmentprojection.BackingRuntimeReceipt{
			Attempt: workexecution.Attempt{Executor: workexecution.Identity{HostID: host},
				Input: workexecution.Input{ID: appliedRequest.ReviewID}, StartedAt: &provisionedAt},
			Observation: backingruntimefact.Observation{
				ContainerID: container,
			}, RenderGeneration: profile.RenderGeneration,
		}}
	live := DirectBackingRestoreObservation{
		HostID: host, ArtifactID: appliedRequest.CandidateArtifactID, ServingRevision: 4, ContainerID: container,
		LocalImageID: profile.LocalImageID, StartedAt: currentBoot, RestartPolicy: backingchange.RestartPolicy{Name: "unless-stopped"},
	}
	applied := runtime.GetCompose()
	volume := environmentprojection.EnvironmentVolumeIdentity{
		ID:  priorVolume,
		Key: managedBackingVolumeKey(priorVolume),
	}
	candidate.Owner.Volumes = []environmentprojection.EnvironmentVolumeIdentity{volume}
	observe := func(_ context.Context, request DirectBackingRestoreObserveRequest) (DirectBackingRestoreObservation, error) {
		if request.HostID != host || request.ServingRevision != 4 || request.ContainerID != container ||
			request.Applied.GetArtifactId() != appliedRequest.CandidateArtifactID {
			t.Fatalf("read was not bound to the exact incumbent: %+v", request)
		}
		return live, nil
	}
	seal := func() (InstanceRestorePredecessor, error) {
		return captureDirectPostgresPredecessor(t.Context(), candidate, 4, record, applied, applied.GetServices()[0],
			volume, environmentpath.DefaultVolumeRoot, observe)
	}
	prior, err := seal()
	if err != nil {
		t.Fatal(err)
	}
	var proof backingchange.DirectPredecessor
	if err := json.Unmarshal(prior.RuntimeBytes, &proof); err != nil {
		t.Fatal(err)
	}
	if prior.HostID != host || prior.Volume != priorVolume || proof.Target.StartedAt != currentBoot ||
		proof.Target.ContainerID != container || proof.Target.DataVolumeKey != volume.Key || proof.ServingRevision != 4 ||
		proof.AppliedArtifactID != appliedRequest.CandidateArtifactID || proof.ConsumerNetworkID != owner.BackingNetworkID {
		t.Fatalf("review omitted incumbent generation or storage authority: %+v", proof)
	}

	for _, test := range []struct {
		name  string
		alter func(*DirectBackingRestoreObservation)
	}{
		{"different revision", func(observed *DirectBackingRestoreObservation) { observed.ServingRevision = 5 }},
		{"different host", func(observed *DirectBackingRestoreObservation) { observed.HostID = ids.New(ids.KindHost) }},
		{"different container", func(observed *DirectBackingRestoreObservation) { observed.ContainerID = strings.Repeat("b", 64) }},
		{"different restart policy", func(observed *DirectBackingRestoreObservation) { observed.RestartPolicy.Name = "always" }},
	} {
		t.Run(test.name, func(t *testing.T) {
			baseline := live
			test.alter(&live)
			t.Cleanup(func() { live = baseline })
			if proof, err := seal(); err == nil || proof.Runtime != nil || len(proof.RuntimeBytes) != 0 ||
				proof.Absence != nil {
				t.Fatal("review accepted mismatched predecessor authority")
			}
		})
	}
	live.ContainerID, live.LocalImageID, live.StartedAt, live.RestartPolicy = "", "", time.Time{}, backingchange.RestartPolicy{}
	if prior, err := seal(); err == nil || prior.Absence != nil {
		t.Fatal("review interpreted a missing generation as proof of absence")
	}
	live.Absence = &DirectBackingRestoreAbsenceObservation{ConsumerNetworkID: owner.BackingNetworkID,
		ConsumerDockerID: strings.Repeat("f", 64), PriorContainerID: container,
		RetainedVolume: backingchange.RetainedPredecessorVolume{ID: volume.ID, Key: volume.Key}}
	missing, err := seal()
	if err != nil || missing.Runtime != nil || missing.Absence == nil {
		t.Fatalf("positive census did not become the exclusive missing predecessor proof: %+v, %v", missing, err)
	}
	var absent backingchange.DirectPredecessorAbsence
	if err := json.Unmarshal(missing.AbsenceBytes, &absent); err != nil {
		t.Fatal(err)
	}
	if absent.PriorRuntime == nil || absent.PriorRuntime.ContainerID != container ||
		absent.PriorRuntime.AppliedPlanID != appliedRequest.ReviewID ||
		absent.ConsumerDockerID != live.Absence.ConsumerDockerID ||
		absent.RetainedVolume == nil ||
		absent.RetainedVolume.ID != volume.ID {
		t.Fatalf("missing predecessor omitted prior lineage or exact pinned network/storage: %+v", absent)
	}
	live.Absence.RetainedVolume.ID = candidate.CandidateVolumeID
	if prior, err := seal(); err == nil || prior.Absence != nil {
		t.Fatal("review accepted an absence census for the candidate volume")
	}
}
