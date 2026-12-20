package executionplan

import (
	"bytes"
	"path"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/environmentpath"
	"github.com/AlanD20/groundplane/internal/common/ids"
)

func TestBackingInstanceAbsenceReopensTheExactReviewedScope(t *testing.T) {
	capture, plan := directPredecessorFixture(t)
	prior := capture.Target
	root := environmentpath.DefaultVolumeRoot
	proof := backingchange.DirectPredecessorAbsence{HostID: capture.HostID, ProjectID: plan.BackingProject,
		EnvironmentID: plan.Environment, ServiceID: plan.Service, ConsumerNetworkID: capture.ConsumerNetworkID,
		ConsumerDockerID: strings.Repeat("d", 64), AuthorizedVolumeDirectory: capture.Applied.GetAuthorizedVolumeDir(),
		PriorRuntime: &backingchange.AbsentRuntimeLineage{
			ContainerID:      prior.ContainerID,
			AppliedPlanID:    prior.AppliedPlanID,
			RenderGeneration: prior.RenderGeneration,
		},
		RetainedVolume: &backingchange.RetainedPredecessorVolume{ID: prior.DataVolumeID, Key: "explicit-legacy-data"}}
	plan.PriorRuntime = nil
	encoded, reference, err := CaptureBackingInstanceAbsence(ids.New(ids.KindPlan), root, proof)
	if err != nil {
		t.Fatal(err)
	}
	plan.PriorAbsence = &reference
	opened, err := OpenBackingInstanceAbsence(encoded, plan, capture.HostID, root)
	if err != nil || opened.PriorRuntime == nil || *opened.PriorRuntime != *proof.PriorRuntime ||
		opened.ConsumerDockerID != proof.ConsumerDockerID {
		t.Fatalf("open lost exact runtime and network identity: %+v, %v", opened, err)
	}
	directory, err := opened.DataDirectory(root)
	if err != nil || directory != path.Join(proof.AuthorizedVolumeDirectory, "explicit-legacy-data") {
		t.Fatalf("volume path = %q, %v", directory, err)
	}
	for _, test := range []struct {
		name   string
		modify func(*backingchange.Plan, *[]byte, *string, *string)
	}{
		{"missing proof", func(_ *backingchange.Plan, raw *[]byte, _, _ *string) { *raw = nil }},
		{"different host", func(_ *backingchange.Plan, _ *[]byte, host, _ *string) { *host = ids.New(ids.KindHost) }},
		{"different volume root", func(_ *backingchange.Plan, _ *[]byte, _, root *string) { *root = "/other/backing/root" }},
		{"foreign service", func(plan *backingchange.Plan, _ *[]byte, _, _ *string) { plan.Service = ids.New(ids.KindService) }},
		{"foreign volume", func(plan *backingchange.Plan, _ *[]byte, _, _ *string) { plan.PriorVolume = ids.New(ids.KindVolume) }},
		{"unexpected retained volume", func(plan *backingchange.Plan, _ *[]byte, _, _ *string) { plan.PriorVolume = "" }},
		{"different prior lineage", func(_ *backingchange.Plan, raw *[]byte, _, _ *string) {
			*raw = bytes.Replace(*raw, []byte(prior.AppliedPlanID), []byte(ids.New(ids.KindPlan)), 1)
		}},
		{"different consumer network", func(_ *backingchange.Plan, raw *[]byte, _, _ *string) {
			*raw = bytes.Replace(*raw, []byte(proof.ConsumerNetworkID), []byte(ids.New(ids.KindNetwork)), 1)
		}},
		{"rehashed proxy exemption", func(plan *backingchange.Plan, raw *[]byte, _, _ *string) {
			*raw = append([]byte(`{"inactive_proxy_id":"unsafe",`), (*raw)[1:]...)
			changed := instanceRestoreArtifactReference(reference.ID, *raw)
			plan.PriorAbsence = &changed
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			selected, raw, selectedHost, selectedRoot := plan, encoded, capture.HostID, root
			test.modify(&selected, &raw, &selectedHost, &selectedRoot)
			if result, err := OpenBackingInstanceAbsence(raw, selected, selectedHost, selectedRoot); err == nil ||
				result.HostID != "" {
				t.Fatalf("substituted authority opened as eligible: %+v, %v", result, err)
			}
		})
	}
	proof.RetainedVolume = nil
	proof.PriorRuntime = nil
	plan.PriorVolume = ""
	encoded, reference, err = CaptureBackingInstanceAbsence(reference.ID, root, proof)
	if err != nil {
		t.Fatal(err)
	}
	plan.PriorAbsence = &reference
	opened, err = OpenBackingInstanceAbsence(encoded, plan, capture.HostID, root)
	if err != nil || opened.RetainedVolume != nil || opened.PriorRuntime != nil {
		t.Fatalf("scope without a recorded predecessor is invalid: %+v, %v", opened, err)
	}
}

func TestCaptureBackingInstanceAbsenceRejectsUnsafeScope(t *testing.T) {
	capture, plan := directPredecessorFixture(t)
	root := environmentpath.DefaultVolumeRoot
	for _, test := range []struct {
		name   string
		mutate func(*backingchange.DirectPredecessorAbsence)
	}{
		{"unowned directory", func(proof *backingchange.DirectPredecessorAbsence) { proof.AuthorizedVolumeDirectory += "/foreign" }},
		{"volume key escapes owned directory", func(proof *backingchange.DirectPredecessorAbsence) { proof.RetainedVolume.Key = "../foreign" }},
		{"partial predecessor lineage", func(proof *backingchange.DirectPredecessorAbsence) { proof.PriorRuntime.AppliedPlanID = "" }},
		{"unrepresentable render generation", func(proof *backingchange.DirectPredecessorAbsence) { proof.PriorRuntime.RenderGeneration = 1 << 53 }},
		{"partial Docker network identity", func(proof *backingchange.DirectPredecessorAbsence) { proof.ConsumerDockerID = "abc123" }},
	} {
		t.Run(test.name, func(t *testing.T) {
			proof := backingchange.DirectPredecessorAbsence{HostID: capture.HostID, ProjectID: plan.BackingProject,
				EnvironmentID: plan.Environment, ServiceID: plan.Service, ConsumerNetworkID: capture.ConsumerNetworkID,
				AuthorizedVolumeDirectory: capture.Applied.GetAuthorizedVolumeDir(),
				PriorRuntime: &backingchange.AbsentRuntimeLineage{ContainerID: capture.Target.ContainerID,
					AppliedPlanID: capture.Target.AppliedPlanID, RenderGeneration: capture.Target.RenderGeneration},
				RetainedVolume: &backingchange.RetainedPredecessorVolume{ID: plan.PriorVolume, Key: "data"}}
			test.mutate(&proof)
			if raw, ref, err := CaptureBackingInstanceAbsence(plan.ID, root, proof); err == nil || raw != nil ||
				ref.ID != "" {
				t.Fatalf("unsafe scope was approved: %+v, %v", ref, err)
			}
		})
	}
}
