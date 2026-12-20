package backupruntime

import (
	"bytes"
	"context"
	"crypto/sha256"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/infra/docker/pginstancebackup"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestDirectPostgresRetainedDormantRuntimeRequiresExactReadback(t *testing.T) {
	grant, _ := postgresCandidateGrantFixture(t)
	candidate := executionplan.DormantBackingCandidate{
		Input: grant.Plan.CandidateInput, ArtifactID: ids.New(ids.KindConfig), ContainerID: strings.Repeat("d", 64),
		LocalImageID: "sha256:" + strings.Repeat(
			"ab",
			32,
		), ConfigSHA256: sha256.Sum256([]byte("approved Compose config")),
		DataVolumeID: grant.Plan.CandidateVolume, DataDockerName: "gp_vol_" + strings.ToLower(grant.Plan.CandidateVolume),
		DataDevice: 5, DataInode: 9,
	}
	bound := executionplan.BoundBackingChange{Plan: grant.Plan, Runtime: &agentpb.BackingInstanceRuntime{
		Compose: &agentpb.ComposeArtifact{
			ArtifactId: candidate.ArtifactID,
		}, LocalImageIdSha256: bytes.Repeat([]byte{0xab}, 32),
	}}
	input := &agentpb.BackingChangeAssignment{}
	var calls int
	observe := func(_ context.Context, delivered *agentpb.BackingChangeAssignment, adopted pginstancebackup.RestoreCandidateTransfer,
		container string,
	) (executionplan.DormantBackingCandidate, error) {
		calls++
		if delivered != input || container != candidate.ContainerID || adopted.VolumeID != candidate.DataVolumeID ||
			adopted.DockerVolume != candidate.DataDockerName || adopted.DataDevice != candidate.DataDevice || adopted.DataInode != candidate.DataInode {
			t.Fatal("dormant observation did not retain the exact approved storage and container")
		}
		return candidate, nil
	}
	proof := executionplan.EncodeDormantBackingCandidate(candidate)
	retained, err := observeRetainedDormantPostgresCandidate(t.Context(), input, bound, proof, observe)
	if err != nil || retained != candidate || calls != 1 {
		t.Fatalf("exact dormant observation failed: %#v, %v", retained, err)
	}
	wrong := executionplan.EncodeDormantBackingCandidate(candidate)
	wrong.LocalImageId = "sha256:" + strings.Repeat("cd", 32)
	if _, err := observeRetainedDormantPostgresCandidate(t.Context(), input, bound, wrong, observe); err == nil ||
		calls != 1 {
		t.Fatal("foreign reviewed image reached the helper")
	}
	changed := func(ctx context.Context, assignment *agentpb.BackingChangeAssignment, transfer pginstancebackup.RestoreCandidateTransfer, container string,
	) (executionplan.DormantBackingCandidate, error) {
		actual, err := observe(ctx, assignment, transfer, container)
		actual.ConfigSHA256[0] ^= 0xff
		return actual, err
	}
	if _, err := observeRetainedDormantPostgresCandidate(t.Context(), input, bound, proof, changed); err == nil ||
		calls != 2 {
		t.Fatal("changed resolved Compose config was accepted during replay")
	}
}
