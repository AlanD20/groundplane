package executionplan

import (
	"bytes"
	"crypto/sha256"
	"strings"
	"testing"

	"github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/mysql84protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/proto/agentpb"
	"google.golang.org/protobuf/proto"
)

func TestMySQLDormantCandidateBindsApprovedRuntimeAndTransferredStorage(t *testing.T) {
	plan := backingchange.Plan{Mode: backingchange.Direct, Operation: backingchange.RestoreInstance,
		CandidateInput: workexecution.Input{
			ID:     ids.New(ids.KindPlan),
			SHA256: strings.Repeat("a", 64),
		}, CandidateVolume: ids.New(ids.KindVolume)}
	toolRepo := "ghcr.io/test/mysql84-tools@sha256:" + strings.Repeat("e", 64)
	toolID := "sha256:" + strings.Repeat("d", 64)
	tool, err := EncodeBackingInstanceMySQLTool(
		mysql84protocol.RestoreToolPin{HostID: ids.New(ids.KindHost), LocalImageID: toolID,
			Image: mysql84protocol.ReleaseImage{
				RepositoryDigest: toolRepo,
				ConfigDigest:     toolID,
				Architecture:     "amd64",
			}},
	)
	if err != nil {
		t.Fatal(err)
	}
	runtime := &agentpb.BackingInstanceRuntime{
		ImageReference: "docker.io/library/mysql:8.4.13@sha256:" + strings.Repeat("a", 64),
		LocalImageIdSha256: bytes.Repeat(
			[]byte{0xbc},
			32,
		),
		Compose:          &agentpb.ComposeArtifact{ArtifactId: ids.New(ids.KindConfig)},
		MysqlRestoreTool: tool,
		MysqlServingRoot: &agentpb.BackingInstanceMySQLServingRoot{
			EntryId: ids.New(ids.KindEnvEntry), GenerationId: ids.New(ids.KindConfig),
			EncryptedGeneration: &agentpb.RevisionDigest{ModRevision: 7, Sha256: bytes.Repeat([]byte{0xac}, 32)},
		},
	}
	source := &agentpb.BackingChangeMySQLShutdownIntent{
		CandidateId:   strings.Repeat("1", 64),
		LoaderId:      strings.Repeat("2", 64),
		CatalogSha256: bytes.Repeat([]byte{0xab}, 32),
		SourceDevice:  5,
		SourceInode:   11,
	}
	adopted := &agentpb.BackingChangeMySQLTransferred{TreeSha256: bytes.Repeat([]byte{0xad}, 32),
		ServerUuid: "11111111-2222-3333-4444-555555555555", DockerVolume: MySQLCandidateManagedVolume(plan), TargetDevice: 5, TargetInode: 15}
	observed := DormantBackingCandidate{Input: plan.CandidateInput, ArtifactID: runtime.GetCompose().GetArtifactId(),
		ContainerID: strings.Repeat("3", 64), LocalImageID: "sha256:" + strings.Repeat("bc", 32),
		ConfigSHA256: sha256.Sum256([]byte("exact resolved config")), DataVolumeID: plan.CandidateVolume,
		DataDockerName: adopted.GetDockerVolume(), DataDevice: adopted.GetTargetDevice(), DataInode: adopted.GetTargetInode()}
	proof, err := ValidateDormantMySQLCandidate(observed, plan, runtime, source, adopted)
	if err != nil {
		t.Fatal(err)
	}
	receipt := backingchange.Receipt{
		Effect:   backingchange.Effect{Step: backingchange.VerifyCandidate, Sequence: 1},
		Observed: proof,
		Proof:    proof.Runtime,
	}
	if err := ValidateVerifiedMySQLCandidate(observed, plan, runtime, receipt); err != nil {
		t.Fatal(err)
	}
	for _, trial := range []struct {
		name string
		edit func(*DormantBackingCandidate)
	}{
		{"foreign approved revision", func(o *DormantBackingCandidate) { o.Input.SHA256 = strings.Repeat("b", 64) }},
		{"foreign image", func(o *DormantBackingCandidate) { o.LocalImageID = "sha256:" + strings.Repeat("aa", 32) }},
		{"private boot container", func(o *DormantBackingCandidate) { o.ContainerID = source.GetCandidateId() }},
		{"loader container", func(o *DormantBackingCandidate) { o.ContainerID = source.GetLoaderId() }},
		{"untransferred inode", func(o *DormantBackingCandidate) { o.DataInode++ }},
	} {
		t.Run(trial.name, func(t *testing.T) {
			changed := observed
			trial.edit(&changed)
			if _, err := ValidateDormantMySQLCandidate(changed, plan, runtime, source, adopted); err == nil {
				t.Fatal("foreign MySQL candidate crossed the VerifyCandidate boundary")
			}
		})
	}
	alias := proto.CloneOf(source)
	alias.SourceInode = adopted.GetTargetInode()
	if _, err := ValidateDormantMySQLCandidate(observed, plan, runtime, alias, adopted); err == nil {
		t.Fatal("the dormant runtime accepted an alias of its isolated source")
	}
	observed.ConfigSHA256[0] ^= 0xff
	if err := ValidateVerifiedMySQLCandidate(observed, plan, runtime, receipt); err == nil {
		t.Fatal("the committed native receipt accepted a replaced config hash")
	}
}
