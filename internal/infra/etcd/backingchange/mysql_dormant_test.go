package backingchange

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"slices"
	"strings"
	"testing"

	change "github.com/AlanD20/groundplane/internal/common/backingchange"
	"github.com/AlanD20/groundplane/internal/common/executionplan"
	"github.com/AlanD20/groundplane/internal/common/ids"
	"github.com/AlanD20/groundplane/internal/common/mysql84protocol"
	"github.com/AlanD20/groundplane/internal/common/workexecution"
	"github.com/AlanD20/groundplane/internal/infra/etcd/keyvalue"
	"github.com/AlanD20/groundplane/internal/infra/etcd/workqueue"
	"github.com/AlanD20/groundplane/proto/agentpb"
)

func TestMySQLDormantCheckpointPersistsOnlyExactCommittedStorage(t *testing.T) {
	ctx := t.Context()
	store, _, ref, _ := nativeCutoverFixture(t)
	repository, err := NewRepository(sourceStageRevisionStore{store})
	if err != nil {
		t.Fatal(err)
	}
	plan := change.Plan{Mode: change.Direct, Operation: change.RestoreInstance,
		CandidateInput: workexecution.Input{
			ID:     ids.New(ids.KindPlan),
			SHA256: strings.Repeat("a", 64),
		}, CandidateVolume: ids.New(ids.KindVolume)}
	toolID := "sha256:" + strings.Repeat("d", 64)
	tool, err := executionplan.EncodeBackingInstanceMySQLTool(
		mysql84protocol.RestoreToolPin{HostID: ref.Executor.HostID, LocalImageID: toolID,
			Image: mysql84protocol.ReleaseImage{
				RepositoryDigest: "ghcr.io/test/mysql84-tools@sha256:" + strings.Repeat("e", 64),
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
	adopted := &agentpb.BackingChangeMySQLTransferred{
		TreeSha256:   bytes.Repeat([]byte{0xad}, 32),
		Bytes:        4096,
		Entries:      6,
		ServerUuid:   "11111111-2222-3333-4444-555555555555",
		DockerVolume: executionplan.MySQLCandidateManagedVolume(plan),
		TargetDevice: 5,
		TargetInode:  15,
	}
	proof, err := executionplan.MySQLHandoffEvidence(
		executionplan.MySQLTransferred,
		&agentpb.BackingChangeMySQLHandoffObservation{
			Evidence: &agentpb.BackingChangeMySQLHandoffObservation_Transferred{Transferred: adopted},
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := json.Marshal(proof)
	if err != nil {
		t.Fatal(err)
	}
	transferKey := mysqlHandoffKey(ref.WorkID, executionplan.MySQLTransferred)
	transferRevision := store.commit(t, workqueue.Change{Mutations: []keyvalue.Mutation{{
		Type: keyvalue.MutationPut, Key: transferKey, Value: encoded,
	}}})
	transferGuard := keyvalue.Condition{Key: transferKey, ModRevision: transferRevision}
	transfer := PreparedCandidateCheckpoint[string]{Observation: &proof, ReplayRevision: transferRevision,
		Change: workqueue.Change{Conditions: []keyvalue.Condition{transferGuard}}}
	candidate := executionplan.DormantBackingCandidate{
		Input:          plan.CandidateInput,
		ArtifactID:     runtime.GetCompose().GetArtifactId(),
		ContainerID:    strings.Repeat("3", 64),
		LocalImageID:   "sha256:" + strings.Repeat("bc", 32),
		ConfigSHA256:   sha256.Sum256([]byte("exact resolved config")),
		DataVolumeID:   plan.CandidateVolume,
		DataDockerName: adopted.GetDockerVolume(),
		DataDevice:     adopted.GetTargetDevice(),
		DataInode:      adopted.GetTargetInode(),
	}
	prepare := func(value *executionplan.DormantBackingCandidate) (PreparedCandidateCheckpoint[executionplan.DormantBackingCandidate], error) {
		return repository.prepareMySQLDormantAgainstTransfer(ctx, ref, store.revision, plan, runtime,
			executionplan.BackingInstancePriorProof{}, transfer, source, value)
	}
	foreign := candidate
	foreign.DataInode++
	if _, err := prepare(&foreign); err == nil {
		t.Fatal("foreign inode reached native dormant checkpoint")
	}
	first, err := prepare(&candidate)
	if err != nil || len(first.Change.Mutations) != 1 || !slices.Contains(first.Change.Conditions, transferGuard) {
		t.Fatalf("the dormant write lacks its committed transfer guard: %v", err)
	}
	revision := store.commit(t, first.Change)
	lookup, err := prepare(nil)
	if err != nil || len(lookup.Change.Mutations) != 0 || !slices.Contains(lookup.Change.Conditions, transferGuard) ||
		lookup.ReplayRevision != revision || lookup.Observation == nil || *lookup.Observation != candidate {
		t.Fatalf("lookup did not replay the exact durable dormant generation: %v", err)
	}
	foreign = candidate
	foreign.ConfigSHA256[0] ^= 0xff
	if _, err := prepare(&foreign); err == nil {
		t.Fatal("the first write was replaced by a different resolved Compose config")
	}
	if result, err := store.Transact(ctx, first.Change.Conditions, first.Change.Mutations); err != nil ||
		result.Succeeded {
		t.Fatal("stale first write replaced the exact durable dormant checkpoint")
	}
}
